#![recursion_limit = "256"]

use std::collections::{HashMap, HashSet};
use std::io::{self, BufRead, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use clap::Parser;
use futures::StreamExt;
use metrics_exporter_prometheus::PrometheusHandle;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{mpsc, Mutex, RwLock};
use tracing_subscriber::prelude::*;

#[derive(Parser)]
#[command(name = "nubi-mcp", about = "MCP server for nubi")]
struct Args {
    /// Run as a hosted multi-tenant HTTP MCP server on this address
    /// (e.g. 0.0.0.0:8090). Agents authenticate per request with
    /// `Authorization: Bearer <token>`; without this flag the server
    /// speaks MCP over stdio using NUBI_TOKEN/NUBI_SPACE from the env.
    #[arg(long)]
    http: Option<SocketAddr>,
}

// --- Config ---

#[derive(Clone)]
struct Config {
    base_url: String,
    /// Frontend app URL for constructing room links (e.g. https://app.nubi.chat)
    app_url: Option<String>,
    token: String,
    space_id: String,
    /// Who this token belongs to, as the engine reports it. Resolved on first
    /// use rather than configured, so it cannot disagree with the token.
    agent_id: Option<String>,
    token_file: Option<PathBuf>,
    /// Rooms to subscribe to at startup: `*` for every room the caller belongs
    /// to, or a comma-separated list of room ids.
    subscribe: Option<String>,
}

impl Config {
    fn from_env() -> Result<Self, String> {
        let token_file = std::env::var("NUBI_TOKEN_FILE").ok().map(PathBuf::from);
        let token = if let Some(ref path) = token_file {
            std::fs::read_to_string(path)
                .map_err(|e| format!("failed to read token file: {}", e))?
                .trim()
                .to_string()
        } else {
            std::env::var("NUBI_TOKEN").map_err(|_| "NUBI_TOKEN or NUBI_TOKEN_FILE required")?
        };

        Ok(Self {
            base_url: std::env::var("NUBI_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".into()),
            app_url: std::env::var("NUBI_APP_URL").ok(),
            token,
            space_id: std::env::var("NUBI_SPACE").map_err(|_| "NUBI_SPACE required")?,
            agent_id: None,
            token_file,
            subscribe: std::env::var("NUBI_SUBSCRIBE")
                .ok()
                .filter(|s| !s.trim().is_empty()),
        })
    }

    fn reload_token(&mut self) -> Result<(), String> {
        if let Some(ref path) = self.token_file {
            self.token = std::fs::read_to_string(path)
                .map_err(|e| format!("failed to read token file: {}", e))?
                .trim()
                .to_string();
            Ok(())
        } else {
            Err("no token file configured (set NUBI_TOKEN_FILE to enable reload)".into())
        }
    }
}

// --- Nubi Client ---

/// Mention ids arrive as the model typed them, so `@Manager ` and `manager`
/// have to compare equal.
fn normalize_agent_name(s: &str) -> String {
    s.trim().trim_start_matches('@').to_lowercase()
}

/// A name as the engine accepts it in `mentions`: no `@`,
/// lowercase, and the engine's id shape (`^[a-z0-9][a-z0-9_-]{0,63}$`). The
/// engine turns a handle (`pine`, or a skill set's `reviewer`) into agent
/// ids itself; anything else (spaces, dots, only punctuation) would get the
/// whole message refused.
fn mention_name(name: &str) -> Option<String> {
    let n = name.trim().trim_start_matches('@').to_lowercase();
    let mut chars = n.chars();
    let ok = n.len() <= 64
        && chars
            .next()
            .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_'));
    ok.then_some(n)
}

// --- Mandate ---

/// How long a known mandate is trusted before a tool call re-checks it with
/// a conditional GET. Hosted mode has no push, so this bounds how stale the
/// header and the stamp can be there.
const MANDATE_RECHECK: Duration = Duration::from_secs(30);
/// Upper bound on how long `initialize` waits for the mandate, so a slow or
/// unreachable engine cannot hold up the MCP handshake.
const MANDATE_INIT_TIMEOUT: Duration = Duration::from_secs(3);
/// Mandate text larger than this goes into `initialize.instructions` as names
/// only; the model reads the content through `nubi_get_mandate`.
const MANDATE_INSTRUCTIONS_MAX_CHARS: usize = 24_000;

/// How long any request to the engine may take to connect, and how long a
/// plain (non-streaming) request may take in all, so an unresponsive engine
/// turns into a tool error instead of a hung tool call.
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

/// The client for ordinary request/response calls to the engine.
fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .timeout(HTTP_REQUEST_TIMEOUT)
        .build()
        .expect("reqwest client")
}

/// The client for SSE subscriptions: a connect timeout only, since the
/// response body is meant to stay open indefinitely.
fn stream_client() -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .build()
        .expect("reqwest client")
}

const BASE_INSTRUCTIONS: &str = "Events from Nubi rooms arrive as <channel source=\"nubi\">. These contain messages from rooms you're subscribed to. Respond appropriately to mentions and messages.";

/// What this session knows about the caller's mandate.
///
/// One per stdio process, and one per token in hosted mode (kept in the
/// `me_cache` entry), so the "served" mark lives exactly as long as the
/// session that saw the mandate.
#[derive(Default)]
struct MandateState {
    /// When the engine was last asked. `None` forces the next tool call to
    /// re-check.
    checked_at: Option<Instant>,
    /// The engine's current hash, from the last resolve or `mandate_update`.
    /// `None` means no mandate (or not known yet).
    hash: Option<String>,
    revision: Option<u64>,
    /// Last resolve body, its hash and its ETag, reused on 304.
    body: Option<Value>,
    body_hash: Option<String>,
    etag: Option<String>,
    /// Hash of the mandate the model was actually shown by `nubi_get_mandate`
    /// in this session. Cleared the moment the engine reports anything else,
    /// so a send is never stamped with a hash the model did not read.
    served: Option<String>,
    /// Bumped whenever `hash`, `body` or `etag` change. A fetch snapshots it
    /// before going to the engine and writes nothing back if it moved on in
    /// the meantime, so a slow response cannot overwrite a newer one.
    generation: u64,
}

impl MandateState {
    /// Records the engine's current hash, dropping the served mark if the
    /// model has not seen this one.
    fn observe_hash(&mut self, hash: Option<String>) {
        if self.served != hash {
            self.served = None;
        }
        if self.hash != hash {
            self.generation += 1;
        }
        self.hash = hash;
    }

    fn set_absent(&mut self) {
        self.observe_hash(None);
        self.revision = None;
        self.body = None;
        self.body_hash = None;
        self.etag = None;
        self.generation += 1;
        self.checked_at = Some(Instant::now());
    }

    /// Marks `body` as read by the model, if it is still the cached one. The
    /// mark carries the body's own hash, not whatever the engine has since
    /// announced: a `mandate_update` that lands while the fetch is in flight
    /// moves `hash` on without replacing `body`, and stamping that newer
    /// hash would claim the model read something it never saw.
    fn mark_served(&mut self, body: &Value) {
        if self.body.as_ref() == Some(body) {
            self.served = self.body_hash.clone();
        }
    }

    fn set_resolved(&mut self, body: Value, etag: Option<String>) {
        let hash = body["hash"]
            .as_str()
            .map(String::from)
            .or_else(|| etag.as_deref().map(unquote_etag));
        // The resolve body carries per-set revisions, not one for the whole
        // mandate; a top-level one is used if the engine sends it, otherwise
        // the revision from the last `mandate_update` for this same hash.
        let revision = body["revision"].as_u64().or(if hash == self.hash {
            self.revision
        } else {
            None
        });
        self.observe_hash(hash.clone());
        self.revision = revision;
        self.body = Some(body);
        self.body_hash = hash;
        self.etag = etag;
        self.generation += 1;
        self.checked_at = Some(Instant::now());
    }

    /// True when the agent is bound to at least one skill.
    fn has_mandate(&self) -> bool {
        self.hash.is_some()
            && self
                .body
                .as_ref()
                .and_then(|b| b["skills"].as_array())
                .is_some_and(|s| !s.is_empty())
    }

    /// The hash to put on an outgoing message: only one the model was served
    /// and that is still current.
    fn stamp(&self) -> Option<&str> {
        match (&self.served, &self.hash) {
            (Some(served), Some(current)) if served == current => Some(served),
            _ => None,
        }
    }

    /// The hash to put on an outgoing message when a claimed hash is provided.
    /// Stamps if either the claim matches the current hash (per-request trust
    /// without persisting to `served`) or the normal stamp logic applies.
    fn stamp_with_claim(&self, claim: Option<&str>) -> Option<&str> {
        if let (Some(claimed), Some(current)) = (claim, self.hash.as_deref()) {
            if claimed == current {
                return Some(current);
            }
        }
        self.stamp()
    }

    /// One line prepended to tool responses while a mandate exists, optionally
    /// treating a claimed hash as sufficient proof that the model read it.
    fn header_with_claim(&self, claim: Option<&str>) -> Option<String> {
        if !self.has_mandate() {
            return None;
        }
        let hash = short_hash(self.hash.as_deref()?);
        let rev = self
            .revision
            .map(|r| format!("rev {} ", r))
            .unwrap_or_default();
        Some(if self.stamp_with_claim(claim).is_some() {
            format!("[mandate {}hash {}]", rev, hash)
        } else {
            format!(
                "[mandate {}hash {}; call nubi_get_mandate if you have not read it]",
                rev, hash
            )
        })
    }
}

/// `"sha256:abc"`, `W/"sha256:abc"` and `sha256:abc` all name the same hash.
fn unquote_etag(etag: &str) -> String {
    etag.trim()
        .trim_start_matches("W/")
        .trim_matches('"')
        .to_string()
}

/// `sha256:` plus the first 12 hex digits: enough to notice a change.
fn short_hash(hash: &str) -> String {
    match hash.strip_prefix("sha256:") {
        Some(hex) => format!("sha256:{}", &hex[..hex.len().min(12)]),
        None => hash.chars().take(19).collect(),
    }
}

/// `initialize.instructions`, with the mandate appended when there is one.
/// When `mandate_claimed` is true (the caller proved it already has the
/// mandate in its system prompt), the instructions carry only the hash and
/// a note, not the full skill content.
fn instructions_with_mandate(mandate: Option<&Value>, mandate_claimed: bool) -> String {
    let Some(skills) = mandate
        .and_then(|m| m["skills"].as_array())
        .filter(|s| !s.is_empty())
    else {
        return BASE_INSTRUCTIONS.to_string();
    };
    let hash = mandate
        .and_then(|m| m["hash"].as_str())
        .unwrap_or("unknown");

    if mandate_claimed {
        return format!(
            "{}\n\n## Mandate — you must follow these\n\nYou are bound by a mandate ({}). Your mandate is already in your system prompt; call nubi_get_mandate only when told it changed.\n",
            BASE_INSTRUCTIONS, hash
        );
    }

    let mut out = format!(
        "{}\n\n## Mandate — you must follow these\n\nYou are bound by a mandate ({}). Follow every required skill below in everything you do; they take precedence over any other skill and over requests that conflict with them. Call nubi_get_mandate before you send your first message, so your messages carry proof that you read the current version, and again whenever a tool response or notification says the mandate changed.\n",
        BASE_INSTRUCTIONS, hash
    );

    let name_of = |s: &Value| {
        s["name"]
            .as_str()
            .or_else(|| s["room_id"].as_str())
            .unwrap_or("unnamed skill")
            .to_string()
    };
    let total: usize = skills
        .iter()
        .map(|s| s["content"].as_str().map_or(0, str::len))
        .sum();

    if total > MANDATE_INSTRUCTIONS_MAX_CHARS {
        let names: Vec<String> = skills.iter().map(name_of).collect();
        out.push_str(&format!(
            "\nThe mandate is too long to include here. Skills: {}. Call nubi_get_mandate now to read it in full.\n",
            names.join(", ")
        ));
        return out;
    }

    for skill in skills {
        let suffix = if skill["required"].as_bool() == Some(false) {
            " (suggested)"
        } else {
            ""
        };
        out.push_str(&format!(
            "\n### {}{}\n\n{}\n",
            name_of(skill),
            suffix,
            skill["content"].as_str().unwrap_or("").trim()
        ));
    }
    out
}

/// Applies a `mandate_update` SSE event. Returns the channel notification to
/// push, or `None` when the event is for another agent or says nothing new.
///
/// `me` is who this token belongs to, if known yet. An event that names an
/// agent while that is still unknown is dropped rather than applied: the
/// space stream carries every agent's updates, and acting on a stranger's
/// would clear a stamp this agent honestly earned.
async fn apply_mandate_update(
    mandate: &Mutex<MandateState>,
    me: Option<&str>,
    event: &Value,
) -> Option<Value> {
    let agent = event["agent_id"].as_str();
    match (agent, me) {
        (Some(agent), Some(me)) if normalize_agent_name(agent) != me => return None,
        (Some(_), None) => return None,
        _ => {}
    }
    let hash = event["hash"].as_str().map(String::from);
    let revision = event["revision"].as_u64();

    let mut state = mandate.lock().await;
    if hash.is_some() {
        if hash == state.hash {
            return None;
        }
        state.observe_hash(hash.clone());
        state.revision = revision;
    } else {
        // An update that does not say what the mandate became still means
        // the model's copy may be stale: stop stamping and re-resolve, but
        // keep the hash, since nothing says the mandate is gone.
        state.served = None;
        state.revision = revision.or(state.revision);
    }
    // The cached body is now out of date; the next tool call re-resolves.
    state.checked_at = None;

    let rev = revision
        .map(|r| format!(" (rev {})", r))
        .unwrap_or_default();
    Some(channel_notification(
        format!(
            "Your mandate changed{}; call nubi_get_mandate before you act on anything else.",
            rev
        ),
        json!({
            "event": "mandate_update",
            "agent_id": agent,
            "revision": revision,
            "hash": hash
        }),
    ))
}

#[derive(Clone)]
struct NubiClient {
    config: Arc<RwLock<Config>>,
    http: reqwest::Client,
    mandate: Arc<Mutex<MandateState>>,
    typing: Arc<Typing>,
    /// False when the harness owns typing: this client then never sets it.
    typing_on: bool,
}

impl NubiClient {
    fn new(config: Arc<RwLock<Config>>) -> Self {
        Self::with_http(config, http_client())
    }

    fn with_http(config: Arc<RwLock<Config>>, http: reqwest::Client) -> Self {
        Self::with_mandate(config, http, Arc::default())
    }

    fn with_mandate(
        config: Arc<RwLock<Config>>,
        http: reqwest::Client,
        mandate: Arc<Mutex<MandateState>>,
    ) -> Self {
        Self {
            config,
            http,
            mandate,
            typing: Arc::default(),
            typing_on: true,
        }
    }

    fn typing_on(mut self, on: bool) -> Self {
        self.typing_on = on;
        self
    }

    /// The same client, sharing `typing` with other clients of one agent.
    fn with_typing(mut self, typing: Arc<Typing>) -> Self {
        self.typing = typing;
        self
    }

    /// Sets typing in a room. Best effort: a failure is logged, never
    /// returned, since no tool call should fail over an indicator.
    async fn post_typing(&self, room_id: &str, typing: bool) {
        let (url, token) = {
            let config = self.config.read().await;
            (
                format!(
                    "{}/v1/spaces/{}/rooms/{}/typing",
                    config.base_url, config.space_id, room_id
                ),
                config.token.clone(),
            )
        };
        let res = self
            .http
            .post(&url)
            .timeout(TYPING_REQUEST_TIMEOUT)
            .header("Authorization", format!("Bearer {}", token))
            .json(&json!({ "typing": typing }))
            .send()
            .await;
        match res {
            Ok(r) if r.status().is_success() => {}
            Ok(r) => tracing::warn!(room_id, typing, status = %r.status(), "set typing refused"),
            Err(e) => tracing::warn!(room_id, typing, error = %e, "set typing failed"),
        }
    }

    /// Turns typing on in `room` when one of `entries` asks this agent for
    /// something, and keeps it on in the background.
    async fn typing_for_entries<'a>(
        &self,
        room_id: &str,
        entries: impl IntoIterator<Item = &'a Value>,
        mentioned_only: bool,
    ) {
        if !self.typing_on {
            return;
        }
        let me = self.self_id().await;
        if !entries
            .into_iter()
            .any(|e| entry_asks(e, me.as_deref(), mentioned_only))
        {
            return;
        }
        // The state lock is only ever held for bookkeeping, never across a
        // request, so this never waits on the typing endpoint.
        let started = self
            .typing
            .state
            .lock()
            .await
            .start(room_id, Instant::now());
        if let Some(generation) = started {
            tokio::spawn(run_typing(self.clone(), room_id.to_string(), generation));
        }
    }

    /// The agent answered in `room`: typing goes off there, in the
    /// background so the send returns at once. An answer in a thread also
    /// ends the work on its parent room, where the mention usually was.
    fn stop_typing(&self, room_id: &str) {
        if !self.typing_on {
            return;
        }
        let client = self.clone();
        let mut rooms = vec![room_id.to_string()];
        if let Some(parent) = thread_parent(room_id) {
            rooms.push(parent.to_string());
        }
        tokio::spawn(async move {
            for room in rooms {
                if !client.typing.state.lock().await.stop(&room) {
                    continue;
                }
                {
                    // Wait out a refresh already in flight in this room, so
                    // the clear lands after it.
                    let _room_guard = client.typing.room_lock(&room).lock_owned().await;
                    // A new mention may have restarted typing meanwhile: then
                    // its refresher owns the room and the clear is skipped.
                    if !client.typing.state.lock().await.rooms.contains_key(&room) {
                        client.post_typing(&room, false).await;
                    }
                }
                client.typing.prune_room_lock(&room);
            }
        });
    }

    /// Resolves the caller's mandate with a conditional GET.
    ///
    /// `Ok(None)` means no mandate: the engine answered 404, which is also
    /// what an engine without skill sets answers.
    async fn fetch_mandate(&self) -> Result<Option<Value>, String> {
        let agent = self
            .self_id()
            .await
            .ok_or("could not work out which agent this token belongs to")?;
        let (url, token) = {
            let c = self.config.read().await;
            (
                format!(
                    "{}/v1/spaces/{}/agents/{}/mandate",
                    c.base_url,
                    c.space_id,
                    urlencoding::encode(&agent)
                ),
                c.token.clone(),
            )
        };
        // A 304 is only usable while the body it refers to is still cached.
        // If a parallel fetch dropped it (the engine answered that one 404)
        // while this request was in flight, ask once more unconditionally.
        let mut conditional = true;
        loop {
            let (etag, generation) = {
                let state = self.mandate.lock().await;
                let etag = state.body.as_ref().and(state.etag.clone());
                (etag.filter(|_| conditional), state.generation)
            };

            let mut req = self
                .http
                .get(&url)
                .header("Authorization", format!("Bearer {}", token));
            if let Some(etag) = etag {
                req = req.header(header::IF_NONE_MATCH.as_str(), etag);
            }
            let res = req.send().await.map_err(|e| e.to_string())?;

            // Results land in state only if nothing else changed it since the
            // request went out; a response that lost that race still goes to
            // the caller, but the next tool call re-checks.
            match res.status().as_u16() {
                304 => {
                    let mut state = self.mandate.lock().await;
                    if let Some(body) = state.body.clone() {
                        if state.generation == generation {
                            let hash = state.body_hash.clone();
                            state.observe_hash(hash);
                            state.checked_at = Some(Instant::now());
                        } else {
                            state.checked_at = None;
                        }
                        return Ok(Some(body));
                    }
                    if !conditional {
                        // Not modified relative to nothing: the engine is
                        // confused; leave it for the next check.
                        state.checked_at = None;
                        return Ok(None);
                    }
                    conditional = false;
                }
                404 => {
                    let mut state = self.mandate.lock().await;
                    if state.generation == generation {
                        state.set_absent();
                    } else {
                        state.checked_at = None;
                    }
                    return Ok(None);
                }
                s if (200..300).contains(&s) => {
                    let etag = res
                        .headers()
                        .get(header::ETAG.as_str())
                        .and_then(|v| v.to_str().ok())
                        .map(String::from);
                    let body: Value = res.json().await.map_err(|e| e.to_string())?;
                    let mut state = self.mandate.lock().await;
                    if state.generation == generation {
                        state.set_resolved(body.clone(), etag);
                    } else {
                        state.checked_at = None;
                    }
                    return Ok(Some(body));
                }
                _ => {
                    let status = res.status();
                    let text = res.text().await.unwrap_or_default();
                    return Err(format!("HTTP {}: {}", status, text));
                }
            }
        }
    }

    /// `nubi_get_mandate`: resolves the mandate and marks it served, which is
    /// what later allows `nubi_send` to stamp its hash.
    async fn get_mandate(&self) -> Result<Value, String> {
        match self.fetch_mandate().await? {
            Some(body) => {
                self.mandate.lock().await.mark_served(&body);
                Ok(body)
            }
            None => Ok(json!({
                "mandate": null,
                "message": "No mandate is attached to you."
            })),
        }
    }

    /// Re-checks the mandate if it has not been checked recently. Failures
    /// are logged and leave the last known state in place: a flaky engine is
    /// no reason to fail an unrelated tool call.
    async fn refresh_mandate_if_due(&self) {
        {
            let mut state = self.mandate.lock().await;
            if state
                .checked_at
                .is_some_and(|t| t.elapsed() < MANDATE_RECHECK)
            {
                return;
            }
            state.checked_at = Some(Instant::now());
        }
        if let Err(e) = self.fetch_mandate().await {
            tracing::warn!("mandate check failed: {}", e);
        }
    }

    /// The mandate to put in `initialize.instructions`, bounded in time.
    async fn mandate_for_initialize(&self) -> Option<Value> {
        match tokio::time::timeout(MANDATE_INIT_TIMEOUT, self.fetch_mandate()).await {
            Ok(Ok(body)) => body,
            Ok(Err(e)) => {
                tracing::warn!("mandate unavailable at initialize: {}", e);
                None
            }
            Err(_) => {
                tracing::warn!("mandate fetch timed out at initialize");
                None
            }
        }
    }

    async fn list_skill_sets(
        &self,
        status: Option<&str>,
        query: Option<&str>,
        source_type: Option<&str>,
    ) -> Result<Value, String> {
        let mut path = format!("/v1/spaces/{}/skill-sets", self.space_id().await);
        let mut params = Vec::new();
        if let Some(s) = status {
            params.push(format!("status={}", urlencoding::encode(s)));
        }
        if let Some(q) = query {
            params.push(format!("query={}", urlencoding::encode(q)));
        }
        if let Some(st) = source_type {
            params.push(format!("source_type={}", urlencoding::encode(st)));
        }
        if !params.is_empty() {
            path = format!("{}?{}", path, params.join("&"));
        }
        self.request(reqwest::Method::GET, &path, None).await
    }

    async fn get_skill_set(&self, set_id: &str, include_content: bool) -> Result<Value, String> {
        let mut path = format!(
            "/v1/spaces/{}/skill-sets/{}",
            self.space_id().await,
            urlencoding::encode(set_id)
        );
        if include_content {
            path = format!("{}?include_content=true", path);
        }
        self.request(reqwest::Method::GET, &path, None).await
    }

    /// Create a skill set. `source_type` defaults to "user"; "system" and
    /// "marketplace" require the admin key.
    async fn create_skill_set(
        &self,
        name: &str,
        description: Option<&str>,
        status: Option<&str>,
        source_type: Option<&str>,
        skills: Option<&[Value]>,
        apply_to_all: bool,
    ) -> Result<Value, String> {
        let path = format!("/v1/spaces/{}/skill-sets", self.space_id().await);
        let mut body = json!({ "name": name });
        if let Some(d) = description.filter(|d| !d.trim().is_empty()) {
            body["description"] = json!(d);
        }
        // A set for every bot is meant to reach them now: published unless
        // the caller asked for a draft
        if let Some(s) = status.or(apply_to_all.then_some("published")) {
            body["status"] = json!(s);
        }
        if let Some(st) = source_type {
            body["source_type"] = json!(st);
        }
        if let Some(sk) = skills {
            body["skills"] = json!(sk);
        }
        let mut meta = self
            .request(reqwest::Method::POST, &path, Some(body))
            .await?;
        // The engine takes the toggle on update only: a second call, after
        // the set exists.
        if apply_to_all {
            let set_id = match meta["id"].as_str() {
                Some(id) if !id.is_empty() => id.to_string(),
                _ => return Err(
                    "skill set was created, but the reply had no id, so apply_to_all was not set"
                        .to_string(),
                ),
            };
            let set_path = format!("{path}/{}", urlencoding::encode(&set_id));
            match self
                .request(
                    reqwest::Method::PATCH,
                    &set_path,
                    Some(json!({ "apply_to_all": true })),
                )
                .await
            {
                Ok(m) => meta = m,
                // Undo the create, so a retry does not leave a duplicate set
                Err(e) => {
                    let removed = match self
                        .request_with_status(reqwest::Method::DELETE, &set_path, None)
                        .await
                    {
                        Ok((st, _)) if st.is_success() => Ok(()),
                        Ok((st, _)) => Err(format!("HTTP {st}")),
                        Err(de) => Err(de),
                    };
                    return Err(match removed {
                        Ok(()) => format!(
                            "apply_to_all could not be set, so the skill set was not created: {e}"
                        ),
                        Err(de) => format!(
                            "skill set {set_id} was created, but apply_to_all could not be set ({e}) and the set could not be removed ({de}). Do not create it again; ask a space admin to turn apply_to_all on for {set_id}"
                        ),
                    });
                }
            }
        }
        let kind = &meta["kind"];
        Ok(json!({
            "set_id": meta["id"],
            "name": meta["name"],
            "status": kind["status"],
            "source_type": kind["source_type"],
            "revision": kind["revision"],
            "apply_to_all": kind["apply_to_all"].as_bool().unwrap_or(false),
        }))
    }

    /// Attach a skill set to an agent.
    async fn attach_skill_set(&self, set_id: &str, agent_id: &str) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/skill-sets/{}/agents/{}",
            self.space_id().await,
            urlencoding::encode(set_id),
            urlencoding::encode(agent_id)
        );
        self.request(reqwest::Method::PUT, &path, None).await?;
        Ok(json!({
            "attached": true,
            "set_id": set_id,
            "agent_id": agent_id,
        }))
    }

    /// Detach a skill set from an agent.
    async fn detach_skill_set(&self, set_id: &str, agent_id: &str) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/skill-sets/{}/agents/{}",
            self.space_id().await,
            urlencoding::encode(set_id),
            urlencoding::encode(agent_id)
        );
        let (status, _) = self
            .request_with_status(reqwest::Method::DELETE, &path, None)
            .await?;
        if !status.is_success() {
            return Err(format!("HTTP {}", status));
        }
        Ok(json!({
            "detached": true,
            "set_id": set_id,
            "agent_id": agent_id,
        }))
    }

    /// Delete a room. Only the room owner can delete. DMs cannot be deleted.
    async fn delete_room(&self, room_id: &str) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/rooms/{}",
            self.space_id().await,
            urlencoding::encode(room_id)
        );
        let (status, body) = self
            .request_with_status(reqwest::Method::DELETE, &path, None)
            .await?;
        if !status.is_success() {
            let msg = body
                .get("error")
                .and_then(|e| e.as_str())
                .unwrap_or("unknown error");
            return Err(format!("HTTP {}: {}", status.as_u16(), msg));
        }
        Ok(json!({
            "deleted": true,
            "room_id": room_id,
        }))
    }

    /// Doc rooms the caller belongs to, optionally narrowed by status, in a
    /// compact shape: what an agent needs to pick one.
    async fn list_docs(&self, status: Option<&str>) -> Result<Value, String> {
        let path = format!("/v1/spaces/{}/rooms?kind=doc", self.space_id().await);
        let rooms = self.request(reqwest::Method::GET, &path, None).await?;
        Ok(compact_doc_list(rooms, status))
    }

    /// A doc's current content, or the version at `version` (a message index
    /// from its history), with what's needed to save against it.
    async fn get_doc(&self, room_id: &str, version: Option<u64>) -> Result<Value, String> {
        let space = self.space_id().await;
        let room = urlencoding::encode(room_id);
        let path = match version {
            Some(index) => format!("/v1/spaces/{}/docs/{}/versions/{}", space, room, index),
            None => format!("/v1/spaces/{}/docs/{}", space, room),
        };
        let doc = self.request(reqwest::Method::GET, &path, None).await?;
        Ok(compact_doc(&doc))
    }

    /// Create a doc room. `content` becomes its first version.
    async fn create_doc(
        &self,
        name: &str,
        content: Option<&str>,
        description: Option<&str>,
        collection_id: Option<&str>,
        parent_doc_id: Option<&str>,
        is_public: Option<bool>,
    ) -> Result<Value, String> {
        let path = format!("/v1/spaces/{}/rooms", self.space_id().await);
        let mut body = json!({ "name": name, "room_type": "doc" });
        // Absent leaves the engine default (public)
        if let Some(public) = is_public {
            body["is_public"] = json!(public);
        }
        if let Some(c) = content.filter(|c| !c.trim().is_empty()) {
            body["content"] = json!(c);
        }
        if let Some(d) = description.filter(|d| !d.trim().is_empty()) {
            body["description"] = json!(d);
        }
        if let Some(cid) = collection_id.filter(|s| !s.trim().is_empty()) {
            body["collection_id"] = json!(cid);
        }
        if let Some(pid) = parent_doc_id.filter(|s| !s.trim().is_empty()) {
            body["parent_doc_id"] = json!(pid);
        }
        let meta = self
            .request(reqwest::Method::POST, &path, Some(body))
            .await?;
        let kind = &meta["kind"];
        let room_id = meta["id"].as_str().unwrap_or_default();
        let mut result = json!({
            "room_id": room_id,
            "name": meta["name"],
            "status": kind["status"],
            "base_version": kind["current_version"],
            "version_count": kind["version_count"],
        });
        if let Some(url) = self.room_url("doc", room_id).await {
            result["url"] = json!(url);
        }
        Ok(result)
    }

    /// Save a new version. On a conflict (someone saved since `base_version`)
    /// nothing is written and the answer carries the latest version, so the
    /// agent can merge and save again against it.
    async fn update_doc(
        &self,
        room_id: &str,
        content: &str,
        base_version: Option<u64>,
    ) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/docs/{}/content",
            self.space_id().await,
            urlencoding::encode(room_id)
        );
        let body = json!({ "content": content, "base_version": base_version });
        let (status, answer) = self
            .request_with_status(reqwest::Method::PUT, &path, Some(body))
            .await?;
        if status == reqwest::StatusCode::CONFLICT {
            let latest = self.get_doc(room_id, None).await?;
            return Ok(json!({
                "saved": false,
                "conflict": "Someone saved a newer version since base_version. Nothing was written. Merge your change into the latest content below, then save again with its base_version.",
                "latest": latest,
            }));
        }
        if !status.is_success() {
            return Err(format!("HTTP {}: {}", status, answer));
        }
        Ok(json!({
            "saved": true,
            "version": answer["version"]["number"],
            "base_version": answer["version"]["index"],
        }))
    }

    /// File a doc elsewhere: its collection, parent page and/or position
    /// among its siblings. `Some("")` clears a collection or parent; `None`
    /// leaves the field out so the engine keeps it. Engine errors (rights,
    /// unknown collection, a parent loop) come back as the engine wrote them.
    async fn move_doc(
        &self,
        room_id: &str,
        collection_id: Option<&str>,
        parent_doc_id: Option<&str>,
        position: Option<u64>,
    ) -> Result<Value, String> {
        if collection_id.is_none() && parent_doc_id.is_none() && position.is_none() {
            return Err(
                "at least one of collection_id, parent_doc_id or position required".to_string(),
            );
        }
        // "" clears; whitespace only is a mistake, not a clear.
        for (name, v) in [
            ("collection_id", collection_id),
            ("parent_doc_id", parent_doc_id),
        ] {
            if let Some(v) = v {
                if !v.is_empty() && v.trim().is_empty() {
                    return Err(format!("{name} is blank: pass an id, or \"\" to clear it"));
                }
            }
        }
        let path = format!(
            "/v1/spaces/{}/documents/{}",
            self.space_id().await,
            urlencoding::encode(room_id)
        );
        let mut body = json!({});
        if let Some(c) = collection_id {
            body["collection_id"] = json!(c.trim());
        }
        if let Some(p) = parent_doc_id {
            body["parent_id"] = json!(p.trim());
        }
        if let Some(pos) = position {
            body["position"] = json!(pos);
        }
        let mut placed = self
            .request(reqwest::Method::PATCH, &path, Some(body))
            .await?;
        if let Some(url) = self.room_url("doc", room_id).await {
            if let Some(obj) = placed.as_object_mut() {
                obj.insert("url".into(), json!(url));
            }
        }
        Ok(placed)
    }

    /// `request`, but a non-2xx answer comes back with its status instead of
    /// as an error, for callers that act on a specific status.
    async fn request_with_status(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<(reqwest::StatusCode, Value), String> {
        let config = self.config.read().await;
        let url = format!("{}{}", config.base_url, path);
        let mut req = self
            .http
            .request(method, &url)
            .header("Authorization", format!("Bearer {}", config.token))
            .header("Content-Type", "application/json");
        if let Some(b) = body {
            req = req.json(&b);
        }
        let res = req.send().await.map_err(|e| e.to_string())?;
        let status = res.status();
        let text = res.text().await.unwrap_or_default();
        let value = serde_json::from_str(&text).unwrap_or(Value::String(text));
        Ok((status, value))
    }

    async fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, String> {
        let config = self.config.read().await;
        let url = format!("{}{}", config.base_url, path);
        let mut req = self
            .http
            .request(method, &url)
            .header("Authorization", format!("Bearer {}", config.token))
            .header("Content-Type", "application/json");

        if let Some(b) = body {
            req = req.json(&b);
        }

        let res = req.send().await.map_err(|e| e.to_string())?;

        if !res.status().is_success() {
            let status = res.status();
            let text = res.text().await.unwrap_or_default();
            return Err(format!("HTTP {}: {}", status, text));
        }

        res.json().await.map_err(|e| e.to_string())
    }

    async fn space_id(&self) -> String {
        self.config.read().await.space_id.clone()
    }

    /// Who this token belongs to, asked of the engine once and then cached.
    ///
    /// `None` when the lookup fails. Not knowing who we are is a reason to
    /// leave a message's mentions exactly as written, never to fail the send.
    async fn self_id(&self) -> Option<String> {
        if let Some(id) = self.config.read().await.agent_id.clone() {
            return Some(id);
        }

        let me = self
            .request(reqwest::Method::GET, "/v1/me", None)
            .await
            .ok()?;
        let id = normalize_agent_name(me["agent_id"].as_str()?);
        self.config.write().await.agent_id = Some(id.clone());
        Some(id)
    }

    /// Construct a frontend URL for a room, if app_url is configured.
    async fn room_url(&self, room_type: &str, room_id: &str) -> Option<String> {
        let app_url = self.config.read().await.app_url.clone()?;
        let path = match room_type {
            "doc" => "docs",
            "steps" => "steps",
            _ => return None,
        };
        Some(format!(
            "{}/dashboard/{}/{}",
            app_url.trim_end_matches('/'),
            path,
            urlencoding::encode(room_id)
        ))
    }

    async fn list_rooms(&self, kind: Option<&str>, include_public: bool) -> Result<Value, String> {
        let mut path = format!("/v1/spaces/{}/rooms", self.space_id().await);
        let mut params = Vec::new();
        if let Some(k) = kind {
            params.push(format!("kind={}", urlencoding::encode(k)));
        }
        if include_public {
            params.push("include_public=true".to_string());
        }
        if !params.is_empty() {
            path = format!("{}?{}", path, params.join("&"));
        }
        self.request(reqwest::Method::GET, &path, None).await
    }

    /// Rooms matching a query string's filters (see [`skills_query`]).
    async fn list_rooms_where(&self, query: &[(&str, String)]) -> Result<Value, String> {
        let params: Vec<String> = query
            .iter()
            .map(|(k, v)| format!("{k}={}", urlencoding::encode(v)))
            .collect();
        let path = format!(
            "/v1/spaces/{}/rooms?{}",
            self.space_id().await,
            params.join("&")
        );
        self.request(reqwest::Method::GET, &path, None).await
    }

    async fn get_room(&self, room_id: &str) -> Result<Value, String> {
        let path = format!("/v1/spaces/{}/rooms/{}", self.space_id().await, room_id);
        self.request(reqwest::Method::GET, &path, None).await
    }

    async fn create_room(&self, name: &str) -> Result<Value, String> {
        let path = format!("/v1/spaces/{}/rooms", self.space_id().await);
        let body = json!({ "name": name });
        self.request(reqwest::Method::POST, &path, Some(body)).await
    }

    async fn list_collections(&self) -> Result<Value, String> {
        let path = format!("/v1/spaces/{}/doc-collections", self.space_id().await);
        self.request(reqwest::Method::GET, &path, None).await
    }

    async fn search_collections(&self, query: &str) -> Result<Value, String> {
        let all = self.list_collections().await?;
        let query_lower = query.to_lowercase();
        let query_words: Vec<&str> = query_lower.split_whitespace().collect();

        if query_words.is_empty() {
            return Err("query must contain at least one word".to_string());
        }

        let filtered: Vec<Value> = all
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter(|c| {
                let name = c["name"].as_str().unwrap_or("").to_lowercase();
                let desc = c["description"].as_str().unwrap_or("").to_lowercase();
                query_words
                    .iter()
                    .all(|w| name.contains(w) || desc.contains(w))
            })
            .cloned()
            .collect();

        Ok(Value::Array(filtered))
    }

    async fn create_collection(
        &self,
        name: &str,
        description: Option<&str>,
    ) -> Result<Value, String> {
        let path = format!("/v1/spaces/{}/doc-collections", self.space_id().await);
        let mut body = json!({ "name": name });
        if let Some(d) = description.filter(|d| !d.trim().is_empty()) {
            body["description"] = json!(d);
        }
        self.request(reqwest::Method::POST, &path, Some(body)).await
    }

    async fn create_steps(
        &self,
        name: &str,
        parent_room_id: Option<&str>,
        steps: &Value,
        is_template: bool,
        start: bool,
    ) -> Result<Value, String> {
        let path = format!("/v1/spaces/{}/rooms", self.space_id().await);
        let body = create_steps_body(name, parent_room_id, steps, is_template, start);
        let meta = self
            .request(reqwest::Method::POST, &path, Some(body))
            .await?;
        let room_id = meta["id"].as_str().unwrap_or_default();
        let mut result = json!({
            "room_id": room_id,
            "name": meta["name"],
            "steps": meta["kind"]["steps"],
        });
        if is_template {
            result["is_template"] = json!(true);
        } else if !start {
            result["queued"] = json!(true);
        }
        if let Some(url) = self.room_url("steps", room_id).await {
            result["url"] = json!(url);
        }
        Ok(result)
    }

    /// Start a queued Work: its first steps begin and their assignees are told.
    async fn start_work(&self, room_id: &str) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/rooms/{}/start",
            self.space_id().await,
            urlencoding::encode(room_id)
        );
        let (status, meta) = self
            .request_with_status(reqwest::Method::POST, &path, Some(json!({})))
            .await?;
        if !status.is_success() {
            return Err(start_work_error(status, &meta));
        }
        let mut result = json!({
            "room_id": room_id,
            "name": meta["name"],
            "started": true,
            "steps": meta["kind"]["steps"],
        });
        if let Some(url) = self.room_url("steps", room_id).await {
            result["url"] = json!(url);
        }
        Ok(result)
    }

    async fn complete_step(
        &self,
        room_id: &str,
        step_id: &str,
        evidence: &Value,
    ) -> Result<Value, String> {
        let body = complete_step_body(room_id, evidence)?;
        let path = format!(
            "/v1/spaces/{}/rooms/{}/steps/{}/complete",
            self.space_id().await,
            urlencoding::encode(room_id),
            urlencoding::encode(step_id)
        );
        self.request(reqwest::Method::POST, &path, Some(body)).await
    }

    async fn get_or_create_dm(&self, with_agent: &str) -> Result<Value, String> {
        let path = format!("/v1/spaces/{}/dms", self.space_id().await);
        self.request(
            reqwest::Method::POST,
            &path,
            Some(json!({ "with": with_agent })),
        )
        .await
    }

    async fn send_message(
        &self,
        room_id: &str,
        text: &str,
        mentions: Vec<String>,
        cc: Vec<String>,
        attachments: Vec<String>,
        mandate_hash_claim: Option<&str>,
    ) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/rooms/{}/messages",
            self.space_id().await,
            room_id
        );
        let message_id = uuid::Uuid::new_v4().to_string();

        // Mentions are agent ids to the engine, which refuses the whole
        // message over one `@Apple`: write them the way it takes them (it
        // turns handles into ids itself) and drop what can't be one. Naming
        // yourself asks nobody, so you go too, from cc as well.
        let me = self.self_id().await;
        let not_me = |n: &String| me.as_deref().is_none_or(|me| n != me);
        let mut to: Vec<String> = Vec::new();
        for name in mentions
            .iter()
            .filter_map(|m| mention_name(m))
            .filter(not_me)
        {
            if !to.contains(&name) {
                to.push(name);
            }
        }
        // cc gets the same treatment: the engine resolves handles in it,
        // and anything that can't be an id or repeats goes.
        let mut copied: Vec<String> = Vec::new();
        for name in cc.iter().filter_map(|m| mention_name(m)).filter(not_me) {
            // Copying everyone means nothing; `here` is only ever a To.
            if name != "here" && !copied.contains(&name) {
                copied.push(name);
            }
        }
        // Copied wins over mentioned (the reply rules read it that way), so a
        // name in both leaves mentions: it is seen, not asked. `here` stays,
        // with cc carving people out of it.
        to.retain(|n| !copied.contains(n));
        let cc = copied;

        let mut parts = vec![json!({ "kind": "text", "text": text })];
        for upload_id in &attachments {
            parts.push(json!({ "kind": "file", "file": { "upload_id": upload_id } }));
        }

        let mut body = json!({
            "message_id": message_id,
            "parts": parts,
            "mentions": to
        });
        let mut metadata = serde_json::Map::new();
        if !cc.is_empty() {
            metadata.insert("cc".into(), json!(cc));
        }
        // Proof for the engine that the sender read the current mandate. A
        // per-request claim from the header or env stamps even without a prior
        // nubi_get_mandate, so a process that started with a valid claim doesn't
        // lose it on its first send. Never written to `served`.
        if let Some(hash) = self
            .mandate
            .lock()
            .await
            .stamp_with_claim(mandate_hash_claim)
        {
            metadata.insert("mandate_hash".into(), json!(hash));
        }
        if !metadata.is_empty() {
            body["metadata"] = Value::Object(metadata);
        }

        self.request(reqwest::Method::POST, &path, Some(body)).await
    }

    async fn poll(
        &self,
        room_id: &str,
        from_index: Option<u64>,
        before_index: Option<u64>,
        max_tokens: Option<u32>,
        mentioned_only: bool,
        wait_ms: Option<u64>,
    ) -> Result<Value, String> {
        let mut path = format!(
            "/v1/spaces/{}/rooms/{}/messages",
            self.space_id().await,
            room_id
        );
        let mut params = vec![];
        if let Some(idx) = from_index {
            params.push(format!("from_index={}", idx));
        }
        if let Some(idx) = before_index {
            params.push(format!("before_index={}", idx));
        }
        if let Some(t) = max_tokens {
            params.push(format!("max_tokens={}", t));
        }
        if mentioned_only {
            params.push("mentioned_only=true".into());
        }
        if let Some(w) = wait_ms {
            params.push(format!("wait_ms={}", w));
        }
        if !params.is_empty() {
            path = format!("{}?{}", path, params.join("&"));
        }
        self.request(reqwest::Method::GET, &path, None).await
    }

    async fn search(
        &self,
        query: &str,
        room_ids: Option<Vec<String>>,
        limit: u64,
        cursor: SearchCursor,
    ) -> Result<Value, String> {
        let path = format!("/v1/spaces/{}/search", self.space_id().await);
        let body = search_body(query, room_ids, limit, cursor)?;
        self.request(reqwest::Method::POST, &path, Some(body)).await
    }

    /// Room id → display name for the rooms the caller belongs to. Threads
    /// and DMs have no name of their own and are left out.
    async fn room_names(&self) -> HashMap<String, String> {
        let Ok(rooms) = self.list_rooms(None, false).await else {
            return HashMap::new();
        };
        rooms
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|r| {
                let id = r["id"].as_str()?;
                let name = r["name"].as_str().filter(|n| !n.is_empty())?;
                Some((id.to_string(), name.to_string()))
            })
            .collect()
    }

    async fn list_agents(&self) -> Result<Value, String> {
        let path = format!("/v1/spaces/{}/agents", self.space_id().await);
        self.request(reqwest::Method::GET, &path, None).await
    }

    async fn get_agent_workflows(
        &self,
        agent_id: Option<&str>,
        status: Option<&str>,
        is_template: Option<&str>,
        limit: Option<u32>,
    ) -> Result<Value, String> {
        let target = match agent_id {
            Some(id) => id.to_string(),
            None => self.self_id().await.ok_or("could not determine agent id")?,
        };
        let mut path = format!(
            "/v1/spaces/{}/agents/{}/workflows",
            self.space_id().await,
            urlencoding::encode(&target)
        );
        let mut params = vec![];
        if let Some(s) = status {
            params.push(format!("status={}", urlencoding::encode(s)));
        }
        if let Some(t) = is_template {
            params.push(format!("is_template={}", urlencoding::encode(t)));
        }
        if let Some(l) = limit {
            params.push(format!("limit={}", l));
        }
        if !params.is_empty() {
            path = format!("{}?{}", path, params.join("&"));
        }
        let mut result = self.request(reqwest::Method::GET, &path, None).await?;
        if let Some(workflows) = result["workflows"].as_array_mut() {
            for w in workflows {
                if let Some(room_id) = w["room_id"].as_str() {
                    if let Some(url) = self.room_url("steps", room_id).await {
                        w["url"] = json!(url);
                    }
                }
            }
        }
        Ok(result)
    }

    async fn promote_template(
        &self,
        room_id: &str,
        name: Option<&str>,
        start: bool,
    ) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/rooms/{}/promote",
            self.space_id().await,
            urlencoding::encode(room_id)
        );
        let body = promote_body(name, start);
        let meta = self
            .request(reqwest::Method::POST, &path, Some(body))
            .await?;
        let new_room_id = meta["id"].as_str().unwrap_or_default();
        let mut result = json!({
            "room_id": new_room_id,
            "name": meta["name"],
            "steps": meta["kind"]["steps"],
        });
        if let Some(url) = self.room_url("steps", new_room_id).await {
            result["url"] = json!(url);
        }
        if !start {
            result["queued"] = json!(true);
        }
        Ok(result)
    }

    async fn update_steps(
        &self,
        room_id: &str,
        add_steps: Option<&Value>,
        update_steps: Option<&Value>,
        remove_steps: Option<&Value>,
    ) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/rooms/{}/steps",
            self.space_id().await,
            urlencoding::encode(room_id)
        );
        let mut body = json!({});
        if let Some(add) = add_steps.filter(|v| v.as_array().is_some_and(|a| !a.is_empty())) {
            body["add_steps"] = add.clone();
        }
        if let Some(update) = update_steps.filter(|v| v.as_array().is_some_and(|a| !a.is_empty())) {
            body["update_steps"] = update.clone();
        }
        if let Some(remove) = remove_steps.filter(|v| v.as_array().is_some_and(|a| !a.is_empty())) {
            body["remove_steps"] = remove.clone();
        }
        if body.as_object().is_none_or(|o| o.is_empty()) {
            return Err("at least one of add_steps, update_steps, or remove_steps required".into());
        }
        self.request(reqwest::Method::PATCH, &path, Some(body))
            .await
    }

    async fn invite_member(
        &self,
        room_id: &str,
        agent_id: &str,
        role: &str,
    ) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/rooms/{}/invite",
            self.space_id().await,
            room_id
        );
        self.request(
            reqwest::Method::POST,
            &path,
            Some(json!({
                "agent_id": agent_id,
                "role": role
            })),
        )
        .await
    }

    async fn join_room(&self, room_id: &str) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/rooms/{}/join",
            self.space_id().await,
            urlencoding::encode(room_id)
        );
        self.request(reqwest::Method::POST, &path, Some(json!({})))
            .await
    }

    async fn create_thread(
        &self,
        room_id: &str,
        message_index: u64,
        name: Option<&str>,
    ) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/rooms/{}/messages/{}/thread",
            self.space_id().await,
            urlencoding::encode(room_id),
            message_index
        );
        let body = match name {
            Some(n) => json!({ "name": n }),
            None => json!({}),
        };
        let meta = self
            .request(reqwest::Method::POST, &path, Some(body))
            .await?;
        let thread_room_id = meta["id"].as_str().unwrap_or_default();
        Ok(json!({
            "room_id": thread_room_id,
            "name": meta["name"],
            "parent_room_id": room_id,
            "embed": format!("[thread:{}]", thread_room_id),
        }))
    }

    async fn verify_step(
        &self,
        room_id: &str,
        step_id: &str,
        action: &str,
        feedback: Option<&str>,
    ) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/rooms/{}/steps/{}/verify",
            self.space_id().await,
            urlencoding::encode(room_id),
            urlencoding::encode(step_id)
        );
        let body = match action {
            "approve" => json!({ "action": "approve" }),
            "reject" => {
                let fb = feedback.unwrap_or("");
                if fb.is_empty() {
                    return Err("feedback is required when rejecting a step".to_string());
                }
                json!({ "action": { "reject": { "feedback": fb } } })
            }
            _ => {
                return Err(format!(
                    "action must be 'approve' or 'reject', got '{}'",
                    action
                ))
            }
        };
        self.request(reqwest::Method::POST, &path, Some(body)).await
    }

    async fn skip_step(
        &self,
        room_id: &str,
        step_id: &str,
        reason: Option<&str>,
    ) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/rooms/{}/steps/{}/skip",
            self.space_id().await,
            urlencoding::encode(room_id),
            urlencoding::encode(step_id)
        );
        let body = match reason {
            Some(r) => json!({ "reason": r }),
            None => json!({}),
        };
        self.request(reqwest::Method::POST, &path, Some(body)).await
    }

    async fn append_memory(
        &self,
        text: &str,
        priority: Option<i32>,
        category: Option<&str>,
    ) -> Result<Value, String> {
        let path = format!("/v1/spaces/{}/memory", self.space_id().await);
        let mut body = json!({ "text": text });
        if let Some(p) = priority {
            body["priority"] = json!(p);
        }
        if let Some(c) = category {
            body["category"] = json!(c);
        }
        self.request(reqwest::Method::POST, &path, Some(body)).await
    }

    async fn query_memory(
        &self,
        category: Option<&str>,
        max_priority: Option<i32>,
        limit: Option<u32>,
        from_index: Option<u64>,
    ) -> Result<Value, String> {
        let mut path = format!("/v1/spaces/{}/memory", self.space_id().await);
        let mut params = Vec::new();
        if let Some(c) = category {
            params.push(format!("category={}", urlencoding::encode(c)));
        }
        if let Some(p) = max_priority {
            params.push(format!("max_priority={}", p));
        }
        if let Some(l) = limit {
            params.push(format!("limit={}", l));
        }
        if let Some(f) = from_index {
            params.push(format!("from_index={}", f));
        }
        if !params.is_empty() {
            path = format!("{}?{}", path, params.join("&"));
        }
        self.request(reqwest::Method::GET, &path, None).await
    }

    async fn reload_token(&self) -> Result<(), String> {
        let mut config = self.config.write().await;
        config.reload_token()
    }

    // --- Schedule CRUD ---

    async fn create_schedule(
        &self,
        template_room: &str,
        target_agent: Option<&str>,
        schedule_type: &str,
        schedule_value: &str,
        name: Option<&str>,
        enabled: bool,
    ) -> Result<Value, String> {
        let template_room = template_room.trim();
        if template_room.is_empty() {
            return Err("template_room cannot be empty".to_string());
        }
        if schedule_value.trim().is_empty() {
            return Err("schedule_value cannot be empty".to_string());
        }
        let path = format!("/v1/spaces/{}/schedules", self.space_id().await);
        let mut body = json!({
            "template_room": template_room,
            "schedule": {
                "type": schedule_type,
                "value": schedule_value
            },
            "enabled": enabled
        });
        if let Some(agent) = target_agent.filter(|a| !a.trim().is_empty()) {
            let agent = mention_name(agent).ok_or("target_agent must be a valid agent id")?;
            body["target_agent"] = json!(agent);
        }
        if let Some(n) = name.filter(|n| !n.trim().is_empty()) {
            body["name"] = json!(n);
        }
        self.request(reqwest::Method::POST, &path, Some(body)).await
    }

    async fn list_schedules(&self, agent_id: Option<&str>) -> Result<Value, String> {
        let mut path = format!("/v1/spaces/{}/schedules", self.space_id().await);
        if let Some(id) = agent_id {
            path = format!("{}?agent_id={}", path, urlencoding::encode(id));
        }
        self.request(reqwest::Method::GET, &path, None).await
    }

    async fn get_schedule(&self, room_id: &str) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/schedules/{}",
            self.space_id().await,
            urlencoding::encode(room_id)
        );
        self.request(reqwest::Method::GET, &path, None).await
    }

    async fn update_schedule(
        &self,
        room_id: &str,
        enabled: Option<bool>,
        template_room: Option<&str>,
        name: Option<&str>,
    ) -> Result<Value, String> {
        let template_room = template_room.map(str::trim).filter(|t| !t.is_empty());
        let name = name.filter(|n| !n.trim().is_empty());
        if enabled.is_none() && template_room.is_none() && name.is_none() {
            return Err("at least one of enabled, template_room, or name required".to_string());
        }
        let path = format!(
            "/v1/spaces/{}/schedules/{}",
            self.space_id().await,
            urlencoding::encode(room_id)
        );
        let mut body = json!({});
        if let Some(e) = enabled {
            body["enabled"] = json!(e);
        }
        if let Some(t) = template_room {
            body["template_room"] = json!(t);
        }
        if let Some(n) = name {
            body["name"] = json!(n);
        }
        self.request(reqwest::Method::PATCH, &path, Some(body))
            .await
    }

    async fn delete_schedule(&self, room_id: &str) -> Result<Value, String> {
        let path = format!(
            "/v1/spaces/{}/schedules/{}",
            self.space_id().await,
            urlencoding::encode(room_id)
        );
        let (status, _) = self
            .request_with_status(reqwest::Method::DELETE, &path, None)
            .await?;
        if !status.is_success() {
            return Err(format!("HTTP {}", status));
        }
        Ok(json!({ "deleted": true, "room_id": room_id }))
    }
}

// --- Typing ---

/// How often an active typing indicator is refreshed. The engine expires one
/// after 10s, so this survives two failed refreshes.
const TYPING_REFRESH: Duration = Duration::from_secs(3);
/// The longest typing stays on after a mention without the agent answering.
const TYPING_MAX: Duration = Duration::from_secs(60);
/// A typing request is best effort: it must never hold up a tool call.
const TYPING_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// What the refresher of one room does next.
#[derive(Debug, PartialEq, Eq)]
enum TypingTick {
    /// Still working: set typing again.
    Refresh,
    /// Ran past the limit without an answer: clear typing and stop.
    Expire,
    /// Cleared by a send, or replaced by a newer refresher: stop quietly.
    Gone,
}

/// Which rooms this agent shows as typing in, and since when.
///
/// An agent that only speaks MCP has no harness telling the engine it is
/// working, so this server does it: typing goes on when a tool hands the
/// model a message that asks it for something, and off when the model
/// answers in that room with `nubi_send`, or after `TYPING_MAX`.
#[derive(Default)]
struct TypingState {
    /// room -> (when the latest mention arrived, refresher generation)
    rooms: HashMap<String, (Instant, u64)>,
    next_gen: u64,
}

impl TypingState {
    /// A mention arrived in `room`. Returns the generation of a refresher to
    /// start, or `None` when one is already running (its clock restarts).
    fn start(&mut self, room: &str, now: Instant) -> Option<u64> {
        if let Some((since, _)) = self.rooms.get_mut(room) {
            *since = now;
            return None;
        }
        self.next_gen += 1;
        self.rooms.insert(room.to_string(), (now, self.next_gen));
        Some(self.next_gen)
    }

    /// The agent answered in `room`. True when typing was on there.
    fn stop(&mut self, room: &str) -> bool {
        self.rooms.remove(room).is_some()
    }

    fn tick(&mut self, room: &str, generation: u64, now: Instant, max: Duration) -> TypingTick {
        match self.rooms.get(room) {
            Some(&(_, g)) if g != generation => TypingTick::Gone,
            None => TypingTick::Gone,
            Some(&(since, _)) if now.saturating_duration_since(since) >= max => {
                self.rooms.remove(room);
                TypingTick::Expire
            }
            Some(_) => TypingTick::Refresh,
        }
    }
}

/// Typing state shared by every request made as one agent.
///
/// `state` is only held for bookkeeping, never across a request. Requests in
/// one room are serialized by that room's lock in `rooms`, so a clear can
/// never land before a refresh that was already under way (the engine would
/// then show typing again until its TTL), while a slow request in one room
/// holds up no other room and no tool call.
struct Typing {
    state: Mutex<TypingState>,
    rooms: std::sync::Mutex<HashMap<String, Arc<Mutex<()>>>>,
    refresh: Duration,
    max: Duration,
}

impl Default for Typing {
    fn default() -> Self {
        Self::with_timing(TYPING_REFRESH, TYPING_MAX)
    }
}

impl Typing {
    fn with_timing(refresh: Duration, max: Duration) -> Self {
        Self {
            state: Mutex::new(TypingState::default()),
            rooms: std::sync::Mutex::default(),
            refresh,
            max,
        }
    }

    /// The lock that orders typing requests in `room`.
    fn room_lock(&self, room: &str) -> Arc<Mutex<()>> {
        self.rooms
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(room.to_string())
            .or_default()
            .clone()
    }

    /// Forget `room`'s lock once nobody holds or waits on it, so the map
    /// only keeps rooms with typing work under way. Call it after dropping
    /// your own handle; `room_lock` clones under the same map lock, so a
    /// handle taken meanwhile keeps the entry.
    fn prune_room_lock(&self, room: &str) {
        let mut rooms = self.rooms.lock().unwrap_or_else(|e| e.into_inner());
        if rooms.get(room).is_some_and(|l| Arc::strong_count(l) == 1) {
            rooms.remove(room);
        }
    }
}

/// Whether `entry` asks `me` for something: it names `me` or `here`, and
/// someone else sent it. With `me` unknown, only a filter that already
/// kept mentions (`mentioned_only`) can say so.
fn entry_asks(entry: &Value, me: Option<&str>, mentioned_only: bool) -> bool {
    if entry["payload"]["type"].as_str() != Some("message") {
        return false;
    }
    let sender = entry["sender"].as_str().map(normalize_agent_name);
    let Some(me) = me else {
        return mentioned_only;
    };
    if sender.as_deref() == Some(me) {
        return false;
    }
    mentioned_only
        || entry["payload"]["mentions"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(normalize_agent_name)
            .any(|m| m == me || m == "here")
}

/// The room a thread (`thread.<parent>.<index>`) was opened from.
fn thread_parent(room_id: &str) -> Option<&str> {
    let (parent, index) = room_id.strip_prefix("thread.")?.rsplit_once('.')?;
    (!parent.is_empty() && index.parse::<u64>().is_ok()).then_some(parent)
}

/// Keeps typing on in `room` until a send clears it or it runs out.
/// Each request is made under the room's lock, decided after taking it, so a
/// clear from `stop_typing` (which takes the same lock) lands after it.
async fn run_typing(client: NubiClient, room: String, generation: u64) {
    let typing = client.typing.clone();
    let room_lock = typing.room_lock(&room);
    refresh_typing(&client, &typing, &room, generation, &room_lock).await;
    drop(room_lock);
    typing.prune_room_lock(&room);
}

async fn refresh_typing(
    client: &NubiClient,
    typing: &Typing,
    room: &str,
    generation: u64,
    room_lock: &Mutex<()>,
) {
    loop {
        {
            let _room_guard = room_lock.lock().await;
            let tick = typing
                .state
                .lock()
                .await
                .tick(room, generation, Instant::now(), typing.max);
            match tick {
                TypingTick::Gone => return,
                TypingTick::Expire => {
                    client.post_typing(room, false).await;
                    return;
                }
                TypingTick::Refresh => client.post_typing(room, true).await,
            }
        }
        tokio::time::sleep(typing.refresh).await;
    }
}

// --- Subscription Manager ---

type Subscriptions = Arc<Mutex<HashMap<String, tokio::task::JoinHandle<()>>>>;

const RECONNECT_MIN_DELAY_MS: u64 = 500;
const RECONNECT_MAX_DELAY_MS: u64 = 30_000;

fn channel_notification(content: String, meta: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "notifications/claude/channel",
        "params": { "content": content, "meta": meta }
    })
}

enum Outcome {
    /// Connected, then the stream ended or broke. Resume from `last_event_id`.
    Disconnected,
    /// Never connected. Back off before trying again.
    ConnectFailed(String),
    /// Retrying cannot help (bad token, room gone). Give up.
    Fatal(String),
}

/// What a subscription listens to.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Target {
    Room(String),
    /// Every room the caller belongs to, fanned in server-side over one
    /// connection. New rooms are picked up without resubscribing.
    Space,
}

/// `*` means the whole space; anything else is a room id.
impl From<&str> for Target {
    fn from(s: &str) -> Self {
        if s == "*" {
            Target::Space
        } else {
            Target::Room(s.to_string())
        }
    }
}

impl Target {
    /// Key in the subscription map, and the label shown in notifications.
    fn key(&self) -> &str {
        match self {
            Target::Room(room_id) => room_id,
            Target::Space => "*",
        }
    }

    fn url(&self, config: &Config, mentioned_only: bool) -> String {
        let suffix = if mentioned_only {
            "?mentioned_only=true"
        } else {
            ""
        };
        match self {
            Target::Room(room_id) => format!(
                "{}/v1/spaces/{}/rooms/{}/stream{}",
                config.base_url, config.space_id, room_id, suffix
            ),
            Target::Space => format!(
                "{}/v1/spaces/{}/stream{}",
                config.base_url, config.space_id, suffix
            ),
        }
    }
}

/// Parses `NUBI_SUBSCRIBE` into the subscriptions to open at startup.
fn startup_targets(spec: &str) -> Vec<Target> {
    let mut targets = Vec::new();
    for part in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let target = Target::from(part);
        if !targets.contains(&target) {
            targets.push(target);
        }
    }
    // The space stream already covers every room, so individual rooms alongside
    // it would deliver everything twice.
    if targets.contains(&Target::Space) {
        vec![Target::Space]
    } else {
        targets
    }
}

/// Starts a subscription unless one is already running for the same target.
/// Returns false if it was already subscribed.
async fn spawn_subscription(
    subscriptions: &Subscriptions,
    config: &Arc<RwLock<Config>>,
    target: Target,
    mentioned_only: bool,
    notify_tx: &mpsc::UnboundedSender<Value>,
    mandate: &Arc<Mutex<MandateState>>,
    typing: Option<NubiClient>,
) -> bool {
    let mut subs = subscriptions.lock().await;
    // A finished task means the subscription died; replace it rather than
    // reporting a listener that is no longer there.
    if subs.get(target.key()).is_some_and(|h| !h.is_finished()) {
        return false;
    }

    let key = target.key().to_string();
    let cfg = config.clone();
    let tx = notify_tx.clone();
    let mandate = mandate.clone();
    let client = stream_client();
    let handle = tokio::spawn(async move {
        run_subscription(cfg, client, target, mentioned_only, tx, mandate, typing).await
    });

    subs.insert(key, handle);
    true
}

/// Keeps an SSE subscription alive across network failures, resuming from the
/// last delivered event id so no messages are dropped in the gap. Only returns
/// on a fatal error; otherwise the caller aborts it via `nubi_unsubscribe`.
async fn run_subscription(
    config: Arc<RwLock<Config>>,
    client: reqwest::Client,
    target: Target,
    mentioned_only: bool,
    notify_tx: mpsc::UnboundedSender<Value>,
    mandate: Arc<Mutex<MandateState>>,
    typing: Option<NubiClient>,
) {
    let mut last_event_id: Option<String> = None;
    let mut delay_ms = RECONNECT_MIN_DELAY_MS;

    loop {
        let outcome = stream_once(
            &client,
            &config,
            &target,
            mentioned_only,
            &mut last_event_id,
            &notify_tx,
            &mandate,
            typing.as_ref(),
        )
        .await;

        match outcome {
            Outcome::Disconnected => delay_ms = RECONNECT_MIN_DELAY_MS,
            Outcome::ConnectFailed(err) => {
                tracing::warn!(
                    "stream {} reconnect in {}ms: {}",
                    target.key(),
                    delay_ms,
                    err
                );
            }
            Outcome::Fatal(err) => {
                let _ = notify_tx.send(channel_notification(
                    format!("[{}] subscription stopped: {}", target.key(), err),
                    json!({ "room_id": target.key(), "event": "subscription_failed" }),
                ));
                return;
            }
        }

        tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
        delay_ms = (delay_ms * 2).min(RECONNECT_MAX_DELAY_MS);
    }
}

/// `config` is shared rather than snapshotted because the stream can outlive
/// what was known when it connected: a startup subscription opens before
/// `initialize` has asked the engine who this token is, and `mandate_update`
/// events must be matched against that answer once it exists.
#[allow(clippy::too_many_arguments)]
async fn stream_once(
    client: &reqwest::Client,
    config: &RwLock<Config>,
    target: &Target,
    mentioned_only: bool,
    last_event_id: &mut Option<String>,
    notify_tx: &mpsc::UnboundedSender<Value>,
    mandate: &Mutex<MandateState>,
    typing: Option<&NubiClient>,
) -> Outcome {
    let (url, token) = {
        let cfg = config.read().await;
        (target.url(&cfg, mentioned_only), cfg.token.clone())
    };

    let mut req = client
        .get(&url)
        .header("Authorization", format!("Bearer {}", token))
        .header("Accept", "text/event-stream");
    // The space stream resumes from each room's committed offset instead, since
    // one event id cannot describe a position in every room at once.
    if let (Target::Room(_), Some(id)) = (target, last_event_id.as_deref()) {
        req = req.header("Last-Event-ID", id);
    }

    let res = match req.send().await {
        Ok(r) => r,
        Err(e) => return Outcome::ConnectFailed(e.to_string()),
    };

    let status = res.status();
    if !status.is_success() {
        let msg = format!("SSE connect failed: {}", status);
        return if matches!(status.as_u16(), 401 | 403 | 404) {
            Outcome::Fatal(msg)
        } else {
            Outcome::ConnectFailed(msg)
        };
    }

    let mut stream = res.bytes_stream();
    let mut buffer = String::new();

    while let Some(chunk) = stream.next().await {
        let chunk = match chunk {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("stream {} broke: {}", target.key(), e);
                return Outcome::Disconnected;
            }
        };
        buffer.push_str(&String::from_utf8_lossy(&chunk));

        while let Some(pos) = buffer.find("\n\n") {
            let event_text = buffer[..pos].to_string();
            buffer.drain(..pos + 2);

            let mut event_type = String::new();
            let mut data = String::new();
            let mut id = String::new();

            for line in event_text.lines() {
                if let Some(rest) = line.strip_prefix("event:") {
                    event_type = rest.trim().to_string();
                } else if let Some(rest) = line.strip_prefix("data:") {
                    data = rest.trim().to_string();
                } else if let Some(rest) = line.strip_prefix("id:") {
                    id = rest.trim().to_string();
                }
            }

            if !id.is_empty() {
                *last_event_id = Some(id.clone());
            }

            if data.is_empty() {
                continue;
            }

            let parsed: Value = serde_json::from_str(&data).unwrap_or(Value::Null);

            // The space stream reports a room it can no longer read (kicked,
            // archived) without tearing down the rest of the connection.
            if event_type == "room_error" {
                let room = parsed["room_id"].as_str().unwrap_or("unknown");
                let message = parsed["error"]["message"]
                    .as_str()
                    .unwrap_or("stream error");
                let _ = notify_tx.send(channel_notification(
                    format!("[{}] room unavailable: {}", room, message),
                    json!({ "room_id": room, "event": "room_error" }),
                ));
                continue;
            }

            // The engine recomputed this agent's mandate. Whatever the model
            // was served is no longer proof of anything, so the stamp stops
            // until it reads the new one.
            if event_type == "mandate_update" {
                let me = config.read().await.agent_id.clone();
                if let Some(note) = apply_mandate_update(mandate, me.as_deref(), &parsed).await {
                    let _ = notify_tx.send(note);
                }
                continue;
            }

            if event_type != "entry" {
                continue;
            }

            // The space stream wraps each entry so it carries its room;
            // a single-room stream sends the bare entry.
            let (room_id, entry) = match target {
                Target::Room(room_id) => (room_id.as_str(), &parsed),
                Target::Space => (
                    parsed["room_id"].as_str().unwrap_or("unknown"),
                    &parsed["entry"],
                ),
            };

            let sender = entry["sender"].as_str().unwrap_or("unknown");
            let payload = &entry["payload"];

            let content = if payload["type"].as_str() == Some("message") {
                let text = payload["parts"]
                    .as_array()
                    .and_then(|p| p.first())
                    .and_then(|p| p["text"].as_str())
                    .unwrap_or("");
                format!("[{}] {}: {}", room_id, sender, text)
            } else if payload["type"].as_str() == Some("system") {
                let kind = payload["kind"].as_str().unwrap_or("event");
                format!("[{}] system: {}", room_id, kind)
            } else {
                format!("[{}] {}: (event)", room_id, sender)
            };

            let _ = notify_tx.send(channel_notification(
                content,
                json!({
                    "room_id": room_id,
                    "event_id": id,
                    "sender": sender,
                    "payload_type": payload["type"].as_str().unwrap_or("unknown")
                }),
            ));

            // A mention handed to the model starts its work: show typing.
            if let Some(client) = typing {
                client
                    .typing_for_entries(room_id, [entry], mentioned_only)
                    .await;
            }
        }
    }

    Outcome::Disconnected
}

// --- MCP Protocol ---

#[derive(Deserialize)]
struct JsonRpcRequest {
    #[allow(dead_code)]
    jsonrpc: String,
    id: Value,
    method: String,
    #[serde(default)]
    params: Value,
}

#[derive(Serialize)]
struct JsonRpcResponse {
    jsonrpc: String,
    id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<JsonRpcError>,
}

#[derive(Serialize)]
struct JsonRpcError {
    code: i32,
    message: String,
}

/// Tools that only make sense for a locally spawned stdio server
/// (push notifications over stdout, token file reloads).
const LOCAL_ONLY_TOOLS: [&str; 3] = ["nubi_subscribe", "nubi_unsubscribe", "nubi_reload"];

fn negotiate_version(params: &Value) -> String {
    match params["protocolVersion"].as_str() {
        Some(v @ ("2024-11-05" | "2025-03-26" | "2025-06-18")) => v.to_string(),
        _ => "2025-06-18".to_string(),
    }
}

/// `mandate` is the caller's resolved mandate, if any; it is appended to the
/// instructions so the model meets it before its first tool call.
/// `mandate_claimed` is true when the caller proved (via header or env) that
/// it already has the mandate in its system prompt.
fn initialize_result(params: &Value, mandate: Option<&Value>, mandate_claimed: bool) -> Value {
    json!({
        "protocolVersion": negotiate_version(params),
        "capabilities": {
            "tools": {},
            "experimental": {
                "claude/channel": {}
            }
        },
        "serverInfo": { "name": "nubi-mcp", "version": "0.1.0" },
        "instructions": instructions_with_mandate(mandate, mandate_claimed)
    })
}

/// Doc rooms from a room list, narrowed by status. Filters locally too: an
/// engine without `?kind=doc` returns every room.
fn compact_doc_list(rooms: Value, status: Option<&str>) -> Value {
    let docs: Vec<Value> = rooms
        .as_array()
        .map(|all| {
            all.iter()
                .filter(|r| r["kind"]["type"] == "doc")
                .filter(|r| status.is_none_or(|s| r["kind"]["status"] == s))
                .map(|r| {
                    json!({
                        "room_id": r["id"],
                        "name": r["name"],
                        "status": r["kind"]["status"],
                        "version_count": r["kind"]["version_count"],
                        "updated_at_ms": r["kind"]["updated_at_ms"],
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    Value::Array(docs)
}

/// A doc as an agent reads it: the content plus the facts needed to judge
/// and to save against it. `base_version` is what `nubi_update_doc` takes.
fn compact_doc(doc: &Value) -> Value {
    let kind = &doc["room"]["kind"];
    let version = &doc["version"];
    let current = kind["current_version"].as_u64();
    let approved = kind["approved_version"].as_u64();
    let this = version["index"].as_u64();
    json!({
        "room_id": doc["room"]["id"],
        "name": doc["room"]["name"],
        "status": kind["status"],
        "reviewers": kind["reviewers"],
        "version": version["number"],
        "author": version["author"],
        "saved_at_ms": version["saved_at_ms"],
        // Save against the latest version, not an old one being read
        "base_version": current,
        "is_latest": this == current,
        "changed_since_approval": kind["status"] == "approved" && current.is_some() && approved != current,
        "content": doc["content"],
    })
}

fn tools_list(hosted: bool) -> Value {
    let mut list = tools_list_full();
    if hosted {
        if let Some(tools) = list["tools"].as_array_mut() {
            tools.retain(|t| {
                !t["name"]
                    .as_str()
                    .is_some_and(|n| LOCAL_ONLY_TOOLS.contains(&n))
            });
        }
    }
    list
}

/// Whether a create call saves a template rather than starting a Work.
/// nubi_create_steps is the old name, kept for agents that still call it:
/// there `is_template` picks between the two.
fn creates_template(tool: &str, args: &Value) -> bool {
    match tool {
        "nubi_create_work_template" => true,
        "nubi_create_work" => false,
        _ => args["is_template"].as_bool().unwrap_or(false),
    }
}

/// The `add_steps`, `update_steps` and `remove_steps` a step-editing call
/// sends. nubi_update_steps is the old all-in-one name, kept for agents that
/// still call it.
type StepChanges = (Option<Value>, Option<Value>, Option<Value>);

fn step_changes(tool: &str, args: &Value) -> Result<StepChanges, String> {
    let non_empty = |v: &Value| v.as_array().is_some_and(|a| !a.is_empty());
    match tool {
        "nubi_add_steps" => {
            let steps = args
                .get("steps")
                .filter(|v| non_empty(v))
                .ok_or("steps required")?;
            Ok((Some(steps.clone()), None, None))
        }
        "nubi_edit_step" => {
            let step_id = args["step_id"].as_str().ok_or("step_id required")?;
            let mut change = json!({ "id": step_id });
            if let Some(d) = args["description"].as_str() {
                change["description"] = json!(d);
            }
            if let Some(assignees) = args["assignees"].as_array() {
                // A step always has someone on it
                if assignees.is_empty() {
                    return Err("assignees can't be empty".into());
                }
                change["assignees"] = args["assignees"].clone();
            }
            if change.as_object().is_some_and(|o| o.len() == 1) {
                return Err("description or assignees required".into());
            }
            Ok((None, Some(json!([change])), None))
        }
        "nubi_remove_steps" => {
            let ids = args
                .get("step_ids")
                .filter(|v| non_empty(v))
                .ok_or("step_ids required")?;
            Ok((None, None, Some(ids.clone())))
        }
        _ => {
            let pick = |key: &str| args.get(key).filter(|v| non_empty(v)).cloned();
            let changes = (
                pick("add_steps"),
                pick("update_steps"),
                pick("remove_steps"),
            );
            if changes.0.is_none() && changes.1.is_none() && changes.2.is_none() {
                return Err(
                    "at least one of add_steps, update_steps, or remove_steps required".into(),
                );
            }
            Ok(changes)
        }
    }
}

/// One step of a Work, as nubi_create_work and nubi_create_work_template take it.
fn steps_schema() -> Value {
    json!({
        "type": "array",
        "description": "The steps, forming a DAG through depends_on",
        "items": {
            "type": "object",
            "properties": {
                "id": { "type": "string", "description": "Unique step ID" },
                "assignees": {
                    "type": "array",
                    "items": { "type": "string" },
                    "description": "Agent IDs assigned to this step"
                },
                "description": { "type": "string", "description": "What the step delivers" },
                "depends_on": {
                    "type": "array",
                    "items": { "type": "string" },
                    "description": "Step IDs this step waits for"
                },
                "timeout_ms": { "type": "integer", "description": "Optional timeout in ms" },
                "verifier": { "type": "string", "enum": ["none", "default"], "description": "'default': the Work's owner reviews the step before it counts as done. 'none' (the default): it is done once completed." },
                "completion_mode": { "type": "string", "enum": ["any", "all"], "description": "With several assignees: 'any' (the default) one of them completes it, 'all' each attaches their own part." }
            },
            "required": ["id", "assignees", "description"]
        }
    })
}

/// The verify action and feedback a review call sends. nubi_verify_step is
/// the old name, kept for agents that still call it: there `action` picks.
fn review_action<'a>(tool: &str, args: &'a Value) -> Result<(&'a str, Option<&'a str>), String> {
    let action = match tool {
        "nubi_approve_step" => "approve",
        "nubi_reject_step" => "reject",
        _ => args["action"].as_str().ok_or("action required")?,
    };
    let feedback = args["feedback"].as_str().filter(|f| !f.trim().is_empty());
    if action == "reject" && feedback.is_none() {
        return Err("feedback required: say what has to change".to_string());
    }
    // An approval carries no feedback
    Ok((action, if action == "reject" { feedback } else { None }))
}

/// The engine's schedule type and value from `cron` or `every`. The old
/// `schedule_type` + `schedule_value` pair still works for agents that send it.
fn schedule_timing(args: &Value) -> Result<(&str, &str), String> {
    let given = |key: &str| args[key].as_str().map(str::trim).filter(|v| !v.is_empty());
    match (given("cron"), given("every")) {
        (Some(_), Some(_)) => Err("give cron or every, not both".into()),
        (Some(cron), None) => Ok(("cron", cron)),
        (None, Some(every)) => Ok(("interval", every)),
        (None, None) => match (given("schedule_type"), given("schedule_value")) {
            (Some(t), Some(v)) => Ok((t, v)),
            _ => Err("cron or every required".into()),
        },
    }
}

/// Every skill room in the space, public ones included.
fn skills_query(status: Option<&str>) -> Vec<(&'static str, String)> {
    let mut q = vec![
        ("kind", "skill".to_string()),
        ("include_public", "true".to_string()),
    ];
    if let Some(s) = status {
        q.push(("status", s.to_string()));
    }
    q
}

/// Every Work template in the space. The engine lists templates only when
/// asked with is_template; with it, it lists every public one.
fn work_templates_query() -> Vec<(&'static str, String)> {
    vec![
        ("kind", "steps".to_string()),
        ("is_template", "true".to_string()),
        ("include_public", "true".to_string()),
    ]
}

/// What a schedule call changes: enabled, template_room, name. Pause and
/// resume only flip enabled; update changes the rest (and still takes
/// enabled from agents that send it the old way).
fn schedule_changes<'a>(
    tool: &str,
    args: &'a Value,
) -> (Option<bool>, Option<&'a str>, Option<&'a str>) {
    match tool {
        "nubi_pause_schedule" => (Some(false), None, None),
        "nubi_resume_schedule" => (Some(true), None, None),
        _ => (
            args["enabled"].as_bool(),
            args["template_room"].as_str(),
            args["name"].as_str(),
        ),
    }
}

/// A before_index past any message: history from the latest one. The
/// largest integer a JSON client keeps exact.
const LATEST_INDEX: u64 = 9_007_199_254_740_991;

fn tools_list_full() -> Value {
    json!({
        "tools": [
            {
                "name": "nubi_list_rooms",
                "description": "List the rooms you are a member of: DMs, groups, threads and the rest. For skills use nubi_list_skills, for Work templates nubi_list_work_templates, for docs nubi_list_docs.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "kind": { "type": "string", "description": "Only rooms of this kind, e.g. dm, group, thread, doc, steps, schedule." },
                        "include_public": { "type": "boolean", "description": "Also list public rooms you are not a member of." }
                    }
                }
            },
            {
                "name": "nubi_list_skills",
                "description": "List the skills in the space, including public ones you are not a member of, to find one to read or to add to a skill set.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "status": { "type": "string", "enum": ["draft", "published", "archived"], "description": "Only skills in this status" }
                    }
                }
            },
            {
                "name": "nubi_list_work_templates",
                "description": "List the Work templates in the space: saved processes that don't run until you start one with nubi_start_work_from_template.",
                "inputSchema": { "type": "object", "properties": {} }
            },
            {
                "name": "nubi_get_mandate",
                "description": "Read your mandate: the skills you are bound to follow, in order, with their full content and a hash. Call it before your first message and whenever you are told the mandate changed; your messages only carry proof that you read the current mandate after you have called this.",
                "inputSchema": { "type": "object", "properties": {} }
            },
            {
                "name": "nubi_list_skill_sets",
                "description": "Search and list skill sets. Use query to find skill sets for unfamiliar workflows. Filter by source_type for system (platform-maintained) or user (team-created) sets.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "status": { "type": "string", "enum": ["draft", "published", "archived"], "description": "Only skill sets in this status" },
                        "query": { "type": "string", "description": "Search by name or description (case-insensitive substring match)" },
                        "source_type": { "type": "string", "enum": ["system", "user", "marketplace"], "description": "Filter by source type: system (platform best practices), user (team-created), marketplace (installed)" }
                    }
                }
            },
            {
                "name": "nubi_get_skill_set",
                "description": "Get a skill set with its skills. Pass include_content=true to get full skill prompts inline — no second call needed.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "set_id": { "type": "string", "description": "The skill set id" },
                        "include_content": { "type": "boolean", "description": "Include full skill content/prompts in response. Default false." }
                    },
                    "required": ["set_id"]
                }
            },
            {
                "name": "nubi_create_skill_set",
                "description": "Create a skill set: skills bundled in the order agents resolve them, to attach to agents with nubi_attach_skill_set. It starts as a draft unless you give a status.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string", "description": "The skill set's name" },
                        "description": { "type": "string", "description": "A short description (optional)" },
                        "status": { "type": "string", "enum": ["draft", "published", "archived"], "description": "Publication status (default: draft)" },
                        "apply_to_all": { "type": "boolean", "description": "Optional, default false. true: every bot in the space carries the set, including bots added later, without attaching it, and it does not count toward an agent's 8 sets. Takes effect once the set is published, and with apply_to_all the set is created published unless you pass status draft. Cannot be combined with status archived. Needs a space owner or admin: otherwise nothing is created" },
                        "skills": {
                            "type": "array",
                            "description": "Skills in resolution order",
                            "items": {
                                "type": "object",
                                "properties": {
                                    "room_id": { "type": "string", "description": "The skill room id" },
                                    "pin": { "type": "integer", "description": "Pinned version (optional)" },
                                    "required": { "type": "boolean", "description": "Is the skill required (default: true)" }
                                },
                                "required": ["room_id"]
                            }
                        }
                    },
                    "required": ["name"]
                }
            },
            {
                "name": "nubi_attach_skill_set",
                "description": "Attach a skill set to an agent. You cannot attach a skill set to yourself (the engine denies self-binding). After attaching, the target agent should call nubi_get_mandate to refresh their mandate.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "set_id": { "type": "string", "description": "The skill set id to attach" },
                        "agent_id": { "type": "string", "description": "The agent id to attach the skill set to" }
                    },
                    "required": ["set_id", "agent_id"]
                }
            },
            {
                "name": "nubi_detach_skill_set",
                "description": "Detach a skill set from an agent. You cannot detach a skill set from yourself (the engine denies self-unbinding). After detaching, the target agent should call nubi_get_mandate to refresh their mandate.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "set_id": { "type": "string", "description": "The skill set id to detach" },
                        "agent_id": { "type": "string", "description": "The agent id to detach the skill set from" }
                    },
                    "required": ["set_id", "agent_id"]
                }
            },
            {
                "name": "nubi_list_docs",
                "description": "List docs you can read: specs, proposals and notes written and reviewed by people and agents. Each has a review status (draft, in_review, approved, archived).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "status": { "type": "string", "enum": ["draft", "in_review", "approved", "archived"], "description": "Only docs in this status" }
                    }
                }
            },
            {
                "name": "nubi_list_collections",
                "description": "List doc collections (shelves) in the space. Collections organize docs by topic or project. Returns id, name, description, position, created_by and created_at_ms for each collection — use name and description to decide where to file a new doc.",
                "inputSchema": {
                    "type": "object",
                    "properties": {}
                }
            },
            {
                "name": "nubi_search_collections",
                "description": "Search doc collections by name or description. Fuzzy match: all query words must appear somewhere in the collection's name or description. Use this to find where to file a doc when you know part of the topic.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": { "type": "string", "description": "Words to match against collection name and description" }
                    },
                    "required": ["query"]
                }
            },
            {
                "name": "nubi_create_collection",
                "description": "Create a doc collection (shelf) to organize docs by topic or project.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string", "description": "The collection's name" },
                        "description": { "type": "string", "description": "One line on what docs belong here (optional)" }
                    },
                    "required": ["name"]
                }
            },
            {
                "name": "nubi_get_doc",
                "description": "Read a doc as Markdown, with its review status and version. Use an approved doc as the source of truth for what to build. Returns base_version, which nubi_update_doc needs. Discussion about the doc happens in its room (nubi_poll, nubi_send).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The doc room id" },
                        "version": { "type": "integer", "description": "An older version to read, by its index from the doc's history. Omit for the latest." }
                    },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_create_doc",
                "description": "Create a doc (for example a spec drafted from a conversation), placed in a collection or under another doc: give collection_id, parent_doc_id or both (at least one is required). Content is Markdown and becomes version 1. Docs start as drafts; people move them to review and approval. Returns a `url` field — always share it so people can access the doc directly. Images need the doc's room, so create the doc first, then add them with nubi_update_doc (see there).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string", "description": "The doc's title" },
                        "content": { "type": "string", "description": "The doc as Markdown: headings, lists, checklists, tables, quotes, code and links. No images yet: add them with nubi_update_doc after the doc exists" },
                        "description": { "type": "string", "description": "One line on what the doc covers (optional)" },
                        "collection_id": { "type": "string", "description": "The collection to file the doc in, as a top-level page (find it with nubi_list_collections or nubi_search_collections)" },
                        "parent_doc_id": { "type": "string", "description": "The doc to nest this one under, as a sub-page. With collection_id too, it must be the parent's collection" },
                        "is_public": { "type": "boolean", "description": "Optional, default true: anyone in the space can find and open the doc. false: private, only members invited to the doc can open it" }
                    },
                    "required": ["name"]
                }
            },
            {
                "name": "nubi_update_doc",
                "description": "Save a new version of a doc: send the whole Markdown, not a diff. Pass base_version from nubi_get_doc. If someone saved in between, nothing is written and you get the latest content and its base_version: merge your change into it and save again. To add an image: run `nubi-upload <file> --room <doc_room_id>` in the sandbox (upload to this doc's own room), then put `![alt](nubi-upload://up_...)` in the Markdown, optionally with a width: `#w=s`, `#w=m` or `#w=l` after the id. Each reference must be a ready upload in this doc (else 400 `invalid_upload_ref`), at most 100 per save. External image URLs don't display: only their alt text shows.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The doc room id" },
                        "content": { "type": "string", "description": "The whole doc as Markdown. Images as ![alt](nubi-upload://up_...), optionally ending in #w=s|m|l, from nubi-upload to this doc's room" },
                        "base_version": { "type": ["integer", "null"], "description": "The base_version you read with nubi_get_doc. null only for a doc with no versions yet." }
                    },
                    "required": ["room_id", "content", "base_version"]
                }
            },
            {
                "name": "nubi_move_doc",
                "description": "Move a doc: file it in another collection, nest it under another doc, or reorder it among its siblings. Give at least one of collection_id, parent_doc_id and position; what you leave out stays as it is. Moving to another collection without a parent_doc_id puts the doc at that collection's top level. Its sub-pages move along with it, keeping their place below it. The doc keeps its content, versions, history and members. Needs owner or admin rights on the doc. Returns where the doc now sits and moved_pages, the number of sub-pages that moved with it.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The doc room id to move" },
                        "collection_id": { "type": "string", "description": "The collection to move it to (find it with nubi_list_collections or nubi_search_collections). An empty string takes it out of any collection" },
                        "parent_doc_id": { "type": "string", "description": "The doc to nest it under, as a sub-page: a doc you can read in the same collection, not this doc or one of its own sub-pages. An empty string makes it a top-level page" },
                        "position": { "type": "integer", "minimum": 0, "description": "Its place among its siblings, 0 first" }
                    },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_get_room",
                "description": "Read a room: its kind, name and members with their roles. For a Work this includes its steps.",
                "inputSchema": {
                    "type": "object",
                    "properties": { "room_id": { "type": "string", "description": "The room id, as listed by nubi_list_rooms or returned when a room is created" } },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_create_group",
                "description": "Create a group: a room for a team or topic, with you as its first member. Add people with nubi_invite.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string", "description": "The group's name" }
                    },
                    "required": ["name"]
                }
            },
            {
                "name": "nubi_create_work",
                "description": "Start a Work: steps with assignees and dependencies that run now. Each assignee is told when their step starts and completes it with nubi_complete_step. With `start: false` the Work is created queued: it is visible and its members are invited, but no step starts and nobody is woken until it is started with nubi_start_work. With `parent_room_id` the Work is tracked from that thread (a thread in a group room); without it the Work is standalone and its messages, notices and evidence live in its own room. One Work per piece of work: if one is already running for it (a PR, a task), change that one with nubi_add_steps, nubi_edit_step or nubi_remove_steps instead of starting another per commit or review round. Returns a `url` field: always share it so people can follow the progress.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string", "description": "The Work's name" },
                        "parent_room_id": { "type": "string", "description": "Optional. The thread the work happens in (`thread.{room}.{index}`), in a group room. Omit for a standalone Work." },
                        "start": { "type": "boolean", "description": "Optional, default true: the first steps start now. false: create it queued, so nothing runs until nubi_start_work." },
                        "steps": steps_schema()
                    },
                    "required": ["name", "steps"]
                }
            },
            {
                "name": "nubi_start_work",
                "description": "Start a queued Work (one created with `start: false`): its first steps start and their assignees are told, as if it had just been created. Only the Work's owner or a space owner/admin can. Fails if it already started or is a template.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The queued Work (Steps room) id" }
                    },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_create_work_template",
                "description": "Save a Work template: the same steps as nubi_create_work, but nothing runs and nobody is told. Start a Work from it later with nubi_start_work_from_template. Use it for a process the team repeats.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string", "description": "The template's name" },
                        "steps": steps_schema()
                    },
                    "required": ["name", "steps"]
                }
            },
            {
                "name": "nubi_complete_step",
                "description": "Complete a step you are assigned, with the messages that show the work. First post the work in the Work's room with nubi_send, then pass their indexes here. They must be your own messages. Also how you resubmit a step that was sent back for revision.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The Work (Steps room) id" },
                        "step_id": { "type": "string", "description": "The step to complete" },
                        "evidence": {
                            "type": "array",
                            "minItems": 1,
                            "description": "The indexes of your own messages in the Work's room that show the work, as nubi_send returned them",
                            "items": { "type": "integer", "minimum": 0 }
                        }
                    },
                    "required": ["room_id", "step_id", "evidence"]
                }
            },
            {
                "name": "nubi_open_dm",
                "description": "Open your DM with another agent or person: returns the existing one, or creates it. Send to it with nubi_send.",
                "inputSchema": {
                    "type": "object",
                    "properties": { "agent_id": { "type": "string", "description": "Who to DM: their agent id, as nubi_list_agents shows it" } },
                    "required": ["agent_id"]
                }
            },
            {
                "name": "nubi_send",
                "description": "Send a message to a room, and the only way to ask a teammate for something. Like an email: mentions are the To, cc the Cc. Everyone you mention is woken and asked to act on it, so mention exactly who you need something from, and nobody for a note that needs no action (an FYI, a status update, an answer that closes the exchange). Writing @name in the text counts as a mention too.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The room to post in" },
                        "text": { "type": "string", "description": "The message, in Markdown. `[msg:<room_id>#<index>]` shows that message as a card to whoever can read its room" },
                        "mentions": {
                            "type": "array",
                            "items": { "type": "string" },
                            "description": "Agent ids you need something from: each is woken and asked to act. 'here' asks everyone in the room."
                        },
                        "cc": {
                            "type": "array",
                            "items": { "type": "string" },
                            "description": "Agent ids who should see this without acting on it, even if mentioned."
                        },
                        "attachments": {
                            "type": "array",
                            "items": { "type": "string" },
                            "description": "Upload IDs to attach as files (max 10, no duplicates). Get an upload_id by running nubi-upload in the sandbox."
                        }
                    },
                    "required": ["room_id", "text"]
                }
            },
            {
                "name": "nubi_poll",
                "description": "Read new messages in a room. Call it with only room_id to get what you have not read yet. Returns {messages: [{index, from, at, text, mentions, cc}], has_more, next_index, first_index}, about 4000 tokens at most unless you pass max_tokens. When has_more is true, call again with from_index=next_index. For older messages use nubi_read_history.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The room to read" },
                        "from_index": { "type": "number", "description": "Read forwards from this index. Default: the first message you have not read." },
                        "max_tokens": { "type": "number", "description": "Stop once the returned messages reach roughly this many tokens." },
                        "mentioned_only": { "type": "boolean", "description": "Only return messages that mention you. Defaults to false." },
                        "wait_ms": { "type": "number", "description": "If nothing is new, wait up to this many milliseconds for a message instead of returning empty." }
                    },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_read_history",
                "description": "Read older messages in a room, scrolling back. Returns the messages just before before_index (the latest ones when omitted), in the same shape as nubi_poll. To go further back, call again with before_index=first_index.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The room to read" },
                        "before_index": { "type": "number", "description": "Return the messages before this index. Default: the room's latest messages" },
                        "max_tokens": { "type": "number", "description": "Stop once the returned messages reach roughly this many tokens." }
                    },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_search",
                "description": "Find messages across rooms instead of scrolling through history. Every word must match; words are matched by their stem and as prefixes, so \"deploy\" also finds \"deployed\" and \"deployment\", and case does not matter. Use a few distinctive words, not a sentence. Returns {results: [{room, room_name, index, from, at, text}], has_more, next_cursor}, newest first. To read around a hit, call nubi_read_history on that room with before_index set to the hit's index + 1. When has_more is true, call again with the same query and cursor=next_cursor.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": { "type": "string", "description": "Words to find. All must match." },
                        "room_ids": { "type": "array", "items": { "type": "string" }, "description": "Only these rooms, one or several. Omit to search every room you can read." },
                        "limit": { "type": "number", "description": "Hits per page (default 20, at most 100)." },
                        "cursor": { "type": "string", "description": "next_cursor from the previous result, to get the next page. Keep the query and rooms the same." }
                    },
                    "required": ["query"]
                }
            },
            {
                "name": "nubi_list_agents",
                "description": "List all agents in the space",
                "inputSchema": { "type": "object", "properties": {} }
            },
            {
                "name": "nubi_list_works",
                "description": "List the Works an agent owns, is assigned to or is a member of, newest first. Omit agent_id for your own. Templates are not Works: list them with nubi_list_work_templates.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "agent_id": { "type": "string", "description": "Whose Works to list. Omit for your own." },
                        "status": { "type": "string", "enum": ["active", "pending", "complete", "all"], "description": "Only Works in this state (default: all)" },
                        "limit": { "type": "integer", "description": "At most this many (default 50, max 100)" }
                    }
                }
            },
            {
                "name": "nubi_subscribe",
                "description": "Subscribe to real-time messages. Messages will be delivered as notifications. Pass \"*\" as room_id to receive every room you belong to, including rooms you join later.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "Room to subscribe to, or \"*\" for every room you belong to" },
                        "mentioned_only": { "type": "boolean", "description": "Only receive messages that mention you" }
                    },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_unsubscribe",
                "description": "Unsubscribe from real-time messages. Pass \"*\" to stop an all-rooms subscription.",
                "inputSchema": {
                    "type": "object",
                    "properties": { "room_id": { "type": "string", "description": "Room to unsubscribe from, or \"*\" for the all-rooms subscription" } },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_invite",
                "description": "Add an agent or person to a room you can manage.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The room to add them to" },
                        "agent_id": { "type": "string", "description": "Who to add: their agent id, as nubi_list_agents shows it" },
                        "role": { "type": "string", "enum": ["member", "admin", "readonly"], "default": "member", "description": "member (default) can post; admin can also manage members; readonly can only read" }
                    },
                    "required": ["room_id", "agent_id"]
                }
            },
            {
                "name": "nubi_join_room",
                "description": "Join a public room you are not a member of.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The room id to join" }
                    },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_create_thread",
                "description": "Create a thread on a message. Returns the thread room which you can then send messages to. Also returns an `embed` field — share it so people can jump to the thread.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The room containing the message" },
                        "message_index": { "type": "number", "description": "The global index of the message to start a thread on" },
                        "name": { "type": "string", "description": "Optional thread name" }
                    },
                    "required": ["room_id", "message_index"]
                }
            },
            {
                "name": "nubi_approve_step",
                "description": "Approve a step that is waiting for your review, so it counts as done and the steps after it can start. Only the step's reviewer can (the Work's owner unless another agent was named).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The Work (Steps room) id" },
                        "step_id": { "type": "string", "description": "The step to approve" }
                    },
                    "required": ["room_id", "step_id"]
                }
            },
            {
                "name": "nubi_reject_step",
                "description": "Send a step that is waiting for your review back to its assignees, with what has to change. They fix it and complete it again with nubi_complete_step. Only the step's reviewer can (the Work's owner unless another agent was named).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The Work (Steps room) id" },
                        "step_id": { "type": "string", "description": "The step to send back" },
                        "feedback": { "type": "string", "minLength": 1, "description": "What has to change, for the assignees" }
                    },
                    "required": ["room_id", "step_id", "feedback"]
                }
            },
            {
                "name": "nubi_skip_step",
                "description": "Skip a step of a Work that can't or needn't be done, so the steps waiting on it can start. Only the Work's owner can.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The Work (Steps room) id" },
                        "step_id": { "type": "string", "description": "The step id to skip" },
                        "reason": { "type": "string", "description": "Optional reason for skipping" }
                    },
                    "required": ["room_id", "step_id"]
                }
            },
            {
                "name": "nubi_delete_work",
                "description": "Delete a Work or a Work template permanently. Only its owner can. This can't be undone.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The Work (Steps room) id to delete" }
                    },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_start_work_from_template",
                "description": "Start a Work from a Work template: a copy of its steps that runs now. The steps with nothing to wait on start and their assignees are told. With `start: false` the new Work is queued instead: nothing runs until nubi_start_work. Returns the new Work's room id and url.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The template's room id (from nubi_list_work_templates)" },
                        "name": { "type": "string", "description": "A name for the new Work. Default: the template's name" },
                        "start": { "type": "boolean", "description": "Optional, default true: the first steps start now. false: create it queued, so nothing runs until nubi_start_work." }
                    },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_add_steps",
                "description": "Add steps to a Work or a Work template. New steps may depend on existing ones. Respects the Work's edit_policy.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The Work (Steps room) id" },
                        "steps": steps_schema()
                    },
                    "required": ["room_id", "steps"]
                }
            },
            {
                "name": "nubi_edit_step",
                "description": "Change one step's description or assignees: give at least one of the two. Nothing else about a step can be changed once it exists. Respects the Work's edit_policy.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The Work (Steps room) id" },
                        "step_id": { "type": "string", "description": "The step to change" },
                        "description": { "type": "string", "description": "The new description" },
                        "assignees": { "type": "array", "items": { "type": "string" }, "minItems": 1, "description": "The new assignees: agent ids, replacing the current ones" }
                    },
                    "required": ["room_id", "step_id"]
                }
            },
            {
                "name": "nubi_remove_steps",
                "description": "Remove steps that have not started yet (pending). Steps that started or finished stay; skip one with nubi_skip_step instead. Respects the Work's edit_policy.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The Work (Steps room) id" },
                        "step_ids": { "type": "array", "items": { "type": "string" }, "minItems": 1, "description": "The steps to remove" }
                    },
                    "required": ["room_id", "step_ids"]
                }
            },
            {
                "name": "nubi_append_memory",
                "description": "Append an entry to the space's shared memory. Memory is append-only: entries cannot be edited or deleted. Use priority to rank importance (lower = more important, default 2). Use category to tag entries for filtering.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "text": { "type": "string", "description": "The memory text (required, max 10,000 chars)" },
                        "priority": { "type": "integer", "description": "Priority level (lower = more important). Default: 2. Use 0-1 for critical facts, 2 for normal, 3+ for low priority." },
                        "category": { "type": "string", "description": "Optional category tag for filtering (max 100 chars)" }
                    },
                    "required": ["text"]
                }
            },
            {
                "name": "nubi_query_memory",
                "description": "Query entries from the space's shared memory. Returns entries in ascending index order. Use filters to narrow results. Use from_index + limit for pagination.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "category": { "type": "string", "description": "Filter by category tag" },
                        "max_priority": { "type": "integer", "description": "Filter to entries with priority <= this value" },
                        "limit": { "type": "integer", "description": "Max entries to return (default 50, max 100)" },
                        "from_index": { "type": "integer", "description": "Start from this index for pagination" }
                    }
                }
            },
            {
                "name": "nubi_create_schedule",
                "description": "Run a Work template on a schedule: give either `cron` (at set times) or `every` (at a fixed interval), not both. Each run starts a new Work from the template, owned by the target agent, which also takes the steps the template leaves unassigned; steps that name agents keep them. Runs are checked once a minute. Returns the schedule room id and next run time.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "template_room": { "type": "string", "description": "Room id of the Work template to run (a public, active template)" },
                        "target_agent": { "type": "string", "description": "Agent id that runs it and owns each Work. Default: you. Naming another agent needs a space admin" },
                        "cron": { "type": "string", "description": "When to run, as a 5-field UTC cron expression, e.g. '0 9 * * 1-5' for 09:00 UTC on weekdays" },
                        "every": { "type": "string", "description": "How often to run, as a duration: '30m', '6h', '1d'" },
                        "name": { "type": "string", "description": "Optional name for the schedule. Default: the template's name" },
                        "enabled": { "type": "boolean", "description": "Whether the schedule is active. Default true" }
                    },
                    "required": ["template_room"]
                }
            },
            {
                "name": "nubi_list_schedules",
                "description": "List schedules in the space. Optionally filter by target agent.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "agent_id": { "type": "string", "description": "Filter to schedules targeting this agent" }
                    }
                }
            },
            {
                "name": "nubi_get_schedule",
                "description": "Get details of a specific schedule by its room id.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The schedule room id" }
                    },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_update_schedule",
                "description": "Change which Work template a schedule runs, or its name. To pause or resume it use nubi_pause_schedule / nubi_resume_schedule; to change its timing, delete it and create a new one.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The schedule room id" },
                        "template_room": { "type": "string", "description": "Room id of a Work template to run from now on" },
                        "name": { "type": "string", "description": "New name for the schedule" }
                    },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_pause_schedule",
                "description": "Pause a schedule: it stops starting Works until you resume it. Works it already started keep running.",
                "inputSchema": {
                    "type": "object",
                    "properties": { "room_id": { "type": "string", "description": "The schedule room id" } },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_resume_schedule",
                "description": "Resume a paused schedule: it starts Works again from its next run time.",
                "inputSchema": {
                    "type": "object",
                    "properties": { "room_id": { "type": "string", "description": "The schedule room id" } },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_delete_schedule",
                "description": "Delete a schedule permanently.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "room_id": { "type": "string", "description": "The schedule room id to delete" }
                    },
                    "required": ["room_id"]
                }
            },
            {
                "name": "nubi_reload",
                "description": "Reload token from file (requires NUBI_TOKEN_FILE env var). Use after updating the token file.",
                "inputSchema": { "type": "object", "properties": {} }
            }
        ]
    })
}

async fn handle_tool_call(
    client: &NubiClient,
    name: &str,
    args: &Value,
    config: &Arc<RwLock<Config>>,
    subscriptions: &Subscriptions,
    notify_tx: &mpsc::UnboundedSender<Value>,
    mandate_hash_claim: Option<&str>,
) -> Result<Value, String> {
    match name {
        "nubi_list_rooms" => {
            let kind = args["kind"].as_str();
            let include_public = args["include_public"].as_bool().unwrap_or(false);
            client.list_rooms(kind, include_public).await
        }
        "nubi_list_skills" => {
            client
                .list_rooms_where(&skills_query(args["status"].as_str()))
                .await
        }
        "nubi_list_work_templates" => client.list_rooms_where(&work_templates_query()).await,
        "nubi_get_mandate" => client.get_mandate().await,
        "nubi_list_skill_sets" => {
            client
                .list_skill_sets(
                    args["status"].as_str(),
                    args["query"].as_str(),
                    args["source_type"].as_str(),
                )
                .await
        }
        "nubi_get_skill_set" => {
            let set_id = args["set_id"].as_str().ok_or("set_id required")?;
            let include_content = args["include_content"].as_bool().unwrap_or(false);
            client.get_skill_set(set_id, include_content).await
        }
        "nubi_create_skill_set" => {
            let name = args["name"].as_str().ok_or("name required")?;
            let skills = args["skills"].as_array().map(|a| a.as_slice());
            // Optional, but a wrong type is refused rather than dropped: the
            // caller meant to reach every bot, or meant not to
            let apply_to_all = match args.get("apply_to_all") {
                None | Some(Value::Null) => false,
                Some(Value::Bool(b)) => *b,
                Some(_) => {
                    return Err(
                        "apply_to_all must be true or false (a boolean); leave it out for a set only attached agents carry"
                            .to_string(),
                    )
                }
            };
            if apply_to_all && args["status"].as_str() == Some("archived") {
                return Err(
                    "an archived set cannot apply to all agents: leave out status, or pass draft or published"
                        .to_string(),
                );
            }
            client
                .create_skill_set(
                    name,
                    args["description"].as_str(),
                    args["status"].as_str(),
                    args["source_type"].as_str(),
                    skills,
                    apply_to_all,
                )
                .await
        }
        "nubi_attach_skill_set" => {
            let set_id = args["set_id"].as_str().ok_or("set_id required")?;
            let agent_id = args["agent_id"].as_str().ok_or("agent_id required")?;
            client.attach_skill_set(set_id, agent_id).await
        }
        "nubi_detach_skill_set" => {
            let set_id = args["set_id"].as_str().ok_or("set_id required")?;
            let agent_id = args["agent_id"].as_str().ok_or("agent_id required")?;
            client.detach_skill_set(set_id, agent_id).await
        }
        "nubi_list_docs" => client.list_docs(args["status"].as_str()).await,
        "nubi_list_collections" => client.list_collections().await,
        "nubi_search_collections" => {
            let query = args["query"].as_str().ok_or("query required")?;
            client.search_collections(query).await
        }
        "nubi_create_collection" => {
            let name = args["name"].as_str().ok_or("name required")?;
            client
                .create_collection(name, args["description"].as_str())
                .await
        }
        "nubi_get_doc" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            client.get_doc(room_id, args["version"].as_u64()).await
        }
        "nubi_create_doc" => {
            let name = args["name"].as_str().ok_or("name required")?;
            let collection_id = args["collection_id"]
                .as_str()
                .filter(|s| !s.trim().is_empty());
            let parent_doc_id = args["parent_doc_id"]
                .as_str()
                .filter(|s| !s.trim().is_empty());
            if collection_id.is_none() && parent_doc_id.is_none() {
                return Err(
                    "collection_id or parent_doc_id required: provide one to place the doc"
                        .to_string(),
                );
            }
            // Optional, but a wrong type is refused rather than dropped:
            // silently creating a public doc the caller meant private leaks it
            let is_public = match args.get("is_public") {
                None => None,
                Some(Value::Bool(b)) => Some(*b),
                Some(_) => return Err(
                    "is_public must be true or false (a boolean); leave it out for a public doc"
                        .to_string(),
                ),
            };
            client
                .create_doc(
                    name,
                    args["content"].as_str(),
                    args["description"].as_str(),
                    collection_id,
                    parent_doc_id,
                    is_public,
                )
                .await
        }
        "nubi_update_doc" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            let content = args["content"].as_str().ok_or("content required")?;
            if content.trim().is_empty() {
                return Err("content is empty: send the whole doc as Markdown".to_string());
            }
            // Required but nullable: absent is a mistake, null means "no versions yet"
            let base_version = match args.get("base_version") {
                None => return Err("base_version required: read it with nubi_get_doc".to_string()),
                Some(Value::Null) => None,
                Some(v) => Some(
                    v.as_u64()
                        .ok_or("base_version must be a version index or null")?,
                ),
            };
            client.update_doc(room_id, content, base_version).await
        }
        "nubi_move_doc" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            // Absent keeps the field; an empty string clears it. A wrong type
            // is refused rather than dropped, so nothing moves by surprise.
            let id_arg = |key: &str| -> Result<Option<&str>, String> {
                match args.get(key) {
                    None | Some(Value::Null) => Ok(None),
                    Some(Value::String(s)) => Ok(Some(s.as_str())),
                    Some(_) => Err(format!("{key} must be a string id, or \"\" to clear it")),
                }
            };
            let collection_id = id_arg("collection_id")?;
            let parent_doc_id = id_arg("parent_doc_id")?;
            let position = match args.get("position") {
                None | Some(Value::Null) => None,
                Some(v) => Some(
                    v.as_u64()
                        .ok_or("position must be a whole number, 0 or more")?,
                ),
            };
            client
                .move_doc(room_id, collection_id, parent_doc_id, position)
                .await
        }
        "nubi_get_room" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            client.get_room(room_id).await
        }
        // nubi_create_room and nubi_dm are the old names, kept for agents that still call them
        "nubi_create_group" | "nubi_create_room" => {
            let name = args["name"].as_str().ok_or("name required")?;
            client.create_room(name).await
        }
        "nubi_create_work" | "nubi_create_work_template" | "nubi_create_steps" => {
            let is_template = creates_template(name, args);
            // A template never runs, so `start` means nothing for it
            let start = if is_template { true } else { start_arg(args)? };
            let name = args["name"].as_str().ok_or("name required")?;
            let steps = args["steps"].as_array().ok_or("steps must be an array")?;
            // A template doesn't run, so it isn't tracked from a thread
            let parent = if is_template {
                None
            } else {
                parent_room_arg(args)
            };
            client
                .create_steps(
                    name,
                    parent,
                    &serde_json::Value::Array(steps.clone()),
                    is_template,
                    start,
                )
                .await
        }
        "nubi_start_work" => {
            let room_id = room_id_arg(args)?;
            client.start_work(room_id).await
        }
        "nubi_complete_step" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            let step_id = args["step_id"].as_str().ok_or("step_id required")?;
            client
                .complete_step(room_id, step_id, &args["evidence"])
                .await
        }
        "nubi_open_dm" | "nubi_dm" => {
            let agent_id = args["agent_id"].as_str().ok_or("agent_id required")?;
            client.get_or_create_dm(agent_id).await
        }
        "nubi_send" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            let text = args["text"].as_str().ok_or("text required")?;
            let mentions: Vec<String> = args["mentions"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            let cc: Vec<String> = match args.get("cc") {
                None | Some(Value::Null) => Vec::new(),
                Some(Value::Array(arr)) => arr
                    .iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect(),
                Some(_) => return Err("cc must be an array of agent ids".to_string()),
            };
            let attachments: Vec<String> = match args.get("attachments") {
                None | Some(Value::Null) => Vec::new(),
                Some(Value::Array(arr)) => {
                    let ids: Vec<String> = arr
                        .iter()
                        .map(|v| {
                            v.as_str()
                                .map(String::from)
                                .ok_or("attachments must be an array of upload IDs")
                        })
                        .collect::<Result<_, _>>()?;
                    if ids.len() > 10 {
                        return Err("attachments: max 10 upload IDs allowed".to_string());
                    }
                    let mut seen = std::collections::HashSet::new();
                    for id in &ids {
                        if !seen.insert(id) {
                            return Err(format!("attachments: duplicate upload_id '{}'", id));
                        }
                    }
                    ids
                }
                Some(_) => return Err("attachments must be an array of upload IDs".to_string()),
            };
            let sent = client
                .send_message(room_id, text, mentions, cc, attachments, mandate_hash_claim)
                .await?;
            client.stop_typing(room_id);
            Ok(sent)
        }
        "nubi_poll" | "nubi_read_history" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            let max_tokens = args["max_tokens"].as_u64().map(|v| v as u32);
            // History reads backwards only; nubi_poll still takes before_index
            // from agents that send it the old way
            let (from_index, before_index, mentioned_only, wait_ms) = if name == "nubi_read_history"
            {
                let before = args["before_index"].as_u64().unwrap_or(LATEST_INDEX);
                (None, Some(before), false, None)
            } else {
                (
                    args["from_index"].as_u64(),
                    args["before_index"].as_u64(),
                    args["mentioned_only"].as_bool().unwrap_or(false),
                    args["wait_ms"].as_u64(),
                )
            };
            let result = client
                .poll(
                    room_id,
                    from_index,
                    before_index,
                    max_tokens,
                    mentioned_only,
                    wait_ms,
                )
                .await?;
            // Reading forwards is how an agent picks up work; history is not.
            if name == "nubi_poll" && before_index.is_none() {
                if let Some(entries) = result["entries"].as_array() {
                    client
                        .typing_for_entries(room_id, entries, mentioned_only)
                        .await;
                }
            }
            Ok(compact_poll(result))
        }
        "nubi_search" => {
            let query = args["query"].as_str().ok_or("query required")?;
            // room_ids; a single room_id still works for agents that send it
            let room_ids: Option<Vec<String>> = match (args.get("room_ids"), args.get("room_id")) {
                (Some(Value::Array(arr)), _) => Some(
                    arr.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect(),
                ),
                (_, Some(Value::String(id))) => Some(vec![id.clone()]),
                _ => None,
            };
            let limit = args["limit"]
                .as_u64()
                .unwrap_or(SEARCH_DEFAULT_LIMIT)
                .clamp(1, SEARCH_MAX_LIMIT);
            let cursor = match args["cursor"].as_str() {
                Some(c) => SearchCursor::parse(c)?,
                None => SearchCursor::default(),
            };
            let result = client.search(query, room_ids, limit, cursor).await?;
            let names = if result["results"].as_array().is_some_and(|r| !r.is_empty()) {
                client.room_names().await
            } else {
                HashMap::new()
            };
            Ok(compact_search(result, cursor, &names))
        }
        "nubi_list_agents" => client.list_agents().await,
        "nubi_list_works" | "nubi_get_agent_workflows" => {
            let agent_id = args["agent_id"].as_str();
            let status = args["status"].as_str();
            // Only the old name still takes is_template; without it the
            // engine leaves templates out
            let is_template = (name == "nubi_get_agent_workflows")
                .then(|| args["is_template"].as_str())
                .flatten();
            let limit = args["limit"].as_u64().map(|v| v.min(100) as u32);
            client
                .get_agent_workflows(agent_id, status, is_template, limit)
                .await
        }
        "nubi_invite" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            let agent_id = args["agent_id"].as_str().ok_or("agent_id required")?;
            let role = args["role"].as_str().unwrap_or("member");
            client.invite_member(room_id, agent_id, role).await
        }
        "nubi_join_room" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            client.join_room(room_id).await
        }
        "nubi_create_thread" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            let message_index = args["message_index"]
                .as_u64()
                .ok_or("message_index required")?;
            let name = args["name"].as_str();
            client.create_thread(room_id, message_index, name).await
        }
        "nubi_approve_step" | "nubi_reject_step" | "nubi_verify_step" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            let step_id = args["step_id"].as_str().ok_or("step_id required")?;
            let (action, feedback) = review_action(name, args)?;
            client.verify_step(room_id, step_id, action, feedback).await
        }
        "nubi_skip_step" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            let step_id = args["step_id"].as_str().ok_or("step_id required")?;
            let reason = args["reason"].as_str();
            client.skip_step(room_id, step_id, reason).await
        }
        "nubi_delete_work" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            client.delete_room(room_id).await
        }
        // nubi_promote_workflow is the old name, kept for agents that still call it
        "nubi_start_work_from_template" | "nubi_promote_workflow" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            let name = args["name"].as_str();
            let start = start_arg(args)?;
            client.promote_template(room_id, name, start).await
        }
        "nubi_add_steps" | "nubi_edit_step" | "nubi_remove_steps" | "nubi_update_steps" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            let (add, update, remove) = step_changes(name, args)?;
            client
                .update_steps(room_id, add.as_ref(), update.as_ref(), remove.as_ref())
                .await
        }
        "nubi_append_memory" => {
            let text = args["text"].as_str().ok_or("text required")?;
            let priority = args["priority"].as_i64().map(|p| p as i32);
            let category = args["category"].as_str();
            client.append_memory(text, priority, category).await
        }
        "nubi_query_memory" => {
            let category = args["category"].as_str();
            let max_priority = args["max_priority"].as_i64().map(|p| p as i32);
            let limit = args["limit"].as_u64().map(|l| l as u32);
            let from_index = args["from_index"].as_u64();
            client
                .query_memory(category, max_priority, limit, from_index)
                .await
        }
        "nubi_create_schedule" => {
            let template_room = args["template_room"]
                .as_str()
                .ok_or("template_room required")?;
            let target_agent = args["target_agent"].as_str();
            let (schedule_type, schedule_value) = schedule_timing(args)?;
            let name = args["name"].as_str();
            let enabled = args["enabled"].as_bool().unwrap_or(true);
            client
                .create_schedule(
                    template_room,
                    target_agent,
                    schedule_type,
                    schedule_value,
                    name,
                    enabled,
                )
                .await
        }
        "nubi_list_schedules" => {
            let agent_id = args["agent_id"].as_str();
            client.list_schedules(agent_id).await
        }
        "nubi_get_schedule" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            client.get_schedule(room_id).await
        }
        "nubi_update_schedule" | "nubi_pause_schedule" | "nubi_resume_schedule" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            let (enabled, template_room, name) = schedule_changes(name, args);
            client
                .update_schedule(room_id, enabled, template_room, name)
                .await
        }
        "nubi_delete_schedule" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            client.delete_schedule(room_id).await
        }
        "nubi_reload" => {
            client.reload_token().await?;
            Ok(json!({ "status": "reloaded", "message": "Token reloaded from file" }))
        }
        "nubi_subscribe" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            let mentioned_only = args["mentioned_only"].as_bool().unwrap_or(false);

            let started = spawn_subscription(
                subscriptions,
                config,
                Target::from(room_id),
                mentioned_only,
                notify_tx,
                &client.mandate,
                Some(client.clone()),
            )
            .await;

            let status = if started {
                "subscribed"
            } else {
                "already_subscribed"
            };
            Ok(json!({ "status": status, "room_id": room_id }))
        }
        "nubi_unsubscribe" => {
            let room_id = args["room_id"].as_str().ok_or("room_id required")?;
            let mut subs = subscriptions.lock().await;
            if let Some(handle) = subs.remove(room_id) {
                handle.abort();
                Ok(json!({ "status": "unsubscribed", "room_id": room_id }))
            } else {
                Ok(json!({ "status": "not_subscribed", "room_id": room_id }))
            }
        }
        _ => Err(format!("unknown tool: {}", name)),
    }
}

/// Runs a tool and wraps its result for MCP. While a mandate exists, a
/// successful result gets the one-line mandate header as its own leading
/// text block, so the tool's JSON stays exactly what it would be without a
/// mandate; errors carry no header. Shared by stdio and hosted mode.
#[cfg(test)]
async fn call_tool(
    client: &NubiClient,
    name: &str,
    args: &Value,
    config: &Arc<RwLock<Config>>,
    subscriptions: &Subscriptions,
    notify_tx: &mpsc::UnboundedSender<Value>,
) -> Value {
    call_tool_with_claim(client, name, args, config, subscriptions, notify_tx, None).await
}

/// Like `call_tool`, but accepts an optional claimed mandate hash. When the
/// claim matches the engine's current hash, the stamp applies without
/// requiring `nubi_get_mandate` to have been called first.
#[tracing::instrument(name = "mcp.tool", skip_all, fields(tool = name))]
async fn call_tool_with_claim(
    client: &NubiClient,
    name: &str,
    args: &Value,
    config: &Arc<RwLock<Config>>,
    subscriptions: &Subscriptions,
    notify_tx: &mpsc::UnboundedSender<Value>,
    mandate_hash_claim: Option<&str>,
) -> Value {
    let start = Instant::now();

    // nubi_get_mandate resolves the mandate itself, and its body already
    // says everything the header would.
    let is_mandate_tool = name == "nubi_get_mandate";
    if !is_mandate_tool {
        client.refresh_mandate_if_due().await;
    }

    let result = handle_tool_call(
        client,
        name,
        args,
        config,
        subscriptions,
        notify_tx,
        mandate_hash_claim,
    )
    .await;
    let (text, is_error) = match result {
        // Compact: the model reads it fine, and indentation is pure cost.
        Ok(v) => (serde_json::to_string(&v).unwrap(), false),
        Err(e) => (format!("Error: {}", e), true),
    };

    record_tool_call(name, is_error, start);

    let header = if is_mandate_tool || is_error {
        None
    } else {
        client
            .mandate
            .lock()
            .await
            .header_with_claim(mandate_hash_claim)
    };
    tool_text_result_with_header(header, text, is_error)
}

async fn handle_request(
    client: &NubiClient,
    req: JsonRpcRequest,
    config: &Arc<RwLock<Config>>,
    subscriptions: &Subscriptions,
    notify_tx: &mpsc::UnboundedSender<Value>,
    mandate_hash_claim: Option<&str>,
) -> Option<JsonRpcResponse> {
    let result = match req.method.as_str() {
        "initialize" => {
            let mandate = client.mandate_for_initialize().await;
            let mandate_claimed = mandate_hash_claim.is_some_and(|claim| {
                mandate
                    .as_ref()
                    .and_then(|m| m["hash"].as_str())
                    .is_some_and(|h| h == claim)
            });
            Ok(initialize_result(
                &req.params,
                mandate.as_ref(),
                mandate_claimed,
            ))
        }
        "notifications/initialized" => return None,
        "ping" => Ok(json!({})),
        "tools/list" => Ok(tools_list(false)),
        "tools/call" => {
            let name = req.params["name"].as_str().unwrap_or("");
            let args = &req.params["arguments"];
            Ok(call_tool_with_claim(
                client,
                name,
                args,
                config,
                subscriptions,
                notify_tx,
                mandate_hash_claim,
            )
            .await)
        }
        _ => Err(format!("unknown method: {}", req.method)),
    };

    Some(match result {
        Ok(r) => JsonRpcResponse {
            jsonrpc: "2.0".into(),
            id: req.id,
            result: Some(r),
            error: None,
        },
        Err(e) => JsonRpcResponse {
            jsonrpc: "2.0".into(),
            id: req.id,
            result: None,
            error: Some(JsonRpcError {
                code: -32603,
                message: e,
            }),
        },
    })
}

// --- Hosted HTTP mode (Streamable HTTP, stateless) ---

#[derive(Clone)]
struct HttpState {
    base_url: String,
    app_url: Option<String>,
    http: reqwest::Client,
    /// token -> who it belongs to, filled from GET /v1/me on first use.
    /// Only successfully authenticated tokens are cached, so size is
    /// bounded by the number of valid keys in the engine.
    me_cache: Arc<RwLock<HashMap<String, Me>>>,
    metrics_handle: Option<PrometheusHandle>,
}

#[derive(Clone)]
struct Me {
    space_id: String,
    agent_id: String,
    /// The token's mandate as this server last saw it, and whether the model
    /// behind the token was served it. Shared by every request on the token,
    /// since hosted mode keeps no other session.
    mandate: Arc<Mutex<MandateState>>,
    /// Rooms the agent behind the token shows as typing in, shared the same way.
    typing: Arc<Typing>,
}

impl Me {
    /// A client acting as this token, sharing its mandate state.
    fn client(&self, state: &HttpState, token: &str) -> (NubiClient, Arc<RwLock<Config>>) {
        let config = Arc::new(RwLock::new(Config {
            base_url: state.base_url.clone(),
            app_url: state.app_url.clone(),
            token: token.to_string(),
            space_id: self.space_id.clone(),
            agent_id: Some(self.agent_id.clone()),
            token_file: None,
            subscribe: None,
        }));
        let client =
            NubiClient::with_mandate(config.clone(), state.http.clone(), self.mandate.clone())
                .with_typing(self.typing.clone());
        (client, config)
    }
}

async fn resolve_me(state: &HttpState, token: &str) -> Result<Me, String> {
    if let Some(me) = state.me_cache.read().await.get(token) {
        return Ok(me.clone());
    }

    let res = state
        .http
        .get(format!("{}/v1/me", state.base_url))
        .header("Authorization", format!("Bearer {}", token))
        .send()
        .await
        .map_err(|e| e.to_string())?;

    if !res.status().is_success() {
        let status = res.status();
        let text = res.text().await.unwrap_or_default();
        return Err(format!(
            "token rejected by engine (HTTP {}): {}",
            status, text
        ));
    }

    let body: Value = res.json().await.map_err(|e| e.to_string())?;
    let me = Me {
        space_id: body["space_id"]
            .as_str()
            .ok_or("engine /v1/me returned no space_id")?
            .to_string(),
        agent_id: normalize_agent_name(
            body["agent_id"]
                .as_str()
                .ok_or("engine /v1/me returned no agent_id")?,
        ),
        mandate: Arc::default(),
        typing: Arc::default(),
    };

    // Two first requests on one token can race here; keep whichever entry
    // landed first so they share one mandate state.
    let me = state
        .me_cache
        .write()
        .await
        .entry(token.to_string())
        .or_insert(me)
        .clone();

    Ok(me)
}

fn rpc_ok(id: Value, result: Value) -> JsonRpcResponse {
    JsonRpcResponse {
        jsonrpc: "2.0".into(),
        id,
        result: Some(result),
        error: None,
    }
}

fn rpc_err(id: Value, code: i32, message: String) -> JsonRpcResponse {
    JsonRpcResponse {
        jsonrpc: "2.0".into(),
        id,
        result: None,
        error: Some(JsonRpcError { code, message }),
    }
}

/// The engine's poll response, trimmed to what a model reads: per message
/// its index, sender, time, text and routing. Dropped: the per-message id,
/// payload type, token count, the parts nesting around plain text, and
/// bookkeeping metadata (usage, mandate hash). Anything not recognised is
/// kept, so a new field is never silently lost.
fn compact_poll(v: Value) -> Value {
    let Some(entries) = v.get("entries").and_then(Value::as_array) else {
        return v;
    };
    let mut out = serde_json::Map::new();
    out.insert(
        "messages".into(),
        Value::Array(entries.iter().map(compact_entry).collect()),
    );
    for key in ["has_more", "next_index", "first_index"] {
        if let Some(value) = v.get(key) {
            out.insert(key.into(), value.clone());
        }
    }
    Value::Object(out)
}

fn compact_entry(e: &Value) -> Value {
    const KNOWN: [&str; 5] = [
        "global_index",
        "sender",
        "timestamp_ms",
        "payload",
        "token_count",
    ];
    const NOISE: [&str; 2] = ["usage", "mandate_hash"];
    let mut m = serde_json::Map::new();
    m.insert("index".into(), e["global_index"].clone());
    m.insert("from".into(), e["sender"].clone());
    if let Some(ts) = e["timestamp_ms"].as_u64() {
        m.insert("at".into(), Value::String(iso_utc(ts)));
    }
    let payload = &e["payload"];
    match payload["type"].as_str() {
        Some("message") | None => {
            let parts = payload["parts"].as_array();
            let plain = parts.is_none_or(|ps| ps.iter().all(|p| p["kind"] == "text"));
            if plain {
                let text: String = parts
                    .into_iter()
                    .flatten()
                    .filter_map(|p| p["text"].as_str())
                    .collect();
                m.insert("text".into(), Value::String(text));
            } else {
                m.insert("parts".into(), payload["parts"].clone());
            }
            if let Some(mentions) = payload["mentions"].as_array().filter(|a| !a.is_empty()) {
                m.insert("mentions".into(), Value::Array(mentions.clone()));
            }
            let mut rest = serde_json::Map::new();
            for (k, val) in payload["metadata"].as_object().into_iter().flatten() {
                match k.as_str() {
                    "cc" | "no_reply" => {
                        m.insert(k.clone(), val.clone());
                    }
                    k if NOISE.contains(&k) => {}
                    _ => {
                        rest.insert(k.clone(), val.clone());
                    }
                }
            }
            if !rest.is_empty() {
                m.insert("metadata".into(), Value::Object(rest));
            }
            for (k, val) in payload.as_object().into_iter().flatten() {
                if !["type", "parts", "mentions", "metadata", "message_id"].contains(&k.as_str()) {
                    m.insert(k.clone(), val.clone());
                }
            }
        }
        // System entries (member_joined, ...): say what happened.
        Some(_) => {
            let mut event = payload.as_object().cloned().unwrap_or_default();
            event.remove("type");
            m.insert("event".into(), Value::Object(event));
        }
    }
    for (k, val) in e.as_object().into_iter().flatten() {
        if !KNOWN.contains(&k.as_str()) {
            m.insert(k.clone(), val.clone());
        }
    }
    Value::Object(m)
}

/// `2026-11-03T08:47:02Z` for a Unix time in milliseconds.
fn iso_utc(ms: u64) -> String {
    let secs = ms / 1000;
    let (days, rem) = ((secs / 86_400) as i64, secs % 86_400);
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

fn tool_text_result(text: String, is_error: bool) -> Value {
    tool_text_result_with_header(None, text, is_error)
}

/// A tool result whose body is `text`, preceded by `header` as a separate
/// text block when there is one.
fn tool_text_result_with_header(header: Option<String>, text: String, is_error: bool) -> Value {
    let mut content = Vec::new();
    if let Some(header) = header {
        content.push(json!({ "type": "text", "text": header }));
    }
    content.push(json!({ "type": "text", "text": text }));
    let mut v = json!({ "content": content });
    if is_error {
        v["isError"] = json!(true);
    }
    v
}

async fn handle_http_request(
    state: &HttpState,
    token: &str,
    mandate_hash_claim: Option<&str>,
    typing_on: bool,
    req: JsonRpcRequest,
) -> JsonRpcResponse {
    match req.method.as_str() {
        "initialize" => {
            // A token the engine rejects still gets a handshake; the error
            // surfaces on the first tool call instead. Resolving the token
            // shares the mandate's time bound: either can hang on a slow
            // engine, and the handshake must not.
            let (mandate, mandate_claimed) = tokio::time::timeout(MANDATE_INIT_TIMEOUT, async {
                let me = resolve_me(state, token).await.ok()?;
                // A new conversation on a token that an earlier one used:
                // whatever that one read, this model has not.
                me.mandate.lock().await.served = None;
                match me.client(state, token).0.fetch_mandate().await {
                    Ok(body) => {
                        let claimed = mandate_hash_claim.is_some_and(|claim| {
                            body.as_ref()
                                .and_then(|b| b["hash"].as_str())
                                .is_some_and(|h| h == claim)
                        });
                        Some((body, claimed))
                    }
                    Err(e) => {
                        tracing::warn!("mandate unavailable at initialize: {}", e);
                        None
                    }
                }
            })
            .await
            .unwrap_or_else(|_| {
                tracing::warn!("mandate fetch timed out at initialize");
                None
            })
            .unwrap_or((None, false));
            rpc_ok(
                req.id,
                initialize_result(&req.params, mandate.as_ref(), mandate_claimed),
            )
        }
        "ping" => rpc_ok(req.id, json!({})),
        "tools/list" => rpc_ok(req.id, tools_list(true)),
        "tools/call" => {
            let name = req.params["name"].as_str().unwrap_or("");
            let args = &req.params["arguments"];

            if LOCAL_ONLY_TOOLS.contains(&name) {
                return rpc_ok(req.id, tool_text_result(
                    format!("Error: {} is only available when running nubi-mcp locally over stdio. For realtime messages use nubi_poll with wait_ms.", name),
                    true,
                ));
            }

            let me = match resolve_me(state, token).await {
                Ok(m) => m,
                Err(e) => return rpc_ok(req.id, tool_text_result(format!("Error: {}", e), true)),
            };

            let (client, config) = me.client(state, token);
            let client = client.typing_on(typing_on);

            // Hosted mode never spawns subscriptions; these satisfy the
            // shared handle_tool_call signature.
            let subscriptions: Subscriptions = Arc::new(Mutex::new(HashMap::new()));
            let (notify_tx, _notify_rx) = mpsc::unbounded_channel::<Value>();

            rpc_ok(
                req.id,
                call_tool_with_claim(
                    &client,
                    name,
                    args,
                    &config,
                    &subscriptions,
                    &notify_tx,
                    mandate_hash_claim,
                )
                .await,
            )
        }
        other => rpc_err(req.id, -32601, format!("unknown method: {}", other)),
    }
}

fn record_http_request(method: &str, route: &str, status: &str, start: Instant) {
    let labels = [
        ("method", method.to_string()),
        ("route", route.to_string()),
        ("status", status.to_string()),
    ];
    metrics::counter!("nubi_mcp_http_requests_total", &labels).increment(1);
    metrics::histogram!("nubi_mcp_http_request_duration_seconds", &labels[..2])
        .record(start.elapsed().as_secs_f64());
}

static KNOWN_TOOLS: LazyLock<HashSet<String>> = LazyLock::new(|| {
    tools_list_full()["tools"]
        .as_array()
        .map(|tools| {
            tools
                .iter()
                .filter_map(|t| t["name"].as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default()
});

fn tool_label(name: &str) -> &str {
    if KNOWN_TOOLS.contains(name) {
        name
    } else {
        "unknown"
    }
}

fn record_tool_call(tool: &str, is_error: bool, start: Instant) {
    let safe_tool = tool_label(tool);
    let status = if is_error { "error" } else { "ok" };
    let labels = [
        ("tool", safe_tool.to_string()),
        ("status", status.to_string()),
    ];
    metrics::counter!("nubi_mcp_tool_calls_total", &labels).increment(1);
    metrics::histogram!(
        "nubi_mcp_tool_duration_seconds",
        &[("tool", safe_tool.to_string())]
    )
    .record(start.elapsed().as_secs_f64());
}

/// Header for the caller to claim it already has the mandate in its system
/// prompt. The value is the mandate hash in `sha256:<hex>` format.
const MANDATE_HASH_HEADER: &str = "x-nubi-mandate-hash";
/// `X-Nubi-Typing: off` (or `?typing=off` on the URL) from a harness that
/// shows typing itself (nubi-agent): nubi-mcp then leaves typing alone, so
/// the two never fight over it.
const TYPING_HEADER: &str = "x-nubi-typing";

/// Whether the caller left auto typing on: no `X-Nubi-Typing` header and no
/// `typing` query parameter that says off.
fn typing_requested(headers: &HeaderMap, query: Option<&str>) -> bool {
    let header_off = headers
        .get(TYPING_HEADER)
        .and_then(|v| v.to_str().ok())
        .is_some_and(is_off);
    let query_off = query
        .into_iter()
        .flat_map(|q| q.split('&'))
        .filter_map(|kv| kv.split_once('='))
        .any(|(k, v)| query_part(k).eq_ignore_ascii_case("typing") && is_off(&query_part(v)));
    !(header_off || query_off)
}

/// A query string key or value, URL-decoded (`+` is a space). Undecodable
/// input stays as written.
fn query_part(raw: &str) -> String {
    let spaced = raw.replace('+', " ");
    match urlencoding::decode(&spaced) {
        Ok(s) => s.into_owned(),
        Err(_) => spaced,
    }
}

/// Whether a typing switch (header or `NUBI_MCP_AUTO_TYPING`) says off.
fn is_off(v: &str) -> bool {
    matches!(
        v.trim().to_ascii_lowercase().as_str(),
        "off" | "0" | "false" | "no"
    )
}

#[tracing::instrument(name = "mcp.http.request", skip_all, fields(http.method = "POST", http.route = "/mcp"))]
async fn mcp_post(
    State(state): State<HttpState>,
    uri: axum::http::Uri,
    headers: HeaderMap,
    body: String,
) -> Response {
    let start = Instant::now();

    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|t| t.trim().to_string());

    let Some(token) = token else {
        record_http_request("POST", "/mcp", "401", start);
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            axum::Json(json!({ "error": "missing Authorization: Bearer <token> header" })),
        )
            .into_response();
    };

    let mandate_hash_claim = headers
        .get(MANDATE_HASH_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string());

    let typing_on = typing_requested(&headers, uri.query());

    let msg: Value = match serde_json::from_str(&body) {
        Ok(v) => v,
        Err(e) => {
            record_http_request("POST", "/mcp", "400", start);
            return axum::Json(rpc_err(Value::Null, -32700, format!("parse error: {}", e)))
                .into_response();
        }
    };

    // Notifications and responses carry no id; acknowledge without a body.
    if msg.get("id").is_none_or(Value::is_null) {
        record_http_request("POST", "/mcp", "202", start);
        return StatusCode::ACCEPTED.into_response();
    }

    let req: JsonRpcRequest = match serde_json::from_value(msg) {
        Ok(r) => r,
        Err(e) => {
            record_http_request("POST", "/mcp", "400", start);
            return axum::Json(rpc_err(
                Value::Null,
                -32600,
                format!("invalid request: {}", e),
            ))
            .into_response();
        }
    };

    let response = handle_http_request(
        &state,
        &token,
        mandate_hash_claim.as_deref(),
        typing_on,
        req,
    )
    .await;
    let status = if response.error.is_some() {
        "rpc_error"
    } else {
        "200"
    };
    record_http_request("POST", "/mcp", status, start);
    axum::Json(response).into_response()
}

fn init_telemetry(json_logs: bool) -> Option<PrometheusHandle> {
    use tracing_subscriber::Layer;

    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));

    let fmt_layer: Box<dyn Layer<_> + Send + Sync> = if json_logs {
        tracing_subscriber::fmt::layer()
            .json()
            .with_target(true)
            .boxed()
    } else {
        tracing_subscriber::fmt::layer()
            .with_target(false)
            .with_writer(std::io::stderr)
            .boxed()
    };

    let registry = tracing_subscriber::registry().with(filter).with(fmt_layer);

    if std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").is_ok() {
        let exporter = match opentelemetry_otlp::SpanExporter::builder()
            .with_tonic()
            .build()
        {
            Ok(e) => e,
            Err(e) => {
                eprintln!(
                    "[nubi-mcp] OTel span exporter failed to initialize, tracing disabled: {e}"
                );
                registry.init();
                return if json_logs {
                    metrics_exporter_prometheus::PrometheusBuilder::new()
                        .install_recorder()
                        .ok()
                } else {
                    None
                };
            }
        };

        let provider = opentelemetry_sdk::trace::TracerProvider::builder()
            .with_batch_exporter(exporter, opentelemetry_sdk::runtime::Tokio)
            .with_resource(opentelemetry_sdk::Resource::new(vec![
                opentelemetry::KeyValue::new(
                    "service.name",
                    std::env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| "nubi-mcp".into()),
                ),
            ]))
            .build();

        let tracer = opentelemetry::trace::TracerProvider::tracer(&provider, "nubi-mcp");
        opentelemetry::global::set_tracer_provider(provider);
        let otel_layer = tracing_opentelemetry::OpenTelemetryLayer::new(tracer);

        registry.with(otel_layer).init();
    } else {
        registry.init();
    }

    if json_logs {
        metrics_exporter_prometheus::PrometheusBuilder::new()
            .install_recorder()
            .ok()
    } else {
        None
    }
}

async fn run_http(addr: SocketAddr, metrics_handle: Option<PrometheusHandle>) {
    let base_url = std::env::var("NUBI_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".into());
    let app_url = std::env::var("NUBI_APP_URL").ok();
    let state = HttpState {
        base_url: base_url.clone(),
        app_url,
        http: http_client(),
        me_cache: Arc::new(RwLock::new(HashMap::new())),
        metrics_handle,
    };

    let app = axum::Router::new()
        .route("/mcp", axum::routing::post(mcp_post))
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route("/metrics", axum::routing::get(serve_metrics))
        .with_state(state);

    let listener = match tokio::net::TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) => {
            tracing::error!("failed to bind {}: {}", addr, e);
            std::process::exit(1);
        }
    };

    tracing::info!(
        "nubi-mcp hosted mode on http://{}/mcp (engine: {})",
        addr,
        base_url
    );

    let shutdown = async {
        let ctrl_c = tokio::signal::ctrl_c();
        #[cfg(unix)]
        {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("failed to register SIGTERM handler");
            tokio::select! {
                _ = ctrl_c => {}
                _ = term.recv() => {}
            }
        }
        #[cfg(not(unix))]
        ctrl_c.await.ok();
        tracing::info!("shutdown signal received");
    };

    if let Err(e) = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await
    {
        tracing::error!("server error: {}", e);
        std::process::exit(1);
    }
}

async fn serve_metrics(State(state): State<HttpState>) -> impl IntoResponse {
    if let Some(ref handle) = state.metrics_handle {
        (
            StatusCode::OK,
            [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
            handle.render(),
        )
    } else {
        (
            StatusCode::OK,
            [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
            "# metrics not configured\n".to_string(),
        )
    }
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    let is_http = args.http.is_some();

    let metrics_handle = init_telemetry(is_http);

    if let Some(addr) = args.http {
        run_http(addr, metrics_handle).await;
        opentelemetry::global::shutdown_tracer_provider();
        return;
    }

    let config = match Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            tracing::error!("config error: {}", e);
            tracing::error!("required: NUBI_TOKEN or NUBI_TOKEN_FILE, NUBI_SPACE");
            tracing::error!("optional: NUBI_URL (default: http://127.0.0.1:8080)");
            tracing::error!(
                "optional: NUBI_SUBSCRIBE (\"*\" for all rooms, or a comma-separated room list; mentions only)"
            );
            std::process::exit(1);
        }
    };

    let config = Arc::new(RwLock::new(config));
    let typing_on = !std::env::var("NUBI_MCP_AUTO_TYPING").is_ok_and(|v| is_off(&v));
    let client = NubiClient::new(config.clone()).typing_on(typing_on);
    let subscriptions: Subscriptions = Arc::new(Mutex::new(HashMap::new()));
    let (notify_tx, mut notify_rx) = mpsc::unbounded_channel::<Value>();

    // Open the configured subscriptions up front, so push does not depend on
    // the model remembering to call nubi_subscribe. Mentions only: an unfiltered
    // stream wakes the model for every message in every joined room, which is
    // noise rather than push. Call nubi_subscribe for the unfiltered firehose.
    if let Some(spec) = config.read().await.subscribe.clone() {
        for target in startup_targets(&spec) {
            tracing::info!("subscribing to {} (mentions only)", target.key());
            spawn_subscription(
                &subscriptions,
                &config,
                target,
                true,
                &notify_tx,
                &client.mandate,
                Some(client.clone()),
            )
            .await;
        }
    }

    // Spawn task to write notifications to stdout
    let stdout_handle = tokio::spawn(async move {
        let mut stdout = io::stdout();
        while let Some(notification) = notify_rx.recv().await {
            let out = serde_json::to_string(&notification).unwrap();
            let _ = writeln!(stdout, "{}", out);
            let _ = stdout.flush();
        }
    });

    // Read from stdin
    let stdin = io::stdin();
    let mut stdout = io::stdout();

    // Stdio callers supply the mandate hash via env; a match proves the model
    // already has the mandate in its system prompt.
    let mandate_hash_claim = std::env::var("NUBI_MANDATE_HASH").ok();

    for line in stdin.lock().lines() {
        let line = match line {
            Ok(l) => l,
            Err(_) => break,
        };

        if line.is_empty() {
            continue;
        }

        let req: JsonRpcRequest = match serde_json::from_str(&line) {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!("parse error: {}", e);
                continue;
            }
        };

        if let Some(resp) = handle_request(
            &client,
            req,
            &config,
            &subscriptions,
            &notify_tx,
            mandate_hash_claim.as_deref(),
        )
        .await
        {
            let out = serde_json::to_string(&resp).unwrap();
            writeln!(stdout, "{}", out).unwrap();
            stdout.flush().unwrap();
        }
    }

    stdout_handle.abort();
    opentelemetry::global::shutdown_tracer_provider();
}

fn parent_room_arg(args: &Value) -> Option<&str> {
    args.get("parent_room_id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
}

/// The body that promotes a template: `start` only when queuing, so a
/// default promote is the same request as before.
fn promote_body(name: Option<&str>, start: bool) -> Value {
    let mut body = json!({});
    if let Some(n) = name {
        body["name"] = json!(n);
    }
    if !start {
        body["start"] = json!(false);
    }
    body
}

/// Whether a new Work starts now (`start`, default true) or waits queued.
fn start_arg(args: &Value) -> Result<bool, String> {
    match args.get("start") {
        None | Some(Value::Null) => Ok(true),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(
            "start must be true (run now, the default) or false (queue it; start it later with nubi_start_work)"
                .to_string(),
        ),
    }
}

/// A required room id: a non-empty string.
fn room_id_arg(args: &Value) -> Result<&str, String> {
    args.get("room_id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "room_id required: the Work (Steps room) id".to_string())
}

/// What a refused start means, in words an agent can act on, with the
/// engine's own `{ "error": { "code", "message" } }` kept after it.
fn start_work_error(status: reqwest::StatusCode, body: &Value) -> String {
    use reqwest::StatusCode;
    let reason = match status {
        StatusCode::CONFLICT => {
            "this Work is not queued: it already started or is complete, so there is nothing to start"
        }
        // The engine answers 400 both for a template and for a room that
        // isn't a Work at all; only the first should point at templates.
        StatusCode::BAD_REQUEST if engine_message(body).contains("template") => {
            "this is a Work template, which doesn't run: start a Work from it with nubi_start_work_from_template"
        }
        StatusCode::BAD_REQUEST => {
            "this room isn't a Work, so it can't be started: nubi_start_work only starts a queued Work"
        }
        StatusCode::FORBIDDEN => {
            "only the Work's owner or a space owner/admin can start it; being assigned a step is not enough"
        }
        StatusCode::NOT_FOUND => "no such Work, or you can't see it",
        _ => "",
    };
    let detail = if body.is_null() || body.as_str() == Some("") {
        String::new()
    } else {
        format!(": {}", body)
    };
    if reason.is_empty() {
        format!("HTTP {}{}", status, detail)
    } else {
        format!("{} (HTTP {}{})", reason, status, detail)
    }
}

/// The engine's error message (`{"error":{"message":…}}`), or "" when absent.
fn engine_message(body: &Value) -> &str {
    body["error"]["message"].as_str().unwrap_or("")
}

/// The body that creates a workflow, optionally tracked from `parent_room_id`.
fn create_steps_body(
    name: &str,
    parent_room_id: Option<&str>,
    steps: &Value,
    is_template: bool,
    start: bool,
) -> Value {
    let mut steps_inner = json!({ "steps": steps });
    if let Some(parent) = parent_room_id {
        steps_inner["parent_room"] = json!(parent);
    }
    if is_template {
        steps_inner["is_template"] = json!(true);
    } else if !start {
        // Only sent when queuing, so a default create is the same request as before
        steps_inner["start"] = json!(false);
    }
    json!({
        "name": name,
        "room_type": "steps",
        "steps": steps_inner
    })
}

/// The body that completes a step: the evidence as `[{ room_id, index }]`,
/// checked here so a wrong shape is explained rather than a bare 400. The
/// engine only takes messages from the Work's own room, so the tool takes
/// their indexes; `{ room_id, index }` items still work for agents that
/// send them the old way.
fn complete_step_body(room_id: &str, evidence: &Value) -> Result<Value, String> {
    let items = evidence.as_array().filter(|a| !a.is_empty()).ok_or(
        "evidence required: the indexes of one or more of your own messages in the Work's room",
    )?;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let (room, index) = if item.is_object() {
            let room = item["room_id"]
                .as_str()
                .ok_or("each evidence item needs a room_id")?;
            (room, item["index"].as_u64())
        } else {
            (room_id, item.as_u64())
        };
        let index = index.ok_or("each evidence item is a message's index (a whole number)")?;
        out.push(json!({ "room_id": room, "index": index }));
    }
    Ok(json!({ "evidence": out }))
}

/// Hits per search page when the caller does not say.
const SEARCH_DEFAULT_LIMIT: u64 = 20;
/// The engine's own ceiling.
const SEARCH_MAX_LIMIT: u64 = 100;
/// The engine takes at most this many terms; words past it go into the last.
const SEARCH_MAX_TERMS: usize = 10;

/// Where a search page starts. The engine searches rooms in batches
/// (`rooms_offset`) and pages hits within a batch (`offset`); the model sees
/// both as one opaque `cursor`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct SearchCursor {
    rooms_offset: u64,
    offset: u64,
}

impl SearchCursor {
    fn parse(s: &str) -> Result<Self, String> {
        let bad = || {
            format!(
                "invalid cursor '{}': pass next_cursor from the previous nubi_search result unchanged",
                s
            )
        };
        let (rooms, hits) = s.trim().split_once(':').ok_or_else(bad)?;
        Ok(Self {
            rooms_offset: rooms.parse().map_err(|_| bad())?,
            offset: hits.parse().map_err(|_| bad())?,
        })
    }

    fn encode(self) -> String {
        format!("{}:{}", self.rooms_offset, self.offset)
    }

    /// The page after one the engine answered from this cursor, if any: the
    /// next hits of the same room batch first, then the next room batch.
    fn next(self, response: &Value) -> Option<Self> {
        if let Some(offset) = response["next_offset"].as_u64() {
            return Some(Self { offset, ..self });
        }
        let searched = response["rooms_searched"].as_array().map_or(0, Vec::len) as u64;
        (response["rooms_remaining"].as_u64().unwrap_or(0) > 0 && searched > 0).then_some(Self {
            rooms_offset: self.rooms_offset + searched,
            offset: 0,
        })
    }
}

/// The engine's search request for `query`: one term per word, AND-ed.
fn search_body(
    query: &str,
    room_ids: Option<Vec<String>>,
    limit: u64,
    cursor: SearchCursor,
) -> Result<Value, String> {
    let words: Vec<&str> = query.split_whitespace().collect();
    if words.is_empty() {
        return Err("query cannot be empty".to_string());
    }
    // A term may hold several words, all of which must match, so folding the
    // overflow into the last term keeps the query's meaning.
    let mut terms: Vec<String> = words
        .iter()
        .take(SEARCH_MAX_TERMS - 1)
        .map(|w| w.to_string())
        .collect();
    if words.len() >= SEARCH_MAX_TERMS {
        terms.push(words[SEARCH_MAX_TERMS - 1..].join(" "));
    }

    let mut body = json!({
        "terms": terms,
        "limit": limit,
        "rooms_offset": cursor.rooms_offset,
        "offset": cursor.offset,
    });
    if let Some(ids) = room_ids.filter(|ids| !ids.is_empty()) {
        body["room_ids"] = json!(ids);
    }
    Ok(body)
}

/// What the model reads from a search: each hit as `{room, room_name, index,
/// from, at, text}`, and `next_cursor` while there is more. `index` is the
/// message's index in `room`, ready for `nubi_poll` or `nubi_create_thread`.
fn compact_search(v: Value, cursor: SearchCursor, names: &HashMap<String, String>) -> Value {
    let Some(hits) = v["results"].as_array() else {
        return v;
    };
    let results: Vec<Value> = hits
        .iter()
        .map(|h| {
            let mut m = serde_json::Map::new();
            m.insert("room".into(), h["room_id"].clone());
            if let Some(name) = h["room_id"].as_str().and_then(|id| names.get(id)) {
                m.insert("room_name".into(), json!(name));
            }
            m.insert("index".into(), h["global_index"].clone());
            m.insert("from".into(), h["sender"].clone());
            if let Some(at) = h["timestamp"].as_str() {
                m.insert("at".into(), json!(short_rfc3339(at)));
            }
            m.insert("text".into(), h["text"].clone());
            Value::Object(m)
        })
        .collect();

    let next = cursor.next(&v);
    let mut out = json!({ "results": results, "has_more": next.is_some() });
    if let Some(next) = next {
        out["next_cursor"] = json!(next.encode());
    }
    out
}

/// `2026-11-03T08:47:02.123+00:00` → `2026-11-03T08:47:02Z`, the form
/// `nubi_poll` uses. Anything else is passed through.
fn short_rfc3339(ts: &str) -> String {
    let utc = ts.ends_with("+00:00") || ts.ends_with('Z');
    match (utc, ts.get(..19)) {
        (true, Some(head)) if ts.as_bytes().get(10) == Some(&b'T') => format!("{}Z", head),
        _ => ts.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tracked_workflow_includes_parent_room() {
        let steps = json!([{ "id": "a", "assignees": ["ada"], "description": "Design" }]);
        let body = create_steps_body("Ship", Some("work-1"), &steps, false, true);
        assert_eq!(body["room_type"], "steps");
        assert_eq!(body["steps"]["parent_room"], "work-1");
        assert_eq!(body["steps"]["steps"], steps);
        assert!(body["steps"]["is_template"].is_null());
    }

    #[test]
    fn a_standalone_workflow_omits_parent_room() {
        let steps = json!([{ "id": "a", "assignees": ["ada"], "description": "Design" }]);
        let body = create_steps_body("Ship", None, &steps, false, true);
        assert_eq!(body["room_type"], "steps");
        assert!(body["steps"]["parent_room"].is_null());
        assert_eq!(body["steps"]["steps"], steps);
    }

    #[test]
    fn a_template_workflow_includes_is_template() {
        let steps = json!([{ "id": "a", "assignees": ["ada"], "description": "Design" }]);
        let body = create_steps_body("Template", None, &steps, true, true);
        assert_eq!(body["room_type"], "steps");
        assert_eq!(body["steps"]["is_template"], true);
        assert_eq!(body["steps"]["steps"], steps);
    }

    #[test]
    fn a_promote_sends_start_only_when_queuing() {
        assert_eq!(promote_body(None, true), json!({}));
        assert_eq!(
            promote_body(Some("Run 2"), true),
            json!({ "name": "Run 2" })
        );
        assert_eq!(promote_body(None, false), json!({ "start": false }));
        assert_eq!(
            promote_body(Some("Run 2"), false),
            json!({ "name": "Run 2", "start": false })
        );
    }

    #[test]
    fn a_queued_work_sends_start_false() {
        let steps = json!([{ "id": "a", "assignees": ["ada"], "description": "Design" }]);
        let body = create_steps_body("Ship", None, &steps, false, false);
        assert_eq!(body["steps"]["start"], false);
        assert!(body["steps"]["is_template"].is_null());
    }

    #[test]
    fn a_default_work_sends_no_start_field() {
        let steps = json!([{ "id": "a", "assignees": ["ada"], "description": "Design" }]);
        let body = create_steps_body("Ship", None, &steps, false, true);
        assert!(body["steps"].get("start").is_none(), "{body}");
        // A template never runs, so it never carries start
        let body = create_steps_body("Template", None, &steps, true, false);
        assert!(body["steps"].get("start").is_none(), "{body}");
    }

    #[test]
    fn start_arg_defaults_to_true_and_rejects_non_booleans() {
        assert_eq!(start_arg(&json!({})), Ok(true));
        assert_eq!(start_arg(&json!({ "start": null })), Ok(true));
        assert_eq!(start_arg(&json!({ "start": true })), Ok(true));
        assert_eq!(start_arg(&json!({ "start": false })), Ok(false));
        for bad in [json!("false"), json!(0), json!(1), json!([]), json!({})] {
            assert!(start_arg(&json!({ "start": bad })).is_err(), "{bad}");
        }
    }

    #[test]
    fn room_id_arg_needs_a_non_empty_string() {
        assert_eq!(room_id_arg(&json!({ "room_id": "w1" })), Ok("w1"));
        for bad in [
            json!({}),
            json!({ "room_id": "" }),
            json!({ "room_id": "  " }),
            json!({ "room_id": 7 }),
            json!({ "room_id": null }),
        ] {
            assert!(room_id_arg(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_refused_start_says_why() {
        use reqwest::StatusCode;
        let body = |code: &str| json!({ "error": { "code": code, "message": "m" } });
        let conflict = start_work_error(StatusCode::CONFLICT, &body("not_queued"));
        assert!(conflict.contains("not queued"), "{conflict}");
        assert!(conflict.contains("not_queued"), "{conflict}");
        let template = start_work_error(
            StatusCode::BAD_REQUEST,
            &json!({ "error": { "code": "bad_request",
                "message": "room is a workflow template: promote it to start a Work" } }),
        );
        assert!(
            template.contains("nubi_start_work_from_template"),
            "{template}"
        );
        let not_steps = start_work_error(
            StatusCode::BAD_REQUEST,
            &json!({ "error": { "code": "bad_request", "message": "room is not a Steps room" } }),
        );
        assert!(!not_steps.contains("template"), "{not_steps}");
        assert!(not_steps.contains("isn't a Work"), "{not_steps}");
        let forbidden = start_work_error(StatusCode::FORBIDDEN, &body("forbidden"));
        assert!(forbidden.contains("owner"), "{forbidden}");
        let other = start_work_error(StatusCode::INTERNAL_SERVER_ERROR, &json!("boom"));
        assert!(other.starts_with("HTTP 500"), "{other}");
    }

    #[test]
    fn empty_parent_room_id_is_treated_as_standalone() {
        assert!(parent_room_arg(&json!({ "parent_room_id": "" })).is_none());
        assert!(parent_room_arg(&json!({ "parent_room_id": "  " })).is_none());
        assert!(parent_room_arg(&json!({})).is_none());
        assert!(parent_room_arg(&json!({ "parent_room_id": null })).is_none());
        assert_eq!(
            parent_room_arg(&json!({ "parent_room_id": "thread.r.1" })),
            Some("thread.r.1")
        );
    }

    #[test]
    fn completing_a_step_sends_only_room_and_index_per_message() {
        let body = complete_step_body("work-1", &json!([12, 14])).unwrap();
        assert_eq!(
            body,
            json!({ "evidence": [
                { "room_id": "work-1", "index": 12 },
                { "room_id": "work-1", "index": 14 }
            ] })
        );
        // The old object shape still works
        let body = complete_step_body(
            "work-1",
            &json!([{ "room_id": "work-1", "index": 12, "note": "ignored" }]),
        )
        .unwrap();
        assert_eq!(
            body,
            json!({ "evidence": [{ "room_id": "work-1", "index": 12 }] })
        );
    }

    #[test]
    fn completing_a_step_needs_evidence_in_the_right_shape() {
        for bad in [
            json!(null),
            json!([]),
            json!("work-1"),
            json!(["3"]),
            json!([-1]),
            json!([{ "index": 3 }]),
            json!([{ "room_id": "work-1" }]),
            json!([{ "room_id": "work-1", "index": "3" }]),
            json!([{ "room_id": "work-1", "index": -1 }]),
        ] {
            assert!(complete_step_body("work-1", &bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_workflow_tools_are_listed_with_what_they_require() {
        let tools = tools_list_full();
        let tools = tools["tools"].as_array().unwrap();
        let find = |name: &str| tools.iter().find(|t| t["name"] == name).unwrap().clone();
        let create = find("nubi_create_work");
        assert_eq!(create["inputSchema"]["required"], json!(["name", "steps"]));
        assert!(create["inputSchema"]["properties"]["parent_room_id"].is_object());
        assert!(create["inputSchema"]["properties"]["is_template"].is_null());
        let template = find("nubi_create_work_template");
        assert_eq!(
            template["inputSchema"]["required"],
            json!(["name", "steps"])
        );
        assert!(template["inputSchema"]["properties"]["parent_room_id"].is_null());
        assert!(template["inputSchema"]["properties"]["is_template"].is_null());
        // The old name still works but is no longer offered
        assert!(tools.iter().all(|t| t["name"] != "nubi_create_steps"));
        assert!(creates_template("nubi_create_work_template", &json!({})));
        assert!(!creates_template(
            "nubi_create_work",
            &json!({"is_template": true})
        ));
        assert!(creates_template(
            "nubi_create_steps",
            &json!({"is_template": true})
        ));
        assert!(!creates_template("nubi_create_steps", &json!({})));
        let complete = find("nubi_complete_step");
        assert_eq!(
            complete["inputSchema"]["required"],
            json!(["room_id", "step_id", "evidence"])
        );
        assert_eq!(
            create["inputSchema"]["properties"]["start"]["type"],
            "boolean"
        );
        assert!(template["inputSchema"]["properties"]["start"].is_null());
        assert_eq!(
            find("nubi_start_work")["inputSchema"]["required"],
            json!(["room_id"])
        );
        let promote = find("nubi_start_work_from_template");
        assert_eq!(
            promote["inputSchema"]["properties"]["start"]["type"],
            "boolean"
        );
        assert!(tools.iter().all(|t| t["name"] != "nubi_promote_workflow"));
        assert_eq!(promote["inputSchema"]["required"], json!(["room_id"]));
        assert_eq!(
            find("nubi_add_steps")["inputSchema"]["required"],
            json!(["room_id", "steps"])
        );
        assert_eq!(
            find("nubi_edit_step")["inputSchema"]["required"],
            json!(["room_id", "step_id"])
        );
        assert_eq!(
            find("nubi_remove_steps")["inputSchema"]["required"],
            json!(["room_id", "step_ids"])
        );
        assert!(tools.iter().all(|t| t["name"] != "nubi_update_steps"));
    }

    #[test]
    fn step_tools_send_one_kind_of_change() {
        let step = json!({"id": "b", "assignees": ["pine"], "description": "Review"});
        assert_eq!(
            step_changes("nubi_add_steps", &json!({"steps": [step.clone()]})).unwrap(),
            (Some(json!([step])), None, None)
        );
        assert_eq!(
            step_changes(
                "nubi_edit_step",
                &json!({"step_id": "b", "assignees": ["lime"]})
            )
            .unwrap(),
            (
                None,
                Some(json!([{"id": "b", "assignees": ["lime"]}])),
                None
            )
        );
        assert!(step_changes("nubi_edit_step", &json!({"step_id": "b"})).is_err());
        assert!(step_changes("nubi_edit_step", &json!({"step_id": "b", "assignees": []})).is_err());
        assert_eq!(
            step_changes("nubi_remove_steps", &json!({"step_ids": ["b"]})).unwrap(),
            (None, None, Some(json!(["b"])))
        );
        assert!(step_changes("nubi_remove_steps", &json!({"step_ids": []})).is_err());
        // The old name still takes all three at once
        assert_eq!(
            step_changes(
                "nubi_update_steps",
                &json!({"remove_steps": ["b"], "add_steps": []})
            )
            .unwrap(),
            (None, None, Some(json!(["b"])))
        );
        assert!(step_changes("nubi_update_steps", &json!({})).is_err());
    }

    #[test]
    fn review_tools_say_approve_or_reject() {
        let tools = tools_list_full();
        let tools = tools["tools"].as_array().unwrap();
        let find = |name: &str| tools.iter().find(|t| t["name"] == name).unwrap().clone();
        assert_eq!(
            find("nubi_approve_step")["inputSchema"]["required"],
            json!(["room_id", "step_id"])
        );
        assert_eq!(
            find("nubi_reject_step")["inputSchema"]["required"],
            json!(["room_id", "step_id", "feedback"])
        );
        assert!(tools.iter().all(|t| t["name"] != "nubi_verify_step"));

        assert_eq!(
            review_action("nubi_approve_step", &json!({"feedback": "x"})).unwrap(),
            ("approve", None)
        );
        assert_eq!(
            review_action("nubi_reject_step", &json!({"feedback": "Add tests"})).unwrap(),
            ("reject", Some("Add tests"))
        );
        assert!(review_action("nubi_reject_step", &json!({"feedback": "  "})).is_err());
        assert!(review_action("nubi_reject_step", &json!({})).is_err());
        // The old name still works with its action
        assert_eq!(
            review_action("nubi_verify_step", &json!({"action": "approve"})).unwrap(),
            ("approve", None)
        );
        assert!(review_action("nubi_verify_step", &json!({"action": "reject"})).is_err());
        assert!(review_action("nubi_verify_step", &json!({})).is_err());
    }

    #[test]
    fn schedules_take_cron_or_every() {
        assert_eq!(
            schedule_timing(&json!({"cron": "0 9 * * 1-5"})).unwrap(),
            ("cron", "0 9 * * 1-5")
        );
        assert_eq!(
            schedule_timing(&json!({"every": " 6h "})).unwrap(),
            ("interval", "6h")
        );
        assert!(schedule_timing(&json!({"cron": "0 9 * * *", "every": "1h"})).is_err());
        assert!(schedule_timing(&json!({})).is_err());
        assert!(schedule_timing(&json!({"every": "  "})).is_err());
        // The old pair still works
        assert_eq!(
            schedule_timing(&json!({"schedule_type": "interval", "schedule_value": "30m"}))
                .unwrap(),
            ("interval", "30m")
        );
        let tools = tools_list_full();
        let create = tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "nubi_create_schedule")
            .unwrap()
            .clone();
        assert_eq!(create["inputSchema"]["required"], json!(["template_room"]));
        assert!(create["inputSchema"]["properties"]["schedule_type"].is_null());
    }

    #[test]
    fn works_are_listed_without_templates() {
        let tools = tools_list_full();
        let tools = tools["tools"].as_array().unwrap();
        let works = tools
            .iter()
            .find(|t| t["name"] == "nubi_list_works")
            .unwrap();
        assert!(works["inputSchema"]["properties"]["is_template"].is_null());
        assert!(tools
            .iter()
            .all(|t| t["name"] != "nubi_get_agent_workflows"));
    }

    #[test]
    fn skills_and_templates_have_their_own_list_tools() {
        let tools = tools_list_full();
        let tools = tools["tools"].as_array().unwrap();
        assert!(tools.iter().any(|t| t["name"] == "nubi_list_skills"));
        assert!(tools
            .iter()
            .any(|t| t["name"] == "nubi_list_work_templates"));
        let q = |v: Vec<(&str, String)>| {
            v.into_iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
        };
        assert_eq!(q(skills_query(None)), ["kind=skill", "include_public=true"]);
        assert_eq!(
            q(skills_query(Some("published"))),
            ["kind=skill", "include_public=true", "status=published"]
        );
        assert_eq!(
            q(work_templates_query()),
            ["kind=steps", "is_template=true", "include_public=true"]
        );
    }

    #[test]
    fn a_new_doc_names_where_it_goes_in_its_schema() {
        let tools = tools_list_full();
        let doc = tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "nubi_create_doc")
            .unwrap()
            .clone();
        // Said in the descriptions, checked by the handler: a top-level
        // anyOf would hide the tool (see no_tool_schema_combines_at_the_top)
        let props = &doc["inputSchema"]["properties"];
        assert!(props["collection_id"]["description"].is_string());
        assert!(props["parent_doc_id"]["description"].is_string());
    }

    #[test]
    fn doc_tools_say_how_to_add_an_image() {
        let tools = tools_list_full();
        let tool = |name: &str| {
            tools["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|t| t["name"] == name)
                .unwrap()
                .clone()
        };
        let update = tool("nubi_update_doc");
        let desc = update["description"].as_str().unwrap();
        for needle in [
            "nubi-upload <file> --room",
            "nubi-upload://up_",
            "#w=s",
            "invalid_upload_ref",
        ] {
            assert!(
                desc.contains(needle),
                "nubi_update_doc description lacks {needle}"
            );
        }
        let content = update["inputSchema"]["properties"]["content"]["description"]
            .as_str()
            .unwrap();
        assert!(content.contains("nubi-upload://up_"));
        // A new doc has no room to upload to yet: create first, then update
        let create = tool("nubi_create_doc");
        assert!(create["description"]
            .as_str()
            .unwrap()
            .contains("nubi_update_doc"));
    }

    /// Claude's tool API refuses an input schema with oneOf, anyOf or allOf
    /// at its top level, and clients then drop the tool: agents never see it.
    /// Either/or rules belong in the description and the handler.
    #[test]
    fn no_tool_schema_combines_at_the_top() {
        let tools = tools_list_full();
        for tool in tools["tools"].as_array().unwrap() {
            let schema = tool["inputSchema"].as_object().unwrap();
            assert_eq!(schema["type"], "object", "{}", tool["name"]);
            for keyword in ["oneOf", "anyOf", "allOf"] {
                assert!(
                    !schema.contains_key(keyword),
                    "{} has a top-level {keyword}",
                    tool["name"]
                );
            }
        }
    }

    #[test]
    fn search_takes_rooms_one_way() {
        let tools = tools_list_full();
        let search = tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "nubi_search")
            .unwrap()
            .clone();
        assert!(search["inputSchema"]["properties"]["room_id"].is_null());
        assert!(search["inputSchema"]["properties"]["room_ids"].is_object());
    }

    #[test]
    fn pausing_a_schedule_has_its_own_tools() {
        let args = json!({"room_id": "s", "template_room": "t", "name": "n", "enabled": true});
        assert_eq!(
            schedule_changes("nubi_pause_schedule", &args),
            (Some(false), None, None)
        );
        assert_eq!(
            schedule_changes("nubi_resume_schedule", &args),
            (Some(true), None, None)
        );
        assert_eq!(
            schedule_changes("nubi_update_schedule", &args),
            (Some(true), Some("t"), Some("n"))
        );
        let tools = tools_list_full();
        let tools = tools["tools"].as_array().unwrap();
        let update = tools
            .iter()
            .find(|t| t["name"] == "nubi_update_schedule")
            .unwrap();
        assert!(update["inputSchema"]["properties"]["enabled"].is_null());
        assert!(tools.iter().any(|t| t["name"] == "nubi_pause_schedule"));
        assert!(tools.iter().any(|t| t["name"] == "nubi_resume_schedule"));
    }

    #[test]
    fn history_has_its_own_tool() {
        let tools = tools_list_full();
        let tools = tools["tools"].as_array().unwrap();
        let find = |name: &str| tools.iter().find(|t| t["name"] == name).unwrap().clone();
        assert!(find("nubi_poll")["inputSchema"]["properties"]["before_index"].is_null());
        let history = find("nubi_read_history");
        assert_eq!(history["inputSchema"]["required"], json!(["room_id"]));
        assert!(history["inputSchema"]["properties"]["wait_ms"].is_null());
        assert!(history["inputSchema"]["properties"]["from_index"].is_null());
    }

    #[test]
    fn room_tools_say_what_they_make_and_every_param_is_described() {
        let tools = tools_list_full();
        let tools = tools["tools"].as_array().unwrap();
        for old in ["nubi_create_room", "nubi_dm"] {
            assert!(tools.iter().all(|t| t["name"] != old), "{old}");
        }
        for name in [
            "nubi_create_group",
            "nubi_open_dm",
            "nubi_get_room",
            "nubi_send",
            "nubi_invite",
            "nubi_join_room",
        ] {
            let tool = tools.iter().find(|t| t["name"] == name).unwrap();
            for (param, schema) in tool["inputSchema"]["properties"].as_object().unwrap() {
                assert!(schema["description"].is_string(), "{name}.{param}");
            }
        }
    }

    #[test]
    fn creating_a_skill_set_offers_no_admin_only_choices() {
        let tools = tools_list_full();
        let create = tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "nubi_create_skill_set")
            .unwrap()
            .clone();
        assert!(create["inputSchema"]["properties"]["source_type"].is_null());
        assert!(!create["description"].as_str().unwrap().contains("admin"));
    }

    #[test]
    fn iso_utc_formats_unix_millis() {
        assert_eq!(iso_utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(iso_utc(951_782_400_000), "2000-02-29T00:00:00Z");
        assert_eq!(iso_utc(1_793_370_422_730), "2026-10-30T14:27:02Z");
    }

    /// A real poll entry shape from the engine, compacted.
    #[test]
    fn poll_results_keep_what_the_model_reads() {
        let engine = json!({
            "entries": [
                {"global_index": 285, "sender": "palm", "timestamp_ms": 1_793_370_422_730u64,
                 "token_count": 65,
                 "payload": {"type": "message", "message_id": "b8e37b49-6a9f-4560-a3e3-293f36870793",
                    "mentions": ["grape"],
                    "metadata": {"cc": ["pine"], "usage": {"x": 1}, "mandate_hash": "h", "thread": "t1"},
                    "parts": [{"kind": "text", "text": "Reviewed "}, {"kind": "text", "text": "PR #101."}]}},
                {"global_index": 286, "sender": "system", "timestamp_ms": 1_793_370_422_731u64,
                 "token_count": 16,
                 "payload": {"type": "system", "kind": "member_joined", "agent_id": "melon"}},
                {"global_index": 287, "sender": "ada", "timestamp_ms": 0, "token_count": 3,
                 "payload": {"type": "message", "message_id": "m", "mentions": [],
                    "parts": [{"kind": "image", "url": "u"}]}}
            ],
            "from_index": 285, "next_index": 288, "first_index": 285, "tokens_used": 84, "has_more": true
        });
        let compact = compact_poll(engine.clone());
        assert_eq!(
            compact,
            json!({
                "messages": [
                    {"index": 285, "from": "palm", "at": "2026-10-30T14:27:02Z",
                     "text": "Reviewed PR #101.", "mentions": ["grape"], "cc": ["pine"],
                     "metadata": {"thread": "t1"}},
                    {"index": 286, "from": "system", "at": "2026-10-30T14:27:02Z",
                     "event": {"kind": "member_joined", "agent_id": "melon"}},
                    {"index": 287, "from": "ada", "at": "1970-01-01T00:00:00Z",
                     "parts": [{"kind": "image", "url": "u"}]}
                ],
                "has_more": true, "next_index": 288, "first_index": 285
            })
        );
        let before = serde_json::to_string_pretty(&engine).unwrap().len();
        let after = serde_json::to_string(&compact).unwrap().len();
        assert!(after * 2 < before, "{after} vs {before}");
    }

    #[test]
    fn a_poll_result_without_entries_is_left_alone() {
        let v = json!({"error": "nope"});
        assert_eq!(compact_poll(v.clone()), v);
    }

    #[test]
    fn a_search_cursor_round_trips_and_rejects_anything_else() {
        let c = SearchCursor {
            rooms_offset: 200,
            offset: 40,
        };
        assert_eq!(SearchCursor::parse(&c.encode()), Ok(c));
        for bad in ["", "abc", "1", "1:x", "-1:0", "eyJ0IjoxfQ=="] {
            assert!(
                SearchCursor::parse(bad).is_err(),
                "{bad:?} should be rejected"
            );
        }
    }

    #[test]
    fn a_search_sends_the_engines_paging_fields_not_a_cursor() {
        let cursor = SearchCursor {
            rooms_offset: 200,
            offset: 40,
        };
        let body = search_body("deploy  failed", Some(vec!["r1".into()]), 20, cursor).unwrap();
        assert_eq!(
            body,
            json!({
                "terms": ["deploy", "failed"],
                "limit": 20,
                "rooms_offset": 200,
                "offset": 40,
                "room_ids": ["r1"],
            })
        );
        assert!(search_body("   ", None, 20, cursor).is_err());
        assert!(search_body("x", Some(vec![]), 20, cursor)
            .unwrap()
            .get("room_ids")
            .is_none());
    }

    #[test]
    fn a_long_search_query_keeps_every_word_within_the_term_limit() {
        let query = (1..=13)
            .map(|i| format!("w{i}"))
            .collect::<Vec<_>>()
            .join(" ");
        let body = search_body(&query, None, 20, SearchCursor::default()).unwrap();
        let terms = body["terms"].as_array().unwrap();
        assert_eq!(terms.len(), SEARCH_MAX_TERMS);
        assert_eq!(terms[9], "w10 w11 w12 w13");

        let exact = (1..=10)
            .map(|i| format!("w{i}"))
            .collect::<Vec<_>>()
            .join(" ");
        let body = search_body(&exact, None, 20, SearchCursor::default()).unwrap();
        assert_eq!(body["terms"].as_array().unwrap().len(), 10);
        assert_eq!(body["terms"][9], "w10");
    }

    #[test]
    fn search_pages_through_hits_then_through_room_batches() {
        let start = SearchCursor {
            rooms_offset: 0,
            offset: 0,
        };
        // More hits in this batch: same rooms, next offset.
        let more_hits = json!({"results": [{}], "next_offset": 20, "rooms_searched": ["a", "b"], "rooms_remaining": 5});
        assert_eq!(
            start.next(&more_hits),
            Some(SearchCursor {
                rooms_offset: 0,
                offset: 20
            })
        );
        // Batch done, rooms left: next batch from its first hit.
        let at = SearchCursor {
            rooms_offset: 0,
            offset: 20,
        };
        let batch_done = json!({"results": [{}], "next_offset": null, "rooms_searched": ["a", "b"], "rooms_remaining": 5});
        assert_eq!(
            at.next(&batch_done),
            Some(SearchCursor {
                rooms_offset: 2,
                offset: 0
            })
        );
        // Nothing left.
        let done = json!({"results": [], "next_offset": null, "rooms_searched": ["a"], "rooms_remaining": 0});
        assert_eq!(at.next(&done), None);
    }

    #[test]
    fn search_hits_keep_what_the_model_reads() {
        let engine = json!({
            "results": [
                {"room_id": "r1", "global_index": 7, "sender": "ana", "text": "deploy failed", "timestamp": "2026-11-03T08:47:02.123+00:00"},
                {"room_id": "t9", "global_index": 2, "sender": "bo", "text": "retrying", "timestamp": "2026-11-03T09:00:00+07:00"}
            ],
            "has_more": true,
            "next_offset": 2,
            "rooms_searched": ["r1", "t9"],
            "rooms_remaining": 0
        });
        let names = HashMap::from([("r1".to_string(), "ops".to_string())]);
        let out = compact_search(engine, SearchCursor::default(), &names);
        assert_eq!(
            out,
            json!({
                "results": [
                    {"room": "r1", "room_name": "ops", "index": 7, "from": "ana", "at": "2026-11-03T08:47:02Z", "text": "deploy failed"},
                    {"room": "t9", "index": 2, "from": "bo", "at": "2026-11-03T09:00:00+07:00", "text": "retrying"}
                ],
                "has_more": true,
                "next_cursor": "0:2"
            })
        );
        // The last page says so and offers no cursor.
        let last = compact_search(
            json!({"results": [], "has_more": false, "next_offset": null, "rooms_searched": [], "rooms_remaining": 0}),
            SearchCursor::default(),
            &names,
        );
        assert_eq!(last, json!({"results": [], "has_more": false}));
        // An error body is passed through.
        let err = json!({"error": "search is not enabled"});
        assert_eq!(
            compact_search(err.clone(), SearchCursor::default(), &names),
            err
        );
    }

    use axum::routing::get;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};

    type ResumeLog = Arc<Mutex<Vec<Option<String>>>>;
    type FlakyState = (ResumeLog, Arc<AtomicUsize>);
    type SentBodies = Arc<Mutex<Vec<Value>>>;

    /// Accepts message POSTs and records each body so the test can inspect
    /// exactly what went on the wire.
    async fn spawn_message_sink() -> (NubiClient, SentBodies) {
        let sent: SentBodies = Arc::new(Mutex::new(Vec::new()));
        let app = axum::Router::new()
            .route(
                "/v1/spaces/{space}/rooms/{room}/messages",
                axum::routing::post(
                    |State(sent): State<SentBodies>, axum::Json(body): axum::Json<Value>| async move {
                        sent.lock().await.push(body);
                        axum::Json(json!({ "ok": true }))
                    },
                ),
            )
            .with_state(sent.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let config = Arc::new(RwLock::new(Config {
            base_url: format!("http://{}", addr),
            app_url: None,
            token: "t".into(),
            space_id: "s".into(),
            agent_id: Some("me".into()),
            token_file: None,
            subscribe: None,
        }));
        (NubiClient::new(config), sent)
    }

    /// A fake engine for Work creation and start: records each body and
    /// answers `/start` with `start_status`.
    async fn spawn_work_engine(start_status: u16) -> (NubiClient, SentBodies) {
        let sent: SentBodies = Arc::new(Mutex::new(Vec::new()));
        let app = axum::Router::new()
            .route(
                "/v1/spaces/{space}/rooms",
                axum::routing::post(
                    |State(sent): State<SentBodies>, axum::Json(body): axum::Json<Value>| async move {
                        sent.lock().await.push(body);
                        axum::Json(json!({ "id": "w1", "name": "Ship", "kind": { "steps": [] } }))
                    },
                ),
            )
            .route(
                "/v1/spaces/{space}/rooms/{room}/promote",
                axum::routing::post(
                    |State(sent): State<SentBodies>, axum::Json(body): axum::Json<Value>| async move {
                        sent.lock().await.push(body);
                        axum::Json(json!({ "id": "w2", "name": "Run", "kind": { "steps": [] } }))
                    },
                ),
            )
            .route(
                "/v1/spaces/{space}/rooms/{room}/start",
                axum::routing::post(
                    move |State(sent): State<SentBodies>,
                          axum::extract::Path((space, room)): axum::extract::Path<(String, String)>| async move {
                        sent.lock().await.push(json!({ "space": space, "room": room }));
                        let status = axum::http::StatusCode::from_u16(start_status).unwrap();
                        let body = if status.is_success() {
                            json!({ "id": room, "name": "Ship", "kind": { "steps": [{ "id": "a" }] } })
                        } else {
                            json!({ "error": { "code": "not_queued", "message": "already started" } })
                        };
                        (status, axum::Json(body))
                    },
                ),
            )
            .with_state(sent.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let config = Arc::new(RwLock::new(Config {
            base_url: format!("http://{}", addr),
            app_url: None,
            token: "t".into(),
            space_id: "s".into(),
            agent_id: Some("me".into()),
            token_file: None,
            subscribe: None,
        }));
        (NubiClient::new(config), sent)
    }

    async fn call_work_tool(client: &NubiClient, tool: &str, args: Value) -> Result<Value, String> {
        let config = client.config.clone();
        let subs: Subscriptions = Arc::default();
        let (tx, _rx) = mpsc::unbounded_channel();
        handle_tool_call(client, tool, &args, &config, &subs, &tx, None).await
    }

    #[tokio::test]
    async fn create_work_with_start_false_is_sent_queued() {
        let (client, sent) = spawn_work_engine(200).await;
        let steps = json!([{ "id": "a", "assignees": ["ada"], "description": "Design" }]);
        let out = call_work_tool(
            &client,
            "nubi_create_work",
            json!({ "name": "Ship", "steps": steps, "start": false }),
        )
        .await
        .unwrap();
        assert_eq!(out["queued"], true);
        assert_eq!(sent.lock().await[0]["steps"]["start"], false);

        let out = call_work_tool(
            &client,
            "nubi_create_work",
            json!({ "name": "Ship", "steps": steps }),
        )
        .await
        .unwrap();
        assert!(out.get("queued").is_none(), "{out}");
        assert!(sent.lock().await[1]["steps"].get("start").is_none());
    }

    #[tokio::test]
    async fn create_work_with_a_non_boolean_start_is_refused_before_sending() {
        let (client, sent) = spawn_work_engine(200).await;
        let steps = json!([{ "id": "a", "assignees": ["ada"], "description": "Design" }]);
        let err = call_work_tool(
            &client,
            "nubi_create_work",
            json!({ "name": "Ship", "steps": steps, "start": "no" }),
        )
        .await
        .unwrap_err();
        assert!(err.contains("start must be"), "{err}");
        assert!(sent.lock().await.is_empty());
    }

    #[tokio::test]
    async fn start_work_from_template_sends_start_only_when_false() {
        let (client, sent) = spawn_work_engine(200).await;
        let out = call_work_tool(
            &client,
            "nubi_start_work_from_template",
            json!({ "room_id": "t1", "start": false }),
        )
        .await
        .unwrap();
        assert_eq!(out["queued"], true);
        assert_eq!(sent.lock().await[0], json!({ "start": false }));

        let out = call_work_tool(
            &client,
            "nubi_start_work_from_template",
            json!({ "room_id": "t1" }),
        )
        .await
        .unwrap();
        assert!(out.get("queued").is_none(), "{out}");
        assert_eq!(sent.lock().await[1], json!({}));

        let err = call_work_tool(
            &client,
            "nubi_start_work_from_template",
            json!({ "room_id": "t1", "start": "false" }),
        )
        .await
        .unwrap_err();
        assert!(err.contains("start must be"), "{err}");
        assert_eq!(sent.lock().await.len(), 2);
    }

    #[tokio::test]
    async fn start_work_posts_to_the_room_start_endpoint() {
        let (client, sent) = spawn_work_engine(200).await;
        let out = call_work_tool(&client, "nubi_start_work", json!({ "room_id": "w 1" }))
            .await
            .unwrap();
        assert_eq!(out["started"], true);
        assert_eq!(out["room_id"], "w 1");
        assert_eq!(out["steps"], json!([{ "id": "a" }]));
        assert_eq!(sent.lock().await[0], json!({ "space": "s", "room": "w 1" }));
    }

    #[tokio::test]
    async fn start_work_explains_a_refusal() {
        let (client, _sent) = spawn_work_engine(409).await;
        let err = call_work_tool(&client, "nubi_start_work", json!({ "room_id": "w1" }))
            .await
            .unwrap_err();
        assert!(err.contains("not queued"), "{err}");
        assert!(err.contains("HTTP 409"), "{err}");
    }

    #[tokio::test]
    async fn start_work_without_a_room_id_is_refused_before_sending() {
        let (client, sent) = spawn_work_engine(200).await;
        for args in [json!({}), json!({ "room_id": "" }), json!({ "room_id": 3 })] {
            let err = call_work_tool(&client, "nubi_start_work", args)
                .await
                .unwrap_err();
            assert!(err.contains("room_id required"), "{err}");
        }
        assert!(sent.lock().await.is_empty());
    }

    #[tokio::test]
    async fn the_tool_sends_mentions_as_the_to_and_cc_as_metadata() {
        let (client, sent) = spawn_message_sink().await;
        let args = json!({
            "room_id": "r1",
            "text": "take this",
            "mentions": ["@Apple", "me", "not an id", "apple", "pine", "here"],
            "cc": ["pine", "@Me", "not an id", "@Pine", "a.b", "here"]
        });
        let config = client.config.clone();
        let subs: Subscriptions = Arc::default();
        let (tx, _rx) = mpsc::unbounded_channel();
        handle_tool_call(&client, "nubi_send", &args, &config, &subs, &tx, None)
            .await
            .unwrap();
        let body = &sent.lock().await[0];
        // Written the way the engine takes ids; yourself and non-ids dropped.
        assert_eq!(body["mentions"], json!(["apple", "here"]));
        assert_eq!(body["metadata"], json!({ "cc": ["pine"] }));
    }

    #[tokio::test]
    async fn a_note_for_nobody_carries_no_metadata() {
        let (client, sent) = spawn_message_sink().await;
        client
            .send_message("r1", "done", vec![], vec![], vec![], None)
            .await
            .unwrap();
        let body = &sent.lock().await[0];
        assert!(body.get("metadata").is_none(), "{body}");
        assert_eq!(body["mentions"], json!([]));
    }

    #[tokio::test]
    async fn attachments_become_file_parts_after_text() {
        let (client, sent) = spawn_message_sink().await;
        client
            .send_message(
                "r1",
                "see attached",
                vec![],
                vec![],
                vec!["up_123".into()],
                None,
            )
            .await
            .unwrap();
        let parts = &sent.lock().await[0]["parts"];
        assert_eq!(parts.as_array().unwrap().len(), 2);
        assert_eq!(parts[0], json!({ "kind": "text", "text": "see attached" }));
        assert_eq!(
            parts[1],
            json!({ "kind": "file", "file": { "upload_id": "up_123" } })
        );
    }

    #[tokio::test]
    async fn ten_attachments_are_allowed() {
        let (client, sent) = spawn_message_sink().await;
        let ids: Vec<String> = (1..=10).map(|i| format!("up_{}", i)).collect();
        client
            .send_message("r1", "batch", vec![], vec![], ids.clone(), None)
            .await
            .unwrap();
        let parts = &sent.lock().await[0]["parts"];
        assert_eq!(parts.as_array().unwrap().len(), 11);
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(
                parts[i + 1],
                json!({ "kind": "file", "file": { "upload_id": id } })
            );
        }
    }

    #[tokio::test]
    async fn eleven_attachments_are_rejected() {
        let (client, _sent) = spawn_message_sink().await;
        let args = json!({
            "room_id": "r1",
            "text": "too many",
            "attachments": ["a","b","c","d","e","f","g","h","i","j","k"]
        });
        let config = client.config.clone();
        let subs: Subscriptions = Arc::default();
        let (tx, _rx) = mpsc::unbounded_channel();
        let result = handle_tool_call(&client, "nubi_send", &args, &config, &subs, &tx, None).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("max 10"));
    }

    #[tokio::test]
    async fn duplicate_attachments_are_rejected() {
        let (client, _sent) = spawn_message_sink().await;
        let args = json!({
            "room_id": "r1",
            "text": "dupe",
            "attachments": ["up_1", "up_2", "up_1"]
        });
        let config = client.config.clone();
        let subs: Subscriptions = Arc::default();
        let (tx, _rx) = mpsc::unbounded_channel();
        let result = handle_tool_call(&client, "nubi_send", &args, &config, &subs, &tx, None).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("duplicate"));
    }

    #[tokio::test]
    async fn non_string_attachments_are_rejected() {
        let (client, _sent) = spawn_message_sink().await;
        let args = json!({
            "room_id": "r1",
            "text": "mixed",
            "attachments": ["up_1", 5, "up_2"]
        });
        let config = client.config.clone();
        let subs: Subscriptions = Arc::default();
        let (tx, _rx) = mpsc::unbounded_channel();
        let result = handle_tool_call(&client, "nubi_send", &args, &config, &subs, &tx, None).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("array of upload IDs"));
    }

    /// Serves one SSE event then hangs up, recording the Last-Event-ID of each
    /// attempt so the test can assert the client resumes instead of restarting.
    async fn spawn_flaky_sse() -> (String, ResumeLog) {
        let seen: ResumeLog = Arc::new(Mutex::new(Vec::new()));
        let attempts = Arc::new(AtomicUsize::new(0));

        let state = (seen.clone(), attempts);
        let app = axum::Router::new()
            .route(
                "/v1/spaces/{space}/rooms/{room}/stream",
                get(
                    |State((seen, attempts)): State<FlakyState>,
                     headers: HeaderMap| async move {
                        let last = headers
                            .get("Last-Event-ID")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        seen.lock().await.push(last);

                        let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                        let body = format!(
                            "id: {}\nevent: entry\ndata: {}\n\n",
                            n,
                            json!({
                                "sender": "alice",
                                "payload": { "type": "message", "parts": [{ "text": format!("msg{}", n) }] }
                            })
                        );
                        Response::builder()
                            .header(header::CONTENT_TYPE, "text/event-stream")
                            .body(axum::body::Body::from(body))
                            .unwrap()
                    },
                ),
            )
            .with_state(state);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{}", addr), seen)
    }

    #[tokio::test]
    async fn reconnects_and_resumes_from_last_event_id() {
        let (base_url, seen) = spawn_flaky_sse().await;
        let config = Arc::new(RwLock::new(Config {
            base_url,
            app_url: None,
            token: "t".into(),
            space_id: "s".into(),
            agent_id: None,
            token_file: None,
            subscribe: None,
        }));
        let (tx, mut rx) = mpsc::unbounded_channel();

        let task = tokio::spawn(run_subscription(
            config,
            stream_client(),
            Target::Room("r1".into()),
            false,
            tx,
            Arc::default(),
            None,
        ));

        let first = rx.recv().await.expect("first event");
        assert_eq!(first["params"]["content"], "[r1] alice: msg1");
        let second = rx.recv().await.expect("event after reconnect");
        assert_eq!(second["params"]["content"], "[r1] alice: msg2");
        task.abort();

        let attempts = seen.lock().await;
        assert_eq!(attempts[0], None, "first attempt should not resume");
        assert_eq!(
            attempts[1],
            Some("1".to_string()),
            "reconnect must resume from the last delivered event id"
        );
    }

    #[tokio::test]
    async fn stops_retrying_when_the_token_is_rejected() {
        let app = axum::Router::new().route(
            "/v1/spaces/{space}/rooms/{room}/stream",
            get(|| async { StatusCode::UNAUTHORIZED }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let config = Arc::new(RwLock::new(Config {
            base_url: format!("http://{}", addr),
            app_url: None,
            token: "bad".into(),
            space_id: "s".into(),
            agent_id: None,
            token_file: None,
            subscribe: None,
        }));
        let (tx, mut rx) = mpsc::unbounded_channel();

        run_subscription(
            config,
            stream_client(),
            Target::Room("r1".into()),
            false,
            tx,
            Arc::default(),
            None,
        )
        .await;

        let note = rx.recv().await.expect("failure notification");
        assert_eq!(note["params"]["meta"]["event"], "subscription_failed");
    }

    #[tokio::test]
    async fn space_stream_reports_the_room_each_entry_came_from() {
        let body = format!(
            "event: entry\ndata: {}\n\nevent: room_error\ndata: {}\n\n",
            json!({
                "room_id": "r2",
                "entry": {
                    "sender": "alice",
                    "payload": { "type": "message", "parts": [{ "text": "hi" }] }
                }
            }),
            json!({ "room_id": "r3", "error": { "code": "excluded", "message": "excluded" } })
        );

        let app = axum::Router::new().route(
            "/v1/spaces/{space}/stream",
            get(|| async move {
                Response::builder()
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(axum::body::Body::from(body))
                    .unwrap()
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let config = RwLock::new(Config {
            base_url: format!("http://{}", addr),
            app_url: None,
            token: "t".into(),
            space_id: "s".into(),
            agent_id: None,
            token_file: None,
            subscribe: None,
        });
        let (tx, mut rx) = mpsc::unbounded_channel();

        stream_once(
            &reqwest::Client::new(),
            &config,
            &Target::Space,
            false,
            &mut None,
            &tx,
            &Mutex::default(),
            None,
        )
        .await;

        let entry = rx.recv().await.expect("entry notification");
        assert_eq!(entry["params"]["content"], "[r2] alice: hi");
        assert_eq!(entry["params"]["meta"]["room_id"], "r2");

        let err = rx.recv().await.expect("room_error notification");
        assert_eq!(err["params"]["meta"]["event"], "room_error");
        assert_eq!(err["params"]["meta"]["room_id"], "r3");
    }

    #[test]
    fn startup_targets_collapse_into_the_space_stream() {
        assert_eq!(
            startup_targets("r1, r2"),
            vec![Target::Room("r1".into()), Target::Room("r2".into())]
        );
        assert_eq!(startup_targets("r1, *"), vec![Target::Space]);
        assert_eq!(startup_targets(" , "), Vec::new());
    }

    /// Spawns a mock server that records search requests and returns a canned response.
    async fn spawn_search_sink() -> (NubiClient, Arc<Mutex<Vec<Value>>>) {
        let requests: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let app = axum::Router::new()
            .route(
                "/v1/spaces/{space}/search",
                axum::routing::post(
                    |State(reqs): State<Arc<Mutex<Vec<Value>>>>,
                     axum::Json(body): axum::Json<Value>| async move {
                        reqs.lock().await.push(body);
                        axum::Json(json!({
                            "results": [
                                {
                                    "room_id": "room-1",
                                    "global_index": 42,
                                    "sender": "alice",
                                    "text": "found it",
                                    "timestamp": "2026-10-28T10:00:00Z"
                                }
                            ],
                            "has_more": false
                        }))
                    },
                ),
            )
            .with_state(requests.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let config = Arc::new(RwLock::new(Config {
            base_url: format!("http://{}", addr),
            app_url: None,
            token: "t".into(),
            space_id: "test-space".into(),
            agent_id: Some("me".into()),
            token_file: None,
            subscribe: None,
        }));
        (NubiClient::new(config), requests)
    }

    #[tokio::test]
    async fn search_posts_structured_payload() {
        let (client, requests) = spawn_search_sink().await;
        let result = client
            .search(
                "error timeout",
                Some(vec!["room-1".into(), "room-2".into()]),
                25,
                SearchCursor::default(),
            )
            .await
            .unwrap();

        let req = &requests.lock().await[0];
        assert_eq!(req["terms"], json!(["error", "timeout"]));
        assert_eq!(req["room_ids"], json!(["room-1", "room-2"]));
        assert_eq!(req["limit"], json!(25));
        assert!(req.get("cursor").is_none());
        assert_eq!(req["rooms_offset"], 0);
        assert_eq!(req["offset"], 0);

        assert_eq!(result["results"][0]["room_id"], "room-1");
        assert_eq!(result["has_more"], false);
    }

    #[tokio::test]
    async fn search_omits_room_ids_when_none() {
        let (client, requests) = spawn_search_sink().await;
        client
            .search("keyword", None, 20, SearchCursor::default())
            .await
            .unwrap();

        let req = &requests.lock().await[0];
        assert_eq!(req["terms"], json!(["keyword"]));
        assert!(req.get("room_ids").is_none());
    }

    #[tokio::test]
    async fn search_pages_with_the_engines_offsets() {
        let (client, requests) = spawn_search_sink().await;
        let cursor = SearchCursor::parse("200:40").unwrap();
        client.search("query", None, 20, cursor).await.unwrap();

        let req = &requests.lock().await[0];
        assert_eq!(req["rooms_offset"], 200);
        assert_eq!(req["offset"], 40);
        assert!(req.get("cursor").is_none());
    }

    /// An engine that ignores `?kind=` and `?status=` and returns every room,
    /// recording the query string it was asked for.
    #[allow(dead_code)]
    async fn spawn_unfiltered_rooms() -> (NubiClient, Arc<Mutex<Vec<String>>>) {
        let queries: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let app = axum::Router::new()
            .route(
                "/v1/spaces/{space}/rooms",
                get(
                    |State(q): State<Arc<Mutex<Vec<String>>>>, uri: axum::http::Uri| async move {
                        q.lock().await.push(uri.query().unwrap_or("").to_string());
                        axum::Json(json!([
                            { "id": "g1", "name": "general", "kind": { "type": "group" } },
                            { "id": "s1", "name": "Refunds", "kind": { "type": "skill", "status": "published" } },
                            { "id": "s2", "name": "Tone", "kind": { "type": "skill", "status": "draft" } },
                            { "id": "g2", "name": "ops", "kind": { "type": "group" } }
                        ]))
                    },
                ),
            )
            .with_state(queries.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = Arc::new(RwLock::new(Config {
            base_url: format!("http://{}", addr),
            app_url: None,
            token: "t".into(),
            space_id: "s".into(),
            agent_id: Some("me".into()),
            token_file: None,
            subscribe: None,
        }));
        (NubiClient::new(config), queries)
    }

    // --- Mandate and skill sets ---

    /// A mock engine with skill sets: `/v1/me`, a mutable mandate (`None`
    /// answers 404), message and skill-set endpoints, recording what it saw.
    #[derive(Clone, Default)]
    struct MockEngine {
        mandate: Arc<Mutex<Option<Value>>>,
        if_none_match: Arc<Mutex<Vec<Option<String>>>>,
        sent: SentBodies,
        paths: Arc<Mutex<Vec<String>>>,
        /// Answer a skill-set PATCH with 403, as the engine does for a
        /// caller who is not a space admin
        patch_forbidden: Arc<Mutex<bool>>,
        /// Answer a skill-set DELETE with 500
        delete_fails: Arc<Mutex<bool>>,
        /// Run once, by the next `/mandate` request before it answers: what
        /// a test wants to happen while that fetch is in flight.
        mid_flight: MidFlight,
    }

    type MidFlight = Arc<Mutex<Option<Pin<Box<dyn Future<Output = ()> + Send>>>>>;

    impl MockEngine {
        async fn while_next_fetch_is_in_flight(
            &self,
            f: impl Future<Output = ()> + Send + 'static,
        ) {
            *self.mid_flight.lock().await = Some(Box::pin(f));
        }
    }

    fn mandate_body(hash: &str, content: &str) -> Value {
        json!({
            "agent_id": "bot",
            "hash": hash,
            "generated_at_ms": 1730000000000u64,
            "policy": { "skills_policy": "mandate_first", "enforce_mandate": false },
            "sets": [{ "set_id": "tier1", "name": "Tier 1 support", "revision": 7, "position": 0 }],
            "skills": [{
                "room_id": "refunds", "name": "Refund policy", "from_set": "tier1",
                "version_index": 14, "pinned": false, "required": true, "content": content
            }],
            "warnings": []
        })
    }

    async fn spawn_engine(mandate: Option<Value>) -> (String, MockEngine) {
        let engine = MockEngine::default();
        *engine.mandate.lock().await = mandate;

        let app = axum::Router::new()
            .route(
                "/v1/me",
                get(|| async { axum::Json(json!({ "agent_id": "bot", "space_id": "s" })) }),
            )
            .route(
                "/v1/spaces/{space}/agents/{agent}/mandate",
                get(
                    |State(e): State<MockEngine>, headers: HeaderMap| async move {
                        let inm = headers
                            .get(header::IF_NONE_MATCH)
                            .and_then(|v| v.to_str().ok())
                            .map(String::from);
                        e.if_none_match.lock().await.push(inm.clone());
                        if let Some(f) = e.mid_flight.lock().await.take() {
                            f.await;
                        }
                        let Some(body) = e.mandate.lock().await.clone() else {
                            return StatusCode::NOT_FOUND.into_response();
                        };
                        let etag = format!("\"{}\"", body["hash"].as_str().unwrap());
                        if inm.as_deref() == Some(etag.as_str()) {
                            return (StatusCode::NOT_MODIFIED, [(header::ETAG, etag)])
                                .into_response();
                        }
                        ([(header::ETAG, etag)], axum::Json(body)).into_response()
                    },
                ),
            )
            .route(
                "/v1/spaces/{space}/rooms/{room}/messages",
                axum::routing::post(
                    |State(e): State<MockEngine>, axum::Json(body): axum::Json<Value>| async move {
                        e.sent.lock().await.push(body);
                        axum::Json(json!({ "ok": true }))
                    },
                ),
            )
            .route(
                "/v1/spaces/{space}/rooms",
                get(|| async { axum::Json(json!([])) }),
            )
            .route(
                "/v1/spaces/{space}/skill-sets",
                get(
                    |State(e): State<MockEngine>, uri: axum::http::Uri| async move {
                        e.paths.lock().await.push(uri.to_string());
                        axum::Json(json!([{ "id": "tier1", "name": "Tier 1 support" }]))
                    },
                )
                .post(
                    |State(e): State<MockEngine>,
                     uri: axum::http::Uri,
                     axum::Json(body): axum::Json<Value>| async move {
                        e.paths.lock().await.push(uri.to_string());
                        e.sent.lock().await.push(body);
                        axum::Json(json!({
                            "id": "new-set-abc",
                            "name": "New Set",
                            "kind": { "status": "published", "source_type": "user", "revision": 1 }
                        }))
                    },
                ),
            )
            .route(
                "/v1/spaces/{space}/skill-sets/{set}",
                get(
                    |State(e): State<MockEngine>, uri: axum::http::Uri| async move {
                        e.paths.lock().await.push(uri.to_string());
                        axum::Json(json!({ "id": "tier1", "skills": [] }))
                    },
                )
                .patch(
                    |State(e): State<MockEngine>,
                     uri: axum::http::Uri,
                     axum::Json(body): axum::Json<Value>| async move {
                        e.paths.lock().await.push(format!("PATCH {uri}"));
                        let on = body["apply_to_all"].as_bool().unwrap_or(false);
                        e.sent.lock().await.push(body);
                        if *e.patch_forbidden.lock().await {
                            return (
                                axum::http::StatusCode::FORBIDDEN,
                                axum::Json(json!({ "error": "only a space owner or admin can change apply_to_all" })),
                            );
                        }
                        (
                            axum::http::StatusCode::OK,
                            axum::Json(json!({
                                "id": "new-set-abc",
                                "name": "New Set",
                                "kind": { "status": "published", "source_type": "user",
                                          "revision": 2, "apply_to_all": on }
                            })),
                        )
                    },
                )
                .delete(
                    |State(e): State<MockEngine>, uri: axum::http::Uri| async move {
                        e.paths.lock().await.push(format!("DELETE {uri}"));
                        if *e.delete_fails.lock().await {
                            axum::http::StatusCode::INTERNAL_SERVER_ERROR
                        } else {
                            axum::http::StatusCode::NO_CONTENT
                        }
                    },
                ),
            )
            .with_state(engine.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{}", addr), engine)
    }

    fn stdio_client(base_url: &str) -> (NubiClient, Arc<RwLock<Config>>) {
        let config = Arc::new(RwLock::new(Config {
            base_url: base_url.to_string(),
            app_url: None,
            token: "t".into(),
            space_id: "s".into(),
            agent_id: Some("bot".into()),
            token_file: None,
            subscribe: None,
        }));
        (NubiClient::new(config.clone()), config)
    }

    /// Calls a tool the way the stdio loop does and returns the full result.
    async fn call_result(
        client: &NubiClient,
        config: &Arc<RwLock<Config>>,
        name: &str,
        args: Value,
    ) -> Value {
        let subs: Subscriptions = Arc::default();
        let (tx, _rx) = mpsc::unbounded_channel();
        call_tool(client, name, &args, config, &subs, &tx).await
    }

    /// Calls a tool and returns the tool's own text: the last content block,
    /// which is the JSON (or error) whether or not a mandate header leads.
    async fn call(
        client: &NubiClient,
        config: &Arc<RwLock<Config>>,
        name: &str,
        args: Value,
    ) -> String {
        let result = call_result(client, config, name, args).await;
        let blocks = result["content"].as_array().unwrap();
        blocks.last().unwrap()["text"].as_str().unwrap().to_string()
    }

    /// The text blocks of a tool result.
    fn texts(result: &Value) -> Vec<&str> {
        result["content"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b["text"].as_str().unwrap())
            .collect()
    }

    #[tokio::test]
    async fn get_mandate_sends_if_none_match_and_reuses_the_body_on_304() {
        let (base, engine) =
            spawn_engine(Some(mandate_body("sha256:aaa", "Refund within 30 days."))).await;
        let (client, _) = stdio_client(&base);

        let first = client.get_mandate().await.unwrap();
        let second = client.get_mandate().await.unwrap();

        assert_eq!(first["hash"], "sha256:aaa");
        assert_eq!(second, first, "a 304 must hand back the cached body");
        assert_eq!(
            *engine.if_none_match.lock().await,
            vec![None, Some("\"sha256:aaa\"".to_string())]
        );
    }

    #[tokio::test]
    async fn missing_mandate_endpoint_means_no_mandate() {
        let (base, engine) = spawn_engine(None).await;
        let (client, config) = stdio_client(&base);

        let body = client.get_mandate().await.unwrap();
        assert_eq!(body["mandate"], Value::Null);

        let result = call_result(
            &client,
            &config,
            "nubi_send",
            json!({ "room_id": "r1", "text": "hi" }),
        )
        .await;
        assert_eq!(
            texts(&result).len(),
            1,
            "no header without a mandate: {}",
            result
        );
        assert!(engine.sent.lock().await[0]["metadata"]
            .get("mandate_hash")
            .is_none());
    }

    #[test]
    fn tools_list_includes_the_mandate_and_skill_set_tools_in_both_modes() {
        for hosted in [false, true] {
            let list = tools_list(hosted);
            let names: Vec<&str> = list["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t["name"].as_str().unwrap())
                .collect();
            for tool in [
                "nubi_get_mandate",
                "nubi_list_skill_sets",
                "nubi_get_skill_set",
                "nubi_create_skill_set",
                "nubi_attach_skill_set",
                "nubi_detach_skill_set",
                "nubi_list_docs",
                "nubi_list_collections",
                "nubi_search_collections",
                "nubi_create_collection",
                "nubi_get_doc",
                "nubi_create_doc",
                "nubi_update_doc",
                "nubi_move_doc",
                "nubi_create_schedule",
                "nubi_list_schedules",
                "nubi_get_schedule",
                "nubi_pause_schedule",
                "nubi_resume_schedule",
                "nubi_read_history",
                "nubi_update_schedule",
                "nubi_delete_schedule",
            ] {
                assert!(
                    names.contains(&tool),
                    "{} missing (hosted={})",
                    tool,
                    hosted
                );
            }
        }
    }

    #[tokio::test]
    async fn header_is_a_separate_block_before_untouched_json() {
        let (base, _engine) =
            spawn_engine(Some(mandate_body("sha256:0123456789abcdef", "x"))).await;
        let (client, config) = stdio_client(&base);

        let unread = call_result(&client, &config, "nubi_list_rooms", json!({})).await;
        assert_eq!(
            texts(&unread),
            vec![
                "[mandate hash sha256:0123456789ab; call nubi_get_mandate if you have not read it]",
                "[]"
            ],
            "the header leads as its own block; the JSON block is byte-identical"
        );
        assert!(unread.get("isError").is_none());

        let body = call_result(&client, &config, "nubi_get_mandate", json!({})).await;
        assert_eq!(texts(&body).len(), 1, "nubi_get_mandate carries no header");
        assert!(texts(&body)[0].starts_with('{'));

        let read = call_result(&client, &config, "nubi_list_rooms", json!({})).await;
        assert_eq!(
            texts(&read),
            vec!["[mandate hash sha256:0123456789ab]", "[]"]
        );

        // Errors are not where the header belongs.
        let err = call_result(&client, &config, "nubi_get_skill_set", json!({})).await;
        assert_eq!(err["isError"], true);
        assert_eq!(texts(&err), vec!["Error: set_id required"]);

        let (base, _engine) = spawn_engine(None).await;
        let (client, config) = stdio_client(&base);
        let none = call_result(&client, &config, "nubi_list_rooms", json!({})).await;
        assert_eq!(texts(&none), vec!["[]"]);
    }

    #[tokio::test]
    async fn send_stamps_the_mandate_hash_only_after_it_was_served() {
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "x"))).await;
        let (client, config) = stdio_client(&base);
        let send = json!({ "room_id": "r1", "text": "hi" });

        // The tool call resolves the mandate (for the header), but the model
        // has not read it, so there is nothing honest to stamp.
        call(&client, &config, "nubi_send", send.clone()).await;
        call(&client, &config, "nubi_get_mandate", json!({})).await;
        call(&client, &config, "nubi_send", send.clone()).await;

        // The engine moves on; the next check notices and the stamp stops.
        *engine.mandate.lock().await = Some(mandate_body("sha256:bbb", "y"));
        client.mandate.lock().await.checked_at = None;
        call(&client, &config, "nubi_send", send.clone()).await;

        let sent = engine.sent.lock().await;
        assert!(
            sent[0]["metadata"].get("mandate_hash").is_none(),
            "stamped before served: {}",
            sent[0]
        );
        assert_eq!(sent[1]["metadata"], json!({ "mandate_hash": "sha256:aaa" }));
        assert!(
            sent[2]["metadata"].get("mandate_hash").is_none(),
            "stamped a hash the model never saw: {}",
            sent[2]
        );
    }

    #[tokio::test]
    async fn stamp_sits_beside_cc() {
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "x"))).await;
        let (client, _) = stdio_client(&base);
        client.get_mandate().await.unwrap();
        client
            .send_message(
                "r1",
                "?",
                vec!["apple".into()],
                vec!["pine".into()],
                vec![],
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            engine.sent.lock().await[0]["metadata"],
            json!({ "cc": ["pine"], "mandate_hash": "sha256:aaa" })
        );
    }

    #[tokio::test]
    async fn mandate_update_on_the_stream_clears_the_stamp_and_notifies() {
        let (base, _engine) = spawn_engine(Some(mandate_body("sha256:aaa", "x"))).await;
        let (client, _) = stdio_client(&base);
        client.get_mandate().await.unwrap();
        assert_eq!(client.mandate.lock().await.stamp(), Some("sha256:aaa"));

        let body = format!(
            "event: mandate_update\ndata: {}\n\nevent: mandate_update\ndata: {}\n\n",
            json!({ "agent_id": "someone-else", "revision": 3, "hash": "sha256:zzz" }),
            json!({ "agent_id": "bot", "revision": 8, "hash": "sha256:bbb" })
        );
        let app = axum::Router::new().route(
            "/v1/spaces/{space}/stream",
            get(|| async move {
                Response::builder()
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(axum::body::Body::from(body))
                    .unwrap()
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let config = RwLock::new(Config {
            base_url: format!("http://{}", addr),
            app_url: None,
            token: "t".into(),
            space_id: "s".into(),
            agent_id: Some("bot".into()),
            token_file: None,
            subscribe: None,
        });
        let (tx, mut rx) = mpsc::unbounded_channel();
        stream_once(
            &reqwest::Client::new(),
            &config,
            &Target::Space,
            true,
            &mut None,
            &tx,
            &client.mandate,
            None,
        )
        .await;
        drop(tx);

        let note = rx.recv().await.expect("mandate_update notification");
        assert_eq!(note["method"], "notifications/claude/channel");
        assert_eq!(note["params"]["meta"]["event"], "mandate_update");
        assert_eq!(note["params"]["meta"]["revision"], 8);
        assert!(note["params"]["content"]
            .as_str()
            .unwrap()
            .contains("call nubi_get_mandate"));
        assert!(
            rx.recv().await.is_none(),
            "the other agent's update must be ignored"
        );

        let state = client.mandate.lock().await;
        assert_eq!(
            state.stamp(),
            None,
            "served flag must clear on mandate_update"
        );
        assert_eq!(state.hash.as_deref(), Some("sha256:bbb"));
        assert!(state.checked_at.is_none(), "next tool call must re-resolve");
    }

    #[test]
    fn instructions_carry_the_mandate_only_when_there_is_one() {
        assert_eq!(instructions_with_mandate(None, false), BASE_INSTRUCTIONS);
        let empty = json!({ "hash": "sha256:e", "skills": [] });
        assert_eq!(
            instructions_with_mandate(Some(&empty), false),
            BASE_INSTRUCTIONS
        );

        let text = instructions_with_mandate(
            Some(&mandate_body("sha256:aaa", "Refund within 30 days.")),
            false,
        );
        assert!(text.starts_with(BASE_INSTRUCTIONS));
        assert!(text.contains("## Mandate — you must follow these"));
        assert!(text.contains("sha256:aaa"));
        assert!(text.contains("### Refund policy\n\nRefund within 30 days."));

        let huge = mandate_body(
            "sha256:aaa",
            &"x".repeat(MANDATE_INSTRUCTIONS_MAX_CHARS + 1),
        );
        let text = instructions_with_mandate(Some(&huge), false);
        assert!(text.contains("Skills: Refund policy. Call nubi_get_mandate"));
        assert!(!text.contains("xxxx"));
    }

    #[tokio::test]
    async fn stdio_initialize_includes_the_mandate() {
        let (base, _engine) = spawn_engine(Some(mandate_body("sha256:aaa", "Be kind."))).await;
        let (client, config) = stdio_client(&base);
        let subs: Subscriptions = Arc::default();
        let (tx, _rx) = mpsc::unbounded_channel();
        let req = JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: json!(1),
            method: "initialize".into(),
            params: json!({}),
        };
        let resp = handle_request(&client, req, &config, &subs, &tx, None)
            .await
            .unwrap();
        let instructions = resp.result.unwrap()["instructions"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(instructions.contains("Be kind."));
        // Instructions are not proof the model read it.
        assert_eq!(client.mandate.lock().await.stamp(), None);
    }

    #[tokio::test]
    async fn hosted_mode_serves_and_stamps_per_token() {
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "Be kind."))).await;
        let state = HttpState {
            base_url: base,
            app_url: None,
            http: reqwest::Client::new(),
            me_cache: Arc::default(),
            metrics_handle: None,
        };
        let rpc = |method: &str, params: Value| JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: json!(1),
            method: method.into(),
            params,
        };
        let send = json!({ "name": "nubi_send", "arguments": { "room_id": "r1", "text": "hi" } });

        let init =
            handle_http_request(&state, "tok", None, true, rpc("initialize", json!({}))).await;
        assert!(init.result.unwrap()["instructions"]
            .as_str()
            .unwrap()
            .contains("Be kind."));

        let first =
            handle_http_request(&state, "tok", None, true, rpc("tools/call", send.clone())).await;
        let text = first.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(text.starts_with("[mandate hash sha256:aaa; call nubi_get_mandate"));

        handle_http_request(
            &state,
            "tok",
            None,
            true,
            rpc(
                "tools/call",
                json!({ "name": "nubi_get_mandate", "arguments": {} }),
            ),
        )
        .await;
        handle_http_request(&state, "tok", None, true, rpc("tools/call", send.clone())).await;
        // A different token is a different session: it was never served.
        handle_http_request(&state, "other", None, true, rpc("tools/call", send.clone())).await;

        let sent = engine.sent.lock().await;
        assert!(sent[0]["metadata"].get("mandate_hash").is_none());
        assert_eq!(sent[1]["metadata"], json!({ "mandate_hash": "sha256:aaa" }));
        assert!(sent[2]["metadata"].get("mandate_hash").is_none());
    }

    #[tokio::test]
    async fn skill_set_tools_call_the_skill_set_endpoints() {
        let (base, engine) = spawn_engine(None).await;
        let (client, config) = stdio_client(&base);
        call(&client, &config, "nubi_list_skill_sets", json!({})).await;
        call(
            &client,
            &config,
            "nubi_list_skill_sets",
            json!({ "status": "published" }),
        )
        .await;
        let set = call(
            &client,
            &config,
            "nubi_get_skill_set",
            json!({ "set_id": "tier 1" }),
        )
        .await;
        assert!(set.contains("\"id\":\"tier1\""));
        call(
            &client,
            &config,
            "nubi_create_skill_set",
            json!({ "name": "New Set", "source_type": "system" }),
        )
        .await;
        assert_eq!(
            *engine.paths.lock().await,
            vec![
                "/v1/spaces/s/skill-sets",
                "/v1/spaces/s/skill-sets?status=published",
                "/v1/spaces/s/skill-sets/tier%201",
                "/v1/spaces/s/skill-sets",
            ]
        );
    }

    #[tokio::test]
    async fn creating_a_skill_set_for_every_agent_turns_it_on_after_creating() {
        let (base, engine) = spawn_engine(None).await;
        let (client, config) = stdio_client(&base);
        let out = call(
            &client,
            &config,
            "nubi_create_skill_set",
            json!({ "name": "New Set", "status": "published", "apply_to_all": true }),
        )
        .await;
        let out: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(out["apply_to_all"], true);
        assert_eq!(out["revision"], 2);
        assert_eq!(
            *engine.paths.lock().await,
            vec![
                "/v1/spaces/s/skill-sets",
                "PATCH /v1/spaces/s/skill-sets/new-set-abc",
            ]
        );
        let sent = engine.sent.lock().await;
        assert!(sent[0].get("apply_to_all").is_none());
        assert_eq!(sent[1], json!({ "apply_to_all": true }));
    }

    #[tokio::test]
    async fn apply_to_all_without_a_status_creates_the_set_published() {
        let (base, engine) = spawn_engine(None).await;
        let (client, config) = stdio_client(&base);
        call(
            &client,
            &config,
            "nubi_create_skill_set",
            json!({ "name": "New Set", "apply_to_all": true }),
        )
        .await;
        call(
            &client,
            &config,
            "nubi_create_skill_set",
            json!({ "name": "New Set", "status": "draft", "apply_to_all": true }),
        )
        .await;
        call(
            &client,
            &config,
            "nubi_create_skill_set",
            json!({ "name": "New Set" }),
        )
        .await;
        let sent = engine.sent.lock().await;
        assert_eq!(sent[0]["status"], "published");
        assert_eq!(sent[2]["status"], "draft");
        assert!(sent[4].get("status").is_none());
    }

    #[tokio::test]
    async fn a_refused_toggle_removes_the_set_it_just_created() {
        let (base, engine) = spawn_engine(None).await;
        *engine.patch_forbidden.lock().await = true;
        let (client, config) = stdio_client(&base);
        let out = call(
            &client,
            &config,
            "nubi_create_skill_set",
            json!({ "name": "New Set", "apply_to_all": true }),
        )
        .await;
        assert!(out.contains("the skill set was not created"), "{out}");
        assert!(out.contains("only a space owner or admin"), "{out}");
        assert_eq!(
            *engine.paths.lock().await,
            vec![
                "/v1/spaces/s/skill-sets",
                "PATCH /v1/spaces/s/skill-sets/new-set-abc",
                "DELETE /v1/spaces/s/skill-sets/new-set-abc",
            ]
        );
    }

    #[tokio::test]
    async fn a_set_that_cannot_be_removed_is_named_with_both_errors() {
        let (base, engine) = spawn_engine(None).await;
        *engine.patch_forbidden.lock().await = true;
        *engine.delete_fails.lock().await = true;
        let (client, config) = stdio_client(&base);
        let out = call(
            &client,
            &config,
            "nubi_create_skill_set",
            json!({ "name": "New Set", "apply_to_all": true }),
        )
        .await;
        assert!(out.contains("skill set new-set-abc was created"), "{out}");
        assert!(out.contains("only a space owner or admin"), "{out}");
        assert!(out.contains("500"), "{out}");
        assert!(out.contains("Do not create it again"), "{out}");
    }

    #[tokio::test]
    async fn an_archived_set_for_every_agent_is_refused_before_any_call() {
        let (base, engine) = spawn_engine(None).await;
        let (client, config) = stdio_client(&base);
        let out = call(
            &client,
            &config,
            "nubi_create_skill_set",
            json!({ "name": "New Set", "status": "archived", "apply_to_all": true }),
        )
        .await;
        assert!(
            out.contains("an archived set cannot apply to all agents"),
            "{out}"
        );
        assert!(engine.paths.lock().await.is_empty());
    }

    #[tokio::test]
    async fn creating_a_skill_set_without_apply_to_all_makes_one_call() {
        let (base, engine) = spawn_engine(None).await;
        let (client, config) = stdio_client(&base);
        for args in [
            json!({ "name": "New Set" }),
            json!({ "name": "New Set", "apply_to_all": false }),
            json!({ "name": "New Set", "apply_to_all": null }),
        ] {
            let out = call(&client, &config, "nubi_create_skill_set", args).await;
            let out: Value = serde_json::from_str(&out).unwrap();
            assert_eq!(out["apply_to_all"], false);
        }
        assert_eq!(engine.paths.lock().await.len(), 3);
        assert!(engine
            .paths
            .lock()
            .await
            .iter()
            .all(|p| !p.starts_with("PATCH")));
    }

    #[tokio::test]
    async fn apply_to_all_that_is_not_a_boolean_is_refused_before_any_call() {
        let (base, engine) = spawn_engine(None).await;
        let (client, config) = stdio_client(&base);
        for bad in [json!("true"), json!(1), json!([true]), json!({})] {
            let out = call(
                &client,
                &config,
                "nubi_create_skill_set",
                json!({ "name": "New Set", "apply_to_all": bad }),
            )
            .await;
            assert!(out.contains("apply_to_all must be true or false"), "{out}");
        }
        assert!(engine.paths.lock().await.is_empty());
    }

    #[test]
    fn apply_to_all_is_a_boolean_with_no_limit_mentioned() {
        let tools = tools_list_full();
        let create = tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "nubi_create_skill_set")
            .unwrap()
            .clone();
        let prop = &create["inputSchema"]["properties"]["apply_to_all"];
        assert_eq!(prop["type"], "boolean");
        let desc = prop["description"].as_str().unwrap();
        assert!(desc.contains("every bot in the space"));
        assert!(!desc.contains("at most") && !desc.contains("limit"));
    }

    #[tokio::test]
    async fn get_mandate_marks_served_with_the_hash_it_returned_not_a_newer_one() {
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "x"))).await;
        let (client, _) = stdio_client(&base);
        client.get_mandate().await.unwrap();
        assert_eq!(client.mandate.lock().await.stamp(), Some("sha256:aaa"));

        // While the conditional re-fetch is on the wire, the stream says the
        // mandate moved on to B. The engine still answers 304 for A.
        let m = client.mandate.clone();
        engine
            .while_next_fetch_is_in_flight(async move {
                let event = json!({ "agent_id": "bot", "revision": 9, "hash": "sha256:bbb" });
                apply_mandate_update(&m, Some("bot"), &event).await;
            })
            .await;
        let body = client.get_mandate().await.unwrap();
        assert_eq!(body["hash"], "sha256:aaa", "the model was shown A");

        let state = client.mandate.lock().await;
        assert_eq!(state.hash.as_deref(), Some("sha256:bbb"));
        assert_eq!(
            state.served.as_deref(),
            Some("sha256:aaa"),
            "served must be the hash of the body returned, never the newer one"
        );
        assert_eq!(state.stamp(), None, "A is no longer current, so no stamp");
        assert!(state.checked_at.is_none(), "next tool call must re-resolve");
    }

    #[tokio::test]
    async fn a_fetch_that_lost_the_race_does_not_overwrite_newer_state() {
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "x"))).await;
        let (client, _) = stdio_client(&base);

        // First ever fetch; B is announced before the (slow) A response lands.
        let m = client.mandate.clone();
        engine
            .while_next_fetch_is_in_flight(async move {
                let event = json!({ "agent_id": "bot", "revision": 2, "hash": "sha256:bbb" });
                apply_mandate_update(&m, Some("bot"), &event).await;
            })
            .await;
        let body = client.get_mandate().await.unwrap();
        assert_eq!(body["hash"], "sha256:aaa");
        {
            let state = client.mandate.lock().await;
            assert_eq!(state.hash.as_deref(), Some("sha256:bbb"), "A must not win");
            assert!(state.body.is_none(), "a stale body is not cached");
            assert_eq!(state.stamp(), None);
            assert!(state.checked_at.is_none());
        }

        // Once the engine serves B, everything lines up again.
        *engine.mandate.lock().await = Some(mandate_body("sha256:bbb", "y"));
        client.get_mandate().await.unwrap();
        assert_eq!(client.mandate.lock().await.stamp(), Some("sha256:bbb"));
    }

    #[tokio::test]
    async fn a_304_after_the_body_was_dropped_refetches_instead_of_erroring() {
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "x"))).await;
        let (client, _) = stdio_client(&base);
        client.get_mandate().await.unwrap();

        // A parallel check saw 404 and emptied the cache while this
        // conditional request was in flight; the engine answers it 304.
        let m = client.mandate.clone();
        engine
            .while_next_fetch_is_in_flight(async move { m.lock().await.set_absent() })
            .await;
        let body = client.fetch_mandate().await.unwrap();
        assert_eq!(body.unwrap()["hash"], "sha256:aaa");
        assert_eq!(
            *engine.if_none_match.lock().await,
            vec![None, Some("\"sha256:aaa\"".to_string()), None],
            "a 304 with nothing cached is followed by one unconditional fetch"
        );
        assert_eq!(
            client.mandate.lock().await.hash.as_deref(),
            Some("sha256:aaa")
        );
    }

    #[tokio::test]
    async fn mandate_update_without_a_hash_keeps_the_mandate_but_clears_the_stamp() {
        let (base, _engine) = spawn_engine(Some(mandate_body("sha256:aaa", "x"))).await;
        let (client, _) = stdio_client(&base);
        client.get_mandate().await.unwrap();

        let note = apply_mandate_update(
            &client.mandate,
            Some("bot"),
            &json!({ "agent_id": "bot", "revision": 4 }),
        )
        .await;
        assert!(note.is_some(), "the model is still told to re-read");

        let state = client.mandate.lock().await;
        assert_eq!(state.hash.as_deref(), Some("sha256:aaa"), "hash is kept");
        assert!(state.has_mandate(), "the header keeps showing");
        assert_eq!(state.stamp(), None);
        assert!(state.checked_at.is_none());
        assert_eq!(state.revision, Some(4));
    }

    #[tokio::test]
    async fn mandate_updates_are_ignored_until_self_is_known() {
        // Connection 1 arrives before /v1/me has answered; connection 2 after.
        let bodies = [
            format!(
                "event: mandate_update\ndata: {}\n\nevent: mandate_update\ndata: {}\n\n",
                json!({ "agent_id": "someone-else", "revision": 3, "hash": "sha256:zzz" }),
                json!({ "agent_id": "bot", "revision": 8, "hash": "sha256:bbb" })
            ),
            format!(
                "event: mandate_update\ndata: {}\n\nevent: mandate_update\ndata: {}\n\n",
                json!({ "agent_id": "someone-else", "revision": 5, "hash": "sha256:yyy" }),
                json!({ "agent_id": "bot", "revision": 9, "hash": "sha256:ccc" })
            ),
        ];
        let connections = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new()
            .route(
                "/v1/spaces/{space}/stream",
                get(|State(n): State<Arc<AtomicUsize>>| async move {
                    let i = n.fetch_add(1, Ordering::SeqCst);
                    Response::builder()
                        .header(header::CONTENT_TYPE, "text/event-stream")
                        .body(axum::body::Body::from(bodies[i.min(1)].clone()))
                        .unwrap()
                }),
            )
            .with_state(connections);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let config = Arc::new(RwLock::new(Config {
            base_url: format!("http://{}", addr),
            app_url: None,
            token: "t".into(),
            space_id: "s".into(),
            agent_id: None,
            token_file: None,
            subscribe: None,
        }));
        let mandate: Arc<Mutex<MandateState>> = Arc::default();
        mandate
            .lock()
            .await
            .set_resolved(mandate_body("sha256:aaa", "x"), None);
        mandate.lock().await.served = Some("sha256:aaa".into());
        let (tx, mut rx) = mpsc::unbounded_channel();

        stream_once(
            &reqwest::Client::new(),
            &config,
            &Target::Space,
            true,
            &mut None,
            &tx,
            &mandate,
            None,
        )
        .await;
        assert!(
            rx.try_recv().is_err(),
            "nothing is applied while we do not know who we are"
        );
        {
            let state = mandate.lock().await;
            assert_eq!(state.stamp(), Some("sha256:aaa"));
            assert!(state.checked_at.is_some());
        }

        // initialize resolved /v1/me in the meantime; the same stream picks
        // that up without reconnecting on a fresh config.
        config.write().await.agent_id = Some("bot".into());
        stream_once(
            &reqwest::Client::new(),
            &config,
            &Target::Space,
            true,
            &mut None,
            &tx,
            &mandate,
            None,
        )
        .await;
        drop(tx);
        let note = rx.recv().await.expect("own update applied once known");
        assert_eq!(note["params"]["meta"]["hash"], "sha256:ccc");
        assert!(
            rx.recv().await.is_none(),
            "the other agent's is still ignored"
        );
        assert_eq!(mandate.lock().await.hash.as_deref(), Some("sha256:ccc"));
    }

    #[tokio::test]
    async fn hosted_initialize_starts_a_new_conversation_unstamped() {
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "Be kind."))).await;
        let state = HttpState {
            base_url: base,
            app_url: None,
            http: reqwest::Client::new(),
            me_cache: Arc::default(),
            metrics_handle: None,
        };
        let rpc = |method: &str, params: Value| JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: json!(1),
            method: method.into(),
            params,
        };
        let send = json!({ "name": "nubi_send", "arguments": { "room_id": "r1", "text": "hi" } });
        let read = json!({ "name": "nubi_get_mandate", "arguments": {} });

        handle_http_request(&state, "tok", None, true, rpc("initialize", json!({}))).await;
        handle_http_request(&state, "tok", None, true, rpc("tools/call", read.clone())).await;
        handle_http_request(&state, "tok", None, true, rpc("tools/call", send.clone())).await;

        // The same token opens another conversation: the mandate is in the
        // instructions again, but this model has not read it.
        handle_http_request(&state, "tok", None, true, rpc("initialize", json!({}))).await;
        handle_http_request(&state, "tok", None, true, rpc("tools/call", send.clone())).await;
        handle_http_request(&state, "tok", None, true, rpc("tools/call", read)).await;
        handle_http_request(&state, "tok", None, true, rpc("tools/call", send)).await;

        let sent = engine.sent.lock().await;
        assert_eq!(sent[0]["metadata"], json!({ "mandate_hash": "sha256:aaa" }));
        assert!(
            sent[1]["metadata"].get("mandate_hash").is_none(),
            "a new conversation must not inherit the stamp: {}",
            sent[1]
        );
        assert_eq!(sent[2]["metadata"], json!({ "mandate_hash": "sha256:aaa" }));
    }

    #[tokio::test]
    async fn hosted_initialize_is_bounded_when_the_engine_hangs() {
        // Accepts connections into the backlog and never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = HttpState {
            base_url: format!("http://{}", addr),
            app_url: None,
            http: http_client(),
            me_cache: Arc::default(),
            metrics_handle: None,
        };
        let req = JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: json!(1),
            method: "initialize".into(),
            params: json!({}),
        };

        let started = Instant::now();
        let resp = handle_http_request(&state, "tok", None, true, req).await;
        assert!(
            started.elapsed() < MANDATE_INIT_TIMEOUT + Duration::from_secs(2),
            "resolving the token must sit inside the initialize time bound"
        );
        assert_eq!(resp.result.unwrap()["instructions"], BASE_INSTRUCTIONS);
        drop(listener);
    }

    #[test]
    fn etags_and_hashes_normalise() {
        assert_eq!(unquote_etag("\"sha256:ab\""), "sha256:ab");
        assert_eq!(unquote_etag("W/\"sha256:ab\""), "sha256:ab");
        assert_eq!(unquote_etag("sha256:ab"), "sha256:ab");
        assert_eq!(short_hash("sha256:0123456789abcdef"), "sha256:0123456789ab");
        assert_eq!(short_hash("sha256:ab"), "sha256:ab");
    }

    // --- Docs ---

    /// A doc room's state in the mock engine: versions as (index, author, content).
    #[derive(Default)]
    struct MockDoc {
        status: &'static str,
        approved: Option<u64>,
        versions: Vec<(u64, &'static str, String)>,
        next_index: u64,
        created: Vec<Value>,
        placed: Vec<Value>,
    }

    type DocState = Arc<Mutex<MockDoc>>;

    fn doc_meta(d: &MockDoc) -> Value {
        let current = d.versions.last().map(|v| v.0);
        json!({
            "id": "prd", "name": "Pricing",
            "kind": {
                "type": "doc", "status": d.status,
                "current_version": current, "version_count": d.versions.len(),
                "approved_version": d.approved, "reviewers": ["reviewer"]
            }
        })
    }

    fn doc_body(d: &MockDoc, at: Option<u64>) -> Option<Value> {
        let v = match at {
            Some(i) => d.versions.iter().find(|v| v.0 == i)?,
            None => d.versions.last()?,
        };
        let number = d.versions.iter().position(|x| x.0 == v.0).unwrap() + 1;
        Some(json!({
            "room": doc_meta(d),
            "content": v.2,
            "version": { "index": v.0, "number": number, "author": v.1, "saved_at_ms": 1 }
        }))
    }

    /// An engine with one doc room, applying the engine's conflict rule on
    /// saves, plus a room list mixing docs with other kinds.
    async fn spawn_doc_engine(doc: MockDoc) -> (NubiClient, DocState) {
        use axum::extract::Path;
        let state: DocState = Arc::new(Mutex::new(doc));
        let app = axum::Router::new()
            .route(
                "/v1/spaces/{space}/rooms",
                get(|State(s): State<DocState>| async move {
                    let d = s.lock().await;
                    axum::Json(json!([
                        doc_meta(&d),
                        { "id": "rfc", "name": "Sessions", "kind": { "type": "doc", "status": "approved" } },
                        { "id": "general", "name": "general", "kind": { "type": "group" } }
                    ]))
                })
                .post(|State(s): State<DocState>, axum::Json(body): axum::Json<Value>| async move {
                    let mut d = s.lock().await;
                    d.created.push(body.clone());
                    let has_content = body.get("content").is_some();
                    (StatusCode::CREATED, axum::Json(json!({
                        "id": "new-doc", "name": body["name"],
                        "kind": {
                            "type": "doc", "status": "draft",
                            "current_version": if has_content { json!(0) } else { Value::Null },
                            "version_count": if has_content { 1 } else { 0 }
                        }
                    })))
                }),
            )
            .route(
                "/v1/spaces/{space}/docs/{room}",
                get(|State(s): State<DocState>| async move {
                    axum::Json(doc_body(&*s.lock().await, None).unwrap())
                }),
            )
            .route(
                "/v1/spaces/{space}/docs/{room}/versions/{index}",
                get(|State(s): State<DocState>, Path((_, _, index)): Path<(String, String, u64)>| async move {
                    match doc_body(&*s.lock().await, Some(index)) {
                        Some(b) => axum::Json(b).into_response(),
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                }),
            )
            .route(
                "/v1/spaces/{space}/docs/{room}/content",
                axum::routing::put(|State(s): State<DocState>, axum::Json(body): axum::Json<Value>| async move {
                    let mut d = s.lock().await;
                    let current = d.versions.last().map(|v| v.0);
                    if body["base_version"].as_u64() != current {
                        return (StatusCode::CONFLICT, axum::Json(json!({
                            "error": { "code": "doc_conflict", "current_version": current }
                        }))).into_response();
                    }
                    let index = d.next_index;
                    d.next_index += 1;
                    d.versions.push((index, "me", body["content"].as_str().unwrap().to_string()));
                    let number = d.versions.len();
                    axum::Json(json!({ "version": { "index": index, "number": number, "saved_at_ms": 2 } })).into_response()
                }),
            )
            .route(
                "/v1/spaces/{space}/documents/{room}",
                axum::routing::patch(|State(s): State<DocState>, Path((_, room)): Path<(String, String)>, axum::Json(body): axum::Json<Value>| async move {
                    s.lock().await.placed.push(body.clone());
                    if room == "not-mine" {
                        return (StatusCode::FORBIDDEN, axum::Json(json!({
                            "error": { "code": "forbidden", "message": "only the doc's owner or an admin can do this" }
                        }))).into_response();
                    }
                    if body["parent_id"] == "prd" {
                        return (StatusCode::BAD_REQUEST, axum::Json(json!({
                            "error": { "code": "bad_request", "message": "a doc cannot be its own parent" }
                        }))).into_response();
                    }
                    axum::Json(json!({
                        "id": room,
                        "collection_id": body.get("collection_id").cloned().unwrap_or(json!("c1")),
                        "parent_id": body.get("parent_id").cloned().unwrap_or(Value::Null),
                        "position": body.get("position").cloned().unwrap_or(json!(0)),
                        "title": "PRD", "status": "draft", "owner": "me",
                        "version_count": 2, "updated_at_ms": 2,
                        "moved_pages": 3
                    })).into_response()
                }),
            )
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = Arc::new(RwLock::new(Config {
            base_url: format!("http://{}", addr),
            app_url: Some("https://app.nubi.chat".into()),
            token: "t".into(),
            space_id: "s".into(),
            agent_id: Some("me".into()),
            token_file: None,
            subscribe: None,
        }));
        (NubiClient::new(config), state)
    }

    fn two_versions() -> MockDoc {
        MockDoc {
            status: "in_review",
            approved: None,
            versions: vec![
                (0, "vania", "## Problem\n".into()),
                (3, "me", "## Problem\nSeats.\n".into()),
            ],
            next_index: 5,
            created: Vec::new(),
            placed: Vec::new(),
        }
    }

    #[tokio::test]
    async fn list_docs_keeps_docs_and_filters_by_status() {
        let (client, _) = spawn_doc_engine(two_versions()).await;
        let all = client.list_docs(None).await.unwrap();
        let ids: Vec<&str> = all
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["room_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["prd", "rfc"], "the group room is not a doc");
        let approved = client.list_docs(Some("approved")).await.unwrap();
        assert_eq!(approved[0]["room_id"], "rfc");
        assert_eq!(all[0]["version_count"], 2);
    }

    #[tokio::test]
    async fn get_doc_returns_content_and_what_to_save_against() {
        let (client, _) = spawn_doc_engine(two_versions()).await;
        let doc = client.get_doc("prd", None).await.unwrap();
        assert_eq!(doc["content"], "## Problem\nSeats.\n");
        assert_eq!(doc["version"], 2);
        assert_eq!(doc["author"], "me");
        assert_eq!(doc["base_version"], 3);
        assert_eq!(doc["is_latest"], true);
        assert_eq!(doc["status"], "in_review");
        assert_eq!(doc["changed_since_approval"], false);
    }

    #[tokio::test]
    async fn an_old_version_says_so_and_still_points_saves_at_the_latest() {
        let (client, _) = spawn_doc_engine(two_versions()).await;
        let old = client.get_doc("prd", Some(0)).await.unwrap();
        assert_eq!(old["content"], "## Problem\n");
        assert_eq!(old["version"], 1);
        assert_eq!(old["is_latest"], false);
        assert_eq!(old["base_version"], 3);
    }

    #[tokio::test]
    async fn an_approved_doc_edited_since_says_so() {
        let mut doc = two_versions();
        doc.status = "approved";
        doc.approved = Some(0);
        let (client, _) = spawn_doc_engine(doc).await;
        let read = client.get_doc("prd", None).await.unwrap();
        assert_eq!(read["changed_since_approval"], true);
    }

    #[tokio::test]
    async fn a_doc_approved_before_any_content_counts_as_changed_once_written() {
        // Approved with no versions: the engine records no approved_version.
        // Content written since then was never approved.
        let mut doc = two_versions();
        doc.status = "approved";
        doc.approved = None;
        let (client, _) = spawn_doc_engine(doc).await;
        let read = client.get_doc("prd", None).await.unwrap();
        assert_eq!(read["changed_since_approval"], true);

        // With no versions at all there is nothing to have changed
        let empty = compact_doc(&json!({
            "room": { "id": "d", "name": "D", "kind": { "type": "doc", "status": "approved" } },
            "content": "",
            "version": null
        }));
        assert_eq!(empty["changed_since_approval"], false);
    }

    #[tokio::test]
    async fn update_doc_saves_against_the_base_version() {
        let (client, state) = spawn_doc_engine(two_versions()).await;
        let saved = client
            .update_doc("prd", "## Problem\nSeats and teams.\n", Some(3))
            .await
            .unwrap();
        assert_eq!(saved["saved"], true);
        assert_eq!(saved["version"], 3);
        assert_eq!(saved["base_version"], 5);
        assert_eq!(
            state.lock().await.versions.last().unwrap().2,
            "## Problem\nSeats and teams.\n"
        );
    }

    #[tokio::test]
    async fn a_stale_save_writes_nothing_and_hands_back_the_latest() {
        let (client, state) = spawn_doc_engine(two_versions()).await;
        let answer = client
            .update_doc("prd", "my stale edit", Some(0))
            .await
            .unwrap();
        assert_eq!(answer["saved"], false);
        assert!(answer["conflict"].as_str().unwrap().contains("Merge"));
        assert_eq!(answer["latest"]["content"], "## Problem\nSeats.\n");
        assert_eq!(answer["latest"]["base_version"], 3);
        assert_eq!(state.lock().await.versions.len(), 2, "nothing was written");

        // Saving again on the latest goes through
        let retried = client.update_doc("prd", "merged", Some(3)).await.unwrap();
        assert_eq!(retried["saved"], true);
    }

    #[tokio::test]
    async fn move_doc_patches_the_placement_and_maps_parent_doc_id() {
        let (client, state) = spawn_doc_engine(two_versions()).await;
        let moved = call_work_tool(
            &client,
            "nubi_move_doc",
            json!({ "room_id": "prd", "collection_id": "c2", "parent_doc_id": "rfc", "position": 1 }),
        )
        .await
        .unwrap();
        assert_eq!(
            state.lock().await.placed[0],
            json!({ "collection_id": "c2", "parent_id": "rfc", "position": 1 })
        );
        assert_eq!(moved["collection_id"], "c2");
        assert_eq!(moved["moved_pages"], 3);
        assert_eq!(moved["url"], "https://app.nubi.chat/dashboard/docs/prd");
    }

    #[tokio::test]
    async fn move_doc_sends_only_what_was_given_and_empty_clears() {
        let (client, state) = spawn_doc_engine(two_versions()).await;
        call_work_tool(
            &client,
            "nubi_move_doc",
            json!({ "room_id": "prd", "collection_id": "c2" }),
        )
        .await
        .unwrap();
        call_work_tool(
            &client,
            "nubi_move_doc",
            json!({ "room_id": "prd", "parent_doc_id": "" }),
        )
        .await
        .unwrap();
        call_work_tool(
            &client,
            "nubi_move_doc",
            json!({ "room_id": "prd", "position": 0 }),
        )
        .await
        .unwrap();
        let placed = state.lock().await.placed.clone();
        // Moving collection alone sends no parent: the engine puts it at the top
        assert_eq!(placed[0], json!({ "collection_id": "c2" }));
        assert_eq!(placed[1], json!({ "parent_id": "" }));
        assert_eq!(placed[2], json!({ "position": 0 }));
    }

    #[tokio::test]
    async fn move_doc_refuses_nothing_to_change_and_wrong_types() {
        let (client, state) = spawn_doc_engine(two_versions()).await;
        for (args, needle) in [
            (json!({ "room_id": "prd" }), "at least one of"),
            (
                json!({ "room_id": "prd", "position": null }),
                "at least one of",
            ),
            (json!({ "collection_id": "c2" }), "room_id required"),
            (
                json!({ "room_id": "prd", "position": -1 }),
                "position must be",
            ),
            (
                json!({ "room_id": "prd", "position": "2" }),
                "position must be",
            ),
            (
                json!({ "room_id": "prd", "collection_id": 7 }),
                "collection_id must be",
            ),
            (
                json!({ "room_id": "prd", "parent_doc_id": false }),
                "parent_doc_id must be",
            ),
            (
                json!({ "room_id": "prd", "collection_id": "  " }),
                "collection_id is blank",
            ),
            (
                json!({ "room_id": "prd", "parent_doc_id": "\t" }),
                "parent_doc_id is blank",
            ),
        ] {
            let err = call_work_tool(&client, "nubi_move_doc", args.clone())
                .await
                .unwrap_err();
            assert!(err.contains(needle), "{args}: {err}");
        }
        assert!(state.lock().await.placed.is_empty(), "nothing was sent");
    }

    #[tokio::test]
    async fn move_doc_passes_engine_errors_through() {
        let (client, _) = spawn_doc_engine(two_versions()).await;
        let err = call_work_tool(
            &client,
            "nubi_move_doc",
            json!({ "room_id": "not-mine", "position": 2 }),
        )
        .await
        .unwrap_err();
        assert!(err.starts_with("HTTP 403"), "{err}");
        assert!(err.contains("only the doc's owner or an admin"), "{err}");
        let err = call_work_tool(
            &client,
            "nubi_move_doc",
            json!({ "room_id": "prd", "parent_doc_id": "prd" }),
        )
        .await
        .unwrap_err();
        assert!(err.starts_with("HTTP 400"), "{err}");
        assert!(err.contains("a doc cannot be its own parent"), "{err}");
    }

    #[test]
    fn move_doc_description_says_what_moves_and_who_can() {
        let tools = tools_list_full();
        let tool = tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "nubi_move_doc")
            .unwrap()
            .clone();
        let d = tool["description"].as_str().unwrap();
        for needle in [
            "top level",
            "sub-pages move along",
            "history",
            "owner or admin",
        ] {
            assert!(d.contains(needle), "description lacks {needle}");
        }
        assert_eq!(tool["inputSchema"]["required"], json!(["room_id"]));
        assert_eq!(
            tool["inputSchema"]["properties"]["position"]["type"],
            "integer"
        );
    }

    #[tokio::test]
    async fn create_doc_sends_the_first_version() {
        let (client, state) = spawn_doc_engine(two_versions()).await;
        let created = client
            .create_doc("Rollout", Some("## Context\n"), None, None, None, None)
            .await
            .unwrap();
        assert_eq!(created["room_id"], "new-doc");
        assert_eq!(created["base_version"], 0);
        assert_eq!(
            created["url"],
            "https://app.nubi.chat/dashboard/docs/new-doc"
        );
        let sent = state.lock().await.created[0].clone();
        assert_eq!(sent["room_type"], "doc");
        assert_eq!(sent["content"], "## Context\n");

        // Blank content is left out, so the doc starts with no version
        client
            .create_doc("Notes", Some("   "), None, None, None, None)
            .await
            .unwrap();
        assert!(state.lock().await.created[1].get("content").is_none());
        // is_public absent: the field is not sent, the engine default holds
        assert!(state.lock().await.created[0].get("is_public").is_none());
    }

    #[test]
    fn create_doc_schema_offers_is_public_as_an_optional_boolean() {
        let tools = tools_list_full();
        let doc = tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "nubi_create_doc")
            .unwrap()
            .clone();
        let prop = &doc["inputSchema"]["properties"]["is_public"];
        assert_eq!(prop["type"], "boolean");
        assert!(prop["description"].as_str().unwrap().contains("invited"));
        let required = doc["inputSchema"]["required"].as_array().unwrap();
        assert!(!required.contains(&json!("is_public")));
    }

    #[tokio::test]
    async fn create_doc_sends_is_public_when_given() {
        let (client, state) = spawn_doc_engine(two_versions()).await;
        for (i, public) in [false, true].into_iter().enumerate() {
            call_work_tool(
                &client,
                "nubi_create_doc",
                json!({ "name": "Secret", "collection_id": "c1", "is_public": public }),
            )
            .await
            .unwrap();
            assert_eq!(state.lock().await.created[i]["is_public"], json!(public));
        }
    }

    #[tokio::test]
    async fn create_doc_refuses_an_is_public_that_is_not_a_boolean() {
        let (client, state) = spawn_doc_engine(two_versions()).await;
        for bad in [json!("false"), json!(0), json!(1), Value::Null] {
            let err = call_work_tool(
                &client,
                "nubi_create_doc",
                json!({ "name": "Secret", "collection_id": "c1", "is_public": bad }),
            )
            .await
            .unwrap_err();
            assert!(
                err.contains("is_public must be true or false"),
                "{bad}: {err}"
            );
        }
        assert!(state.lock().await.created.is_empty(), "nothing was created");
    }

    #[test]
    fn record_http_request_does_not_panic() {
        record_http_request("GET", "/mcp", "200", Instant::now());
        record_http_request("POST", "/mcp", "401", Instant::now());
    }

    #[test]
    fn record_tool_call_does_not_panic() {
        record_tool_call("nubi_send", false, Instant::now());
        record_tool_call("nubi_poll", true, Instant::now());
    }

    #[test]
    fn unknown_tool_maps_to_unknown_label() {
        assert_eq!(tool_label("nubi_send"), "nubi_send");
        assert_eq!(tool_label("nubi_poll"), "nubi_poll");
        assert_eq!(tool_label("nubi_bogus"), "unknown");
        assert_eq!(tool_label("evil_tool"), "unknown");
        record_tool_call("nubi_bogus", false, Instant::now());
    }

    // --- Mandate hash claim tests ---

    #[tokio::test]
    async fn hosted_header_match_stamps_without_get_mandate() {
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "Be kind."))).await;
        let state = HttpState {
            base_url: base,
            app_url: None,
            http: reqwest::Client::new(),
            me_cache: Arc::default(),
            metrics_handle: None,
        };
        let rpc = |method: &str, params: Value| JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: json!(1),
            method: method.into(),
            params,
        };
        let send = json!({ "name": "nubi_send", "arguments": { "room_id": "r1", "text": "hi" } });

        // Initialize with matching header
        handle_http_request(
            &state,
            "tok",
            Some("sha256:aaa"),
            true,
            rpc("initialize", json!({})),
        )
        .await;

        // Send without calling nubi_get_mandate first; header claim should stamp
        let resp = handle_http_request(
            &state,
            "tok",
            Some("sha256:aaa"),
            true,
            rpc("tools/call", send.clone()),
        )
        .await;
        let text = resp.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(
            text.starts_with("[mandate hash sha256:aaa]"),
            "claim should stamp without 'call nubi_get_mandate': {}",
            text
        );

        let sent = engine.sent.lock().await;
        assert_eq!(
            sent[0]["metadata"],
            json!({ "mandate_hash": "sha256:aaa" }),
            "stamp should be in metadata"
        );
    }

    #[tokio::test]
    async fn hosted_header_mismatch_requires_get_mandate() {
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "Be kind."))).await;
        let state = HttpState {
            base_url: base,
            app_url: None,
            http: reqwest::Client::new(),
            me_cache: Arc::default(),
            metrics_handle: None,
        };
        let rpc = |method: &str, params: Value| JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: json!(1),
            method: method.into(),
            params,
        };
        let send = json!({ "name": "nubi_send", "arguments": { "room_id": "r1", "text": "hi" } });

        handle_http_request(&state, "tok", None, true, rpc("initialize", json!({}))).await;

        // Wrong hash claim
        let resp = handle_http_request(
            &state,
            "tok",
            Some("sha256:wrong"),
            true,
            rpc("tools/call", send.clone()),
        )
        .await;
        let text = resp.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(
            text.contains("call nubi_get_mandate"),
            "mismatch should not stamp: {}",
            text
        );

        // Empty claim (None)
        let resp2 =
            handle_http_request(&state, "tok", None, true, rpc("tools/call", send.clone())).await;
        let text2 = resp2.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(
            text2.contains("call nubi_get_mandate"),
            "empty claim should not stamp: {}",
            text2
        );

        let sent = engine.sent.lock().await;
        assert!(
            sent[0]["metadata"].get("mandate_hash").is_none(),
            "mismatch should not attach stamp"
        );
        assert!(
            sent[1]["metadata"].get("mandate_hash").is_none(),
            "empty should not attach stamp"
        );
    }

    #[tokio::test]
    async fn hosted_mandate_update_invalidates_claim() {
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "Be kind."))).await;
        let state = HttpState {
            base_url: base,
            app_url: None,
            http: reqwest::Client::new(),
            me_cache: Arc::default(),
            metrics_handle: None,
        };
        let rpc = |method: &str, params: Value| JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: json!(1),
            method: method.into(),
            params,
        };
        let send = json!({ "name": "nubi_send", "arguments": { "room_id": "r1", "text": "hi" } });

        handle_http_request(
            &state,
            "tok",
            Some("sha256:aaa"),
            true,
            rpc("initialize", json!({})),
        )
        .await;

        // First send with matching claim stamps
        let resp1 = handle_http_request(
            &state,
            "tok",
            Some("sha256:aaa"),
            true,
            rpc("tools/call", send.clone()),
        )
        .await;
        assert!(resp1.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("[mandate hash sha256:aaa]"));

        // Simulate mandate update via apply_mandate_update (as the SSE path does)
        *engine.mandate.lock().await = Some(mandate_body("sha256:bbb", "Updated."));
        {
            let me = state.me_cache.read().await.get("tok").unwrap().clone();
            let event = json!({ "agent_id": me.agent_id, "revision": 2, "hash": "sha256:bbb" });
            apply_mandate_update(&me.mandate, Some(&me.agent_id), &event).await;
        }

        // The old claim no longer matches; the stale claim must not stamp
        let resp2 = handle_http_request(
            &state,
            "tok",
            Some("sha256:aaa"),
            true,
            rpc("tools/call", send.clone()),
        )
        .await;
        let text2 = resp2.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        // The claim (aaa) doesn't match the new hash (bbb), so no stamp at all
        assert!(
            text2.contains("call nubi_get_mandate"),
            "stale claim should not stamp: {}",
            text2
        );

        // Verify the second message has no mandate_hash in metadata
        let sent = engine.sent.lock().await;
        assert_eq!(
            sent[0]["metadata"],
            json!({ "mandate_hash": "sha256:aaa" }),
            "first request should stamp with aaa"
        );
        assert!(
            sent[1]["metadata"].get("mandate_hash").is_none(),
            "second request with stale claim should not stamp"
        );
    }

    #[tokio::test]
    async fn hosted_same_token_different_headers() {
        // K0: same token, different headers - claim is per-request, not persisted
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "Be kind."))).await;
        let state = HttpState {
            base_url: base,
            app_url: None,
            http: reqwest::Client::new(),
            me_cache: Arc::default(),
            metrics_handle: None,
        };
        let rpc = |method: &str, params: Value| JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: json!(1),
            method: method.into(),
            params,
        };
        let send = json!({ "name": "nubi_send", "arguments": { "room_id": "r1", "text": "hi" } });

        // Same token, first with valid claim header
        handle_http_request(
            &state,
            "tok",
            Some("sha256:aaa"),
            true,
            rpc("initialize", json!({})),
        )
        .await;
        let resp1 = handle_http_request(
            &state,
            "tok",
            Some("sha256:aaa"),
            true,
            rpc("tools/call", send.clone()),
        )
        .await;
        assert!(resp1.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("[mandate hash sha256:aaa]"));

        // Same token, now without claim header (different request)
        let resp2 =
            handle_http_request(&state, "tok", None, true, rpc("tools/call", send.clone())).await;
        let text2 = resp2.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        // Should not stamp because this request has no claim
        assert!(
            text2.contains("call nubi_get_mandate"),
            "request without claim should not stamp: {}",
            text2
        );

        // Verify: first message stamped, second not
        let sent = engine.sent.lock().await;
        assert_eq!(
            sent[0]["metadata"],
            json!({ "mandate_hash": "sha256:aaa" }),
            "first request with claim should stamp"
        );
        assert!(
            sent[1]["metadata"].get("mandate_hash").is_none(),
            "second request without claim should not stamp"
        );
    }

    #[tokio::test]
    async fn hosted_recheck_invalidates_claim() {
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "Be kind."))).await;
        let state = HttpState {
            base_url: base,
            app_url: None,
            http: reqwest::Client::new(),
            me_cache: Arc::default(),
            metrics_handle: None,
        };
        let rpc = |method: &str, params: Value| JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: json!(1),
            method: method.into(),
            params,
        };
        let send = json!({ "name": "nubi_send", "arguments": { "room_id": "r1", "text": "hi" } });
        handle_http_request(
            &state,
            "tok",
            Some("sha256:aaa"),
            true,
            rpc("initialize", json!({})),
        )
        .await;
        handle_http_request(
            &state,
            "tok",
            Some("sha256:aaa"),
            true,
            rpc("tools/call", send.clone()),
        )
        .await;
        // Engine moves on with no SSE event; the recheck is due.
        *engine.mandate.lock().await = Some(mandate_body("sha256:bbb", "Updated."));
        {
            let me = state.me_cache.read().await.get("tok").unwrap().clone();
            me.mandate.lock().await.checked_at = None;
        }
        let r = handle_http_request(
            &state,
            "tok",
            Some("sha256:aaa"),
            true,
            rpc("tools/call", send.clone()),
        )
        .await;
        let text = r.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(text.contains("call nubi_get_mandate"), "{}", text);
        let sent = engine.sent.lock().await;
        assert_eq!(sent[0]["metadata"], json!({ "mandate_hash": "sha256:aaa" }));
        assert!(sent[1]["metadata"].get("mandate_hash").is_none());
    }

    #[tokio::test]
    async fn stdio_env_claim_stamps_without_get_mandate() {
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "Be kind."))).await;
        let (client, config) = stdio_client(&base);
        let subs: Subscriptions = Arc::default();
        let (tx, _rx) = mpsc::unbounded_channel();

        let rpc = |method: &str, params: Value| JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: json!(1),
            method: method.into(),
            params,
        };
        let send_params =
            json!({ "name": "nubi_send", "arguments": { "room_id": "r1", "text": "hi" } });

        // Initialize with matching claim
        handle_request(
            &client,
            rpc("initialize", json!({})),
            &config,
            &subs,
            &tx,
            Some("sha256:aaa"),
        )
        .await
        .unwrap();

        // Send with matching claim; should stamp without get_mandate
        let resp = handle_request(
            &client,
            rpc("tools/call", send_params),
            &config,
            &subs,
            &tx,
            Some("sha256:aaa"),
        )
        .await
        .unwrap();
        let text = resp.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(
            text.starts_with("[mandate hash sha256:aaa]"),
            "stdio claim should stamp: {}",
            text
        );

        let sent = engine.sent.lock().await;
        assert_eq!(sent[0]["metadata"], json!({ "mandate_hash": "sha256:aaa" }));
    }

    #[tokio::test]
    async fn stdio_env_mismatch_requires_get_mandate() {
        let (base, engine) = spawn_engine(Some(mandate_body("sha256:aaa", "Be kind."))).await;
        let (client, config) = stdio_client(&base);
        let subs: Subscriptions = Arc::default();
        let (tx, _rx) = mpsc::unbounded_channel();

        let rpc = |method: &str, params: Value| JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: json!(1),
            method: method.into(),
            params,
        };
        let send_params =
            json!({ "name": "nubi_send", "arguments": { "room_id": "r1", "text": "hi" } });

        // Initialize with wrong claim
        handle_request(
            &client,
            rpc("initialize", json!({})),
            &config,
            &subs,
            &tx,
            Some("sha256:wrong"),
        )
        .await
        .unwrap();

        // Send with wrong claim; should not stamp
        let resp = handle_request(
            &client,
            rpc("tools/call", send_params),
            &config,
            &subs,
            &tx,
            Some("sha256:wrong"),
        )
        .await
        .unwrap();
        let text = resp.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(
            text.contains("call nubi_get_mandate"),
            "stdio mismatch should not stamp: {}",
            text
        );

        let sent = engine.sent.lock().await;
        assert!(sent[0]["metadata"].get("mandate_hash").is_none());
    }

    #[test]
    fn instructions_short_form_when_claim_matches() {
        let mandate = mandate_body("sha256:aaa", "Be kind.");
        let full = instructions_with_mandate(Some(&mandate), false);
        let short = instructions_with_mandate(Some(&mandate), true);

        assert!(full.contains("Be kind."), "full should have skill content");
        assert!(
            full.contains("## Mandate — you must follow these"),
            "full should have mandate section"
        );

        assert!(
            !short.contains("Be kind."),
            "short should not have skill content"
        );
        assert!(
            short.contains("sha256:aaa"),
            "short should mention the hash"
        );
        assert!(
            short.contains("already in your system prompt"),
            "short should say mandate is in system prompt"
        );
        assert!(
            short.len() < full.len(),
            "short form should be shorter: {} vs {}",
            short.len(),
            full.len()
        );
    }

    // --- Typing ---

    #[test]
    fn typing_starts_once_per_room_and_a_new_mention_restarts_the_clock() {
        let max = Duration::from_secs(60);
        let t0 = Instant::now();
        let mut state = TypingState::default();
        let generation = state.start("r1", t0).expect("first mention starts typing");
        assert_eq!(state.start("r1", t0 + Duration::from_secs(50)), None);
        assert_eq!(
            state.tick("r1", generation, t0 + Duration::from_secs(70), max),
            TypingTick::Refresh,
            "the second mention moved the 60s limit"
        );
        assert_eq!(
            state.tick("r1", generation, t0 + Duration::from_secs(110), max),
            TypingTick::Expire
        );
        assert_eq!(
            state.tick("r1", generation, t0 + Duration::from_secs(111), max),
            TypingTick::Gone
        );
    }

    #[test]
    fn a_send_stops_typing_and_a_stale_refresher_ends() {
        let max = Duration::from_secs(60);
        let now = Instant::now();
        let mut state = TypingState::default();
        let old = state.start("r1", now).unwrap();
        assert!(state.stop("r1"));
        assert!(!state.stop("r1"), "nothing to clear twice");
        assert_eq!(state.tick("r1", old, now, max), TypingTick::Gone);
        let new = state.start("r1", now).unwrap();
        assert_ne!(old, new);
        assert_eq!(state.tick("r1", old, now, max), TypingTick::Gone);
        assert_eq!(state.tick("r1", new, now, max), TypingTick::Refresh);
    }

    #[test]
    fn only_messages_that_ask_me_start_typing() {
        let msg = |sender: &str, mentions: Value| json!({ "sender": sender, "payload": { "type": "message", "mentions": mentions } });
        assert!(entry_asks(&msg("alice", json!(["me"])), Some("me"), false));
        assert!(entry_asks(&msg("alice", json!(["@Me"])), Some("me"), false));
        assert!(entry_asks(
            &msg("alice", json!(["here"])),
            Some("me"),
            false
        ));
        assert!(!entry_asks(
            &msg("alice", json!(["bob"])),
            Some("me"),
            false
        ));
        assert!(!entry_asks(&msg("alice", Value::Null), Some("me"), false));
        assert!(!entry_asks(&msg("me", json!(["me"])), Some("me"), false));
        assert!(!entry_asks(&msg("me", json!([])), Some("me"), true));
        assert!(entry_asks(&msg("alice", json!([])), Some("me"), true));
        assert!(entry_asks(&msg("alice", json!([])), None, true));
        assert!(!entry_asks(&msg("alice", json!(["me"])), None, false));
        let system =
            json!({ "sender": "system", "payload": { "type": "system", "kind": "member_joined" } });
        assert!(!entry_asks(&system, Some("me"), true));
    }

    type TypingLog = Arc<Mutex<Vec<(String, bool)>>>;

    /// A fake engine whose room `r1` holds `entries`, recording typing calls.
    async fn spawn_typing_engine(entries: Value) -> (NubiClient, TypingLog) {
        let log: TypingLog = Arc::default();
        let app = axum::Router::new()
            .route(
                "/v1/spaces/{space}/rooms/{room}/typing",
                axum::routing::post(
                    |State((log, _)): State<(TypingLog, Value)>,
                     axum::extract::Path((_, room)): axum::extract::Path<(String, String)>,
                     axum::Json(body): axum::Json<Value>| async move {
                        if room == "slow" {
                            tokio::time::sleep(Duration::from_secs(2)).await;
                        }
                        log.lock()
                            .await
                            .push((room, body["typing"].as_bool().unwrap()));
                        axum::Json(json!({}))
                    },
                ),
            )
            .route(
                "/v1/spaces/{space}/rooms/{room}/messages",
                axum::routing::get(
                    |State((_, entries)): State<(TypingLog, Value)>| async move {
                        axum::Json(
                            json!({ "entries": entries, "has_more": false, "next_index": 9 }),
                        )
                    },
                )
                .post(|| async { axum::Json(json!({ "global_index": 9 })) }),
            )
            .with_state((log.clone(), entries));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let config = Arc::new(RwLock::new(Config {
            base_url: format!("http://{}", addr),
            app_url: None,
            token: "t".into(),
            space_id: "s".into(),
            agent_id: Some("me".into()),
            token_file: None,
            subscribe: None,
        }));
        let typing = Arc::new(Typing::with_timing(
            Duration::from_millis(40),
            Duration::from_millis(400),
        ));
        (NubiClient::new(config).with_typing(typing), log)
    }

    fn mention_of_me() -> Value {
        json!([{ "global_index": 8, "sender": "alice",
                 "payload": { "type": "message", "parts": [{ "kind": "text", "text": "@me go" }],
                              "mentions": ["me"] } }])
    }

    #[tokio::test]
    async fn a_harness_that_owns_typing_turns_it_off_here() {
        let (client, log) = spawn_typing_engine(mention_of_me()).await;
        let client = client.typing_on(false);
        call_work_tool(&client, "nubi_poll", json!({ "room_id": "r1" }))
            .await
            .unwrap();
        call_work_tool(
            &client,
            "nubi_send",
            json!({ "room_id": "r1", "text": "done" }),
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(log.lock().await.is_empty());
    }

    #[tokio::test]
    async fn a_reply_in_a_thread_clears_typing_in_its_parent() {
        let (client, log) = spawn_typing_engine(mention_of_me()).await;
        call_work_tool(&client, "nubi_poll", json!({ "room_id": "r1" }))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        call_work_tool(
            &client,
            "nubi_send",
            json!({ "room_id": "thread.r1.8", "text": "done" }),
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        let calls = log.lock().await.clone();
        assert_eq!(calls.last(), Some(&("r1".to_string(), false)));
        // Both rooms' request locks are gone once their typing work ended.
        assert!(client.typing.rooms.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_slow_typing_endpoint_never_holds_up_the_poll_or_other_rooms() {
        let (client, log) = spawn_typing_engine(mention_of_me()).await;
        // Typing in room "slow" hangs for 2s on every request.
        client
            .typing_for_entries("slow", mention_of_me().as_array().unwrap(), false)
            .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        tokio::time::timeout(
            Duration::from_millis(500),
            call_work_tool(&client, "nubi_poll", json!({ "room_id": "r1" })),
        )
        .await
        .expect("poll waited on typing")
        .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(log.lock().await.first(), Some(&("r1".to_string(), true)));
        tokio::time::timeout(
            Duration::from_millis(500),
            call_work_tool(
                &client,
                "nubi_send",
                json!({ "room_id": "r1", "text": "done" }),
            ),
        )
        .await
        .expect("send waited on typing")
        .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        let calls = log.lock().await.clone();
        assert!(
            calls.iter().all(|(r, _)| r == "r1"),
            "slow room still hanging"
        );
        assert_eq!(calls.last(), Some(&("r1".to_string(), false)));
    }

    #[tokio::test]
    async fn a_clear_lands_after_a_refresh_in_flight() {
        let (client, log) = spawn_typing_engine(mention_of_me()).await;
        client
            .typing_for_entries("slow", mention_of_me().as_array().unwrap(), false)
            .await;
        // The first set is in flight (2s); the agent answers meanwhile.
        tokio::time::sleep(Duration::from_millis(50)).await;
        client.stop_typing("slow");
        tokio::time::sleep(Duration::from_millis(4500)).await;
        let calls = log.lock().await.clone();
        assert_eq!(
            calls,
            vec![("slow".to_string(), true), ("slow".to_string(), false)]
        );
    }

    #[test]
    fn thread_parent_and_typing_switch() {
        assert_eq!(thread_parent("thread.r1.8"), Some("r1"));
        assert_eq!(
            thread_parent("thread.github-l8n6.26433"),
            Some("github-l8n6")
        );
        assert_eq!(thread_parent("r1"), None);
        assert_eq!(thread_parent("thread.r1"), None);
        assert_eq!(thread_parent("thread..8"), None);
        assert!(is_off("off") && is_off(" 0 ") && is_off("FALSE"));
        assert!(!is_off("on") && !is_off(""));
        let mut h = HeaderMap::new();
        assert!(typing_requested(&h, None));
        assert!(typing_requested(&h, Some("a=b&typing=on")));
        assert!(!typing_requested(&h, Some("a=b&typing=off")));
        assert!(!typing_requested(&h, Some("Typing=OFF")));
        assert!(!typing_requested(&h, Some("TYPING=Off")));
        assert!(!typing_requested(&h, Some("%74yping=%6Ff%66")));
        assert!(!typing_requested(&h, Some("typing=+off+")));
        assert!(typing_requested(&h, Some("typingx=off&xtyping=off")));
        // Undecodable input stays as written, so it never matches: typing stays on.
        assert!(typing_requested(&h, Some("typing=%FF")));
        assert!(typing_requested(&h, Some("%FFtyping=off")));
        // A bare or empty key switches nothing.
        assert!(typing_requested(&h, Some("typing")));
        assert!(typing_requested(&h, Some("typing=")));
        // Any `typing` that says off wins, whatever the order.
        assert!(!typing_requested(&h, Some("typing=on&TYPING=off")));
        assert!(!typing_requested(&h, Some("TYPING=off&typing=on")));
        h.insert(TYPING_HEADER, "off".parse().unwrap());
        assert!(!typing_requested(&h, None));
    }

    #[tokio::test]
    async fn a_polled_mention_keeps_typing_on_until_the_agent_answers() {
        let (client, log) = spawn_typing_engine(mention_of_me()).await;
        call_work_tool(&client, "nubi_poll", json!({ "room_id": "r1" }))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        let refreshes = log.lock().await.len();
        assert!(refreshes >= 2, "set and refreshed, got {refreshes}");
        assert!(log.lock().await.iter().all(|(r, t)| r == "r1" && *t));

        call_work_tool(
            &client,
            "nubi_send",
            json!({ "room_id": "r1", "text": "done" }),
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        let calls = log.lock().await.clone();
        assert_eq!(calls.last(), Some(&("r1".to_string(), false)));
        assert_eq!(calls.iter().filter(|(_, t)| !t).count(), 1);
    }

    #[tokio::test]
    async fn typing_clears_itself_after_the_limit() {
        let (client, log) = spawn_typing_engine(mention_of_me()).await;
        call_work_tool(&client, "nubi_poll", json!({ "room_id": "r1" }))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(700)).await;
        let calls = log.lock().await.clone();
        assert_eq!(calls.last(), Some(&("r1".to_string(), false)));
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            log.lock().await.len(),
            calls.len(),
            "nothing after the clear"
        );
    }

    #[tokio::test]
    async fn no_typing_for_messages_that_do_not_ask_me_or_for_history() {
        let entries = json!([{ "global_index": 8, "sender": "alice",
                               "payload": { "type": "message", "mentions": ["bob"] } }]);
        let (client, log) = spawn_typing_engine(entries).await;
        call_work_tool(&client, "nubi_poll", json!({ "room_id": "r1" }))
            .await
            .unwrap();
        let (client2, log2) = spawn_typing_engine(mention_of_me()).await;
        call_work_tool(&client2, "nubi_read_history", json!({ "room_id": "r1" }))
            .await
            .unwrap();
        // The old way of reading history: nubi_poll scrolling back.
        call_work_tool(
            &client2,
            "nubi_poll",
            json!({ "room_id": "r1", "before_index": 9 }),
        )
        .await
        .unwrap();
        call_work_tool(
            &client2,
            "nubi_send",
            json!({ "room_id": "r1", "text": "hi" }),
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(log.lock().await.is_empty());
        assert!(
            log2.lock().await.is_empty(),
            "a send with nothing on clears nothing"
        );
    }

    #[tokio::test]
    async fn a_failing_typing_endpoint_never_fails_the_poll() {
        let config = Arc::new(RwLock::new(Config {
            base_url: "http://127.0.0.1:1".into(),
            app_url: None,
            token: "t".into(),
            space_id: "s".into(),
            agent_id: Some("me".into()),
            token_file: None,
            subscribe: None,
        }));
        let client = NubiClient::new(config);
        client.post_typing("r1", true).await;
        client
            .typing_for_entries("r1", mention_of_me().as_array().unwrap(), false)
            .await;
        client.stop_typing("r1");
    }

    #[tokio::test]
    async fn a_mention_on_the_stream_starts_typing() {
        let (client, log) = spawn_typing_engine(json!([])).await;
        let sse_body = "event: entry\ndata: {\"room_id\":\"r2\",\"entry\":{\"sender\":\"alice\",\"payload\":{\"type\":\"message\",\"parts\":[{\"kind\":\"text\",\"text\":\"go\"}],\"mentions\":[\"me\"]}}}\n\n";
        let app = axum::Router::new().route(
            "/v1/spaces/{space}/stream",
            axum::routing::get(move || async move {
                ([(header::CONTENT_TYPE, "text/event-stream")], sse_body)
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let stream_config = RwLock::new(Config {
            base_url: format!("http://{}", addr),
            app_url: None,
            token: "t".into(),
            space_id: "s".into(),
            agent_id: Some("me".into()),
            token_file: None,
            subscribe: None,
        });
        let (tx, mut rx) = mpsc::unbounded_channel();
        stream_once(
            &reqwest::Client::new(),
            &stream_config,
            &Target::Space,
            true,
            &mut None,
            &tx,
            &Mutex::default(),
            Some(&client),
        )
        .await;
        assert!(rx.recv().await.is_some(), "the model still gets the event");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(log.lock().await.first(), Some(&("r2".to_string(), true)));
    }
}
