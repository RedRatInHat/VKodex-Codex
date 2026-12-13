//! Opt-in, profile-scoped VKodex companion. No independent writer or remote bind.
//! Keep the stock wire transport, authentication and turn processor. This boundary
//! has a much smaller vocabulary than the normal app-server protocol.

use crate::thread_state::ThreadStateManager;
use codex_app_server_protocol::{JSONRPCErrorError, JSONRPCMessage, JSONRPCRequest};
use codex_app_server_transport::{
    ConnectionId, OutgoingError, OutgoingMessage, QueuedOutgoingMessage, TransportEvent,
    WebSocketCompression, start_websocket_acceptor,
};
use codex_protocol::ThreadId;
use codex_state::SqliteConfig;
use codex_utils_absolute_path::AbsolutePathBuf;
use codex_websocket_auth::{WebsocketAuthArgs, WebsocketAuthCliMode, policy_from_settings};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::warn;

pub(crate) const CLIENT: &str = "vkodex-companion-v1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Spec {
    protocol: u8,
    client: String,
    home: PathBuf,
    port: u16,
    token_sha256: String,
    threads: Vec<String>,
    #[serde(default)]
    binding_source: Option<BindingSource>,
    #[serde(default)]
    allow_model_selection: bool,
}

/// Set locally by the primary launcher, never supplied by a WebSocket peer.
/// Dynamic and static scopes are disjoint so detach cannot leave a static grant.
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct BindingSource {
    database: PathBuf,
    source_id: String,
    identity: String,
    primary_home: String,
}

impl BindingSource {
    fn valid(&self) -> bool {
        let hex = |v: &str, len| v.len() == len && v.bytes().all(|c| c.is_ascii_hexdigit());
        self.database.is_absolute()
            && self
                .database
                .file_name()
                .is_some_and(|name| name == "vkodex.sqlite")
            && (self.source_id.is_empty() || hex(&self.source_id, 24))
            && hex(&self.identity, 64)
            && hex(&self.primary_home, 64)
    }

    async fn open(self, home: &Path) -> Option<BindingScope> {
        let home = AbsolutePathBuf::from_absolute_path(home).ok()?;
        // Only the read-only pool is used. No journal or migration settings are applied.
        let config = SqliteConfig::from_sqlite_home_with_nfs_enforcement(home, false);
        let pool = config
            .open_read_only_pool(&self.database, Some(Duration::from_millis(100)))
            .await
            .ok()?;
        Some(BindingScope { source: self, pool })
    }
}

struct BindingScope {
    source: BindingSource,
    pool: sqlx::SqlitePool,
}

impl BindingScope {
    async fn contains(&self, id: &str) -> bool {
        // Indexed point lookup. An uncommitted attach, a moved or managed
        // task, an unrelated bridge, or a failed read never grants access.
        let check = sqlx::query_scalar::<_, i64>(
            "SELECT 1 FROM bridge_bindings b
             WHERE b.host_id='local' AND b.thread_id=? AND b.source_id=?
             AND b.attached=1 AND b.paused=0 AND b.chat_state='ready'
             AND b.chat_id>0 AND b.peer_id=2000000000+b.chat_id
             AND (SELECT value FROM bridge_values WHERE key='identity')=json_quote(?)
             AND (SELECT value FROM bridge_values WHERE key='primary-codex-home')=json_quote(?)
             AND NOT EXISTS (SELECT 1 FROM managed_owner_bindings m
               WHERE m.host_id=b.host_id AND m.thread_id=b.thread_id
               AND m.source_id=b.source_id AND m.state<>'retired')",
        )
        .bind(id)
        .bind(&self.source.source_id)
        .bind(&self.source.identity)
        .bind(&self.source.primary_home)
        .fetch_optional(&self.pool);
        matches!(
            tokio::time::timeout(Duration::from_millis(500), check).await,
            Ok(Ok(Some(1)))
        )
    }
}

pub(crate) struct Listener {
    spec: Spec,
    events: mpsc::WeakSender<TransportEvent>,
}

impl Listener {
    pub(crate) fn configured(
        home: &Path,
        events: mpsc::WeakSender<TransportEvent>,
    ) -> Option<Self> {
        let raw = std::env::var("VKODEX_COMPANION_SPEC").ok()?;
        let parsed = serde_json::from_str::<Spec>(&raw).ok().filter(|s| {
            s.protocol == 1
                && s.port >= 1024
                && s.home.is_absolute()
                && s.home
                    .canonicalize()
                    .ok()
                    .is_some_and(|p| home.canonicalize().ok() == Some(p))
                && !s.client.is_empty()
                && s.client != CLIENT
                && match &s.binding_source {
                    Some(source) => s.threads.is_empty() && source.valid(),
                    None => (1..=64).contains(&s.threads.len()),
                }
                && s.threads.iter().all(|id| ThreadId::from_string(id).is_ok())
                && s.token_sha256.len() == 64
                && s.token_sha256.bytes().all(|v| v.is_ascii_hexdigit())
        });
        if parsed.is_none() {
            warn!("VKodex companion disabled: invalid configuration or profile");
        }
        parsed.map(|spec| Self { spec, events })
    }

    pub(crate) async fn start(
        self,
        name: Option<&str>,
        owner: ConnectionId,
        states: ThreadStateManager,
        stop: CancellationToken,
    ) {
        let spec = self.spec;
        if name != Some(spec.client.as_str()) {
            return;
        }
        let Some(events) = self.events.upgrade() else {
            return;
        };
        let bindings = match spec.binding_source {
            Some(source) => {
                let Ok(Some(scope)) =
                    tokio::time::timeout(Duration::from_secs(2), source.open(&spec.home)).await
                else {
                    warn!("VKodex companion disabled: binding source unavailable");
                    return;
                };
                Some(scope)
            }
            None => None,
        };
        let auth = WebsocketAuthArgs {
            ws_auth: Some(WebsocketAuthCliMode::CapabilityToken),
            ws_token_sha256: Some(spec.token_sha256),
            ..Default::default()
        };
        let Ok(policy) = auth
            .try_into_settings()
            .and_then(|settings| policy_from_settings(&settings).map_err(Into::into))
        else {
            warn!("VKodex companion disabled: invalid authentication configuration");
            return;
        };
        let (tx, rx) = mpsc::channel(128);
        let Ok(acceptor) = start_websocket_acceptor(
            (Ipv4Addr::LOCALHOST, spec.port).into(),
            tx,
            stop.clone(),
            policy,
            WebSocketCompression::Plain,
        )
        .await
        else {
            warn!("VKodex companion unavailable: local listener failed");
            return;
        };
        let scope = Arc::new(Scope {
            owner,
            states,
            threads: spec.threads.into_iter().collect(),
            bindings,
            allow_model_selection: spec.allow_model_selection,
        });
        tokio::spawn(async move {
            tokio::select! {
                _ = stop.cancelled() => {},
                _ = scope.forward(rx, events) => {},
            }
            stop.cancel();
            let _ = acceptor.await;
        });
    }
}

struct Scope {
    owner: ConnectionId,
    states: ThreadStateManager,
    threads: HashSet<String>,
    bindings: Option<BindingScope>,
    allow_model_selection: bool,
}

impl Scope {
    async fn active(&self, id: &str) -> bool {
        let Ok(thread) = ThreadId::from_string(id) else {
            return false;
        };
        if !self
            .states
            .subscribed_connection_ids(thread)
            .await
            .contains(&self.owner)
        {
            return false;
        }
        match &self.bindings {
            Some(scope) => scope.contains(id).await,
            None => self.threads.contains(id),
        }
    }

    async fn admit(&self, request: &mut JSONRPCRequest) -> bool {
        request.trace = None;
        if request.method == "initialize" {
            let Some(params) = request.params.as_ref() else {
                return false;
            };
            if params["clientInfo"]["name"] != CLIENT {
                return false;
            }
            request.params = Some(
                json!({"clientInfo":{"name":CLIENT,"version":"1.0.0"},"capabilities":{"experimentalApi":true}}),
            );
            return true;
        }
        // A stock server rejects these names, so a wrongly routed client
        // cannot turn a follower attach into an ordinary cold resume.
        let Some(method) = request.method.strip_prefix("vkodex/v1/") else {
            return false;
        };
        let Some(p) = request.params.as_ref() else {
            return false;
        };
        let Some(id) = p["threadId"].as_str() else {
            return false;
        };
        // Unsubscribe can only release this connection's own subscription.
        // Allow it to drain after a binding is revoked.
        if method == "thread/unsubscribe" {
            if ThreadId::from_string(id).is_err()
                || (self.bindings.is_none() && !self.threads.contains(id))
            {
                return false;
            }
        } else if !self.active(id).await {
            return false;
        }
        if method == "thread/settings/update" && !self.allow_model_selection {
            return false;
        }
        let Some(clean) = narrow(method, id, p) else {
            return false;
        };
        request.method = method.to_owned();
        request.params = Some(clean);
        true
    }

    async fn permits_output(&self, message: &OutgoingMessage) -> bool {
        match message {
            // No response from this connector can settle a Desktop approval.
            OutgoingMessage::Request(_) => false,
            OutgoingMessage::Response(_) | OutgoingMessage::Error(_) => true,
            OutgoingMessage::AppServerNotification(event) => {
                let Ok(value) = serde_json::to_value(&event.notification) else {
                    return false;
                };
                let Some(id) = value["params"]["threadId"].as_str() else {
                    return false;
                };
                matches!(
                    value["method"].as_str(),
                    Some(
                        "thread/status/changed"
                            | "thread/name/updated"
                            | "thread/settings/updated"
                            | "thread/tokenUsage/updated"
                            | "turn/started"
                            | "turn/completed"
                            | "item/started"
                            | "item/completed"
                            | "item/agentMessage/delta"
                            | "thread/closed"
                            | "error"
                    )
                ) && self.active(id).await
            }
        }
    }

    async fn forward(
        self: Arc<Self>,
        mut inbound: mpsc::Receiver<TransportEvent>,
        events: mpsc::Sender<TransportEvent>,
    ) {
        let mut errors = HashMap::new();
        while let Some(mut event) = inbound.recv().await {
            match &mut event {
                TransportEvent::ConnectionOpened {
                    connection_id,
                    writer,
                    ..
                } => {
                    let (tx, mut rx) = mpsc::channel::<QueuedOutgoingMessage>(128);
                    let peer = std::mem::replace(writer, tx);
                    errors.insert(*connection_id, peer.clone());
                    let scope = Arc::clone(&self);
                    tokio::spawn(async move {
                        while let Some(msg) = rx.recv().await {
                            if scope.permits_output(&msg.message).await
                                && peer.send(msg).await.is_err()
                            {
                                break;
                            }
                        }
                    });
                }
                TransportEvent::ConnectionClosed { connection_id } => {
                    errors.remove(connection_id);
                }
                TransportEvent::IncomingMessage {
                    connection_id,
                    message,
                } => match message {
                    JSONRPCMessage::Request(request) => {
                        if !self.admit(request).await {
                            if let Some(peer) = errors.get(connection_id) {
                                let error = OutgoingError {
                                    id: request.id.clone(),
                                    error: JSONRPCErrorError {
                                        code: -32600,
                                        data: None,
                                        message: "VKodex requires a permitted operation and an active owner".into(),
                                    },
                                };
                                let _ = peer.try_send(QueuedOutgoingMessage::new(
                                    OutgoingMessage::Error(error),
                                ));
                            }
                            continue;
                        }
                    }
                    JSONRPCMessage::Notification(n) if n.method == "initialized" => {}
                    _ => continue,
                },
                TransportEvent::DaemonShutdown => continue,
            }
            if events.send(event).await.is_err() {
                break;
            }
        }
    }
}

// Rebuild permitted requests. No paths, history injection, permission changes,
// per-turn model overrides or tools supplied by a secondary client.
fn narrow(method: &str, id: &str, p: &Value) -> Option<Value> {
    let page = json!({"limit":20,"sortDirection":"desc","itemsView":"full"});
    let mut out = json!({"threadId":id});
    match method {
        "thread/resume" => {
            out["excludeTurns"] = json!(true);
            out["initialTurnsPage"] = page;
        }
        "thread/read" => out["includeTurns"] = json!(false),
        "thread/turns/list" => {
            out = page;
            out["threadId"] = json!(id);
        }
        "thread/unsubscribe" => {}
        "thread/settings/update" => {
            // Only the next-turn defaults. Reject extra keys, even when null.
            if p.as_object()?.len() != 3 || p["threadId"].as_str()? != id {
                return None;
            }
            let model = p["model"].as_str()?;
            if model.is_empty()
                || model.len() > 128
                || !model.starts_with(|c: char| c.is_ascii_alphanumeric())
                || !model
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
            {
                return None;
            }
            let effort = p["effort"].as_str()?;
            if !matches!(
                effort,
                "none"
                    | "minimal"
                    | "low"
                    | "medium"
                    | "high"
                    | "xhigh"
                    | "max"
                    | "ultra"
                    | "persistent"
            ) {
                return None;
            }
            out["model"] = json!(model);
            out["effort"] = json!(effort);
        }
        "turn/interrupt" => {
            out["turnId"] = json!(p["turnId"].as_str().filter(|s| !s.is_empty())?);
        }
        "turn/start" | "turn/steer" => {
            let inputs = p["input"].as_array()?;
            if inputs.len() != 1 || inputs[0]["type"] != "text" {
                return None;
            }
            let text = inputs[0]["text"]
                .as_str()
                .filter(|s| !s.trim().is_empty() && s.len() <= 256000)?;
            out["input"] = json!([{"type":"text","text":text,"text_elements":[]}]);
            out["clientUserMessageId"] = json!(
                p["clientUserMessageId"]
                    .as_str()
                    .filter(|s| !s.is_empty() && s.len() <= 256)?
            );
            if method == "turn/steer" {
                out["expectedTurnId"] =
                    json!(p["expectedTurnId"].as_str().filter(|s| !s.is_empty())?);
            }
        }
        _ => return None,
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_current_bound_chats_in_the_configured_source_are_admitted() {
        let pool = SqliteConfig::open_in_memory_pool().await.unwrap();
        let source = BindingSource {
            database: std::env::temp_dir().join("vkodex.sqlite"),
            source_id: String::new(),
            identity: "a".repeat(64),
            primary_home: "b".repeat(64),
        };
        assert!(source.valid());
        let scope = BindingScope { pool, source };
        let id = "12345678-1234-1234-1234-123456789abc";
        assert!(!scope.contains(id).await);
        sqlx::raw_sql(
            "CREATE TABLE bridge_bindings(host_id,thread_id,source_id,attached,paused,chat_state,peer_id,chat_id);
             CREATE TABLE bridge_values(key, value);
             CREATE TABLE managed_owner_bindings(host_id,thread_id,source_id,state);
             INSERT INTO bridge_bindings VALUES('local','12345678-1234-1234-1234-123456789abc','',1,0,'ready',2000000001,1);"
        ).execute(&scope.pool).await.unwrap();
        sqlx::query("INSERT INTO bridge_values VALUES('identity',json_quote(?)), ('primary-codex-home',json_quote(?))")
            .bind(&scope.source.identity)
            .bind(&scope.source.primary_home)
            .execute(&scope.pool).await.unwrap();
        assert!(scope.contains(id).await);
        assert!(!scope.contains("other").await);
        for condition in [
            "UPDATE bridge_bindings SET attached=0",
            "UPDATE bridge_bindings SET paused=1",
            "UPDATE bridge_bindings SET host_id='remote'",
            "UPDATE bridge_bindings SET source_id='other'",
            "UPDATE bridge_bindings SET chat_state='planned'",
            "UPDATE bridge_bindings SET peer_id=5",
            "UPDATE bridge_bindings SET chat_id=NULL",
        ] {
            sqlx::query(condition).execute(&scope.pool).await.unwrap();
            assert!(!scope.contains(id).await, "{condition}");
            sqlx::query("UPDATE bridge_bindings SET attached=1, paused=0,host_id='local',source_id='',chat_state='ready',peer_id=2000000001,chat_id=1")
                .execute(&scope.pool).await.unwrap();
            assert!(scope.contains(id).await);
        }
        sqlx::query("INSERT INTO managed_owner_bindings SELECT host_id,thread_id,source_id,'ready' FROM bridge_bindings").execute(&scope.pool).await.unwrap();
        assert!(!scope.contains(id).await);
        sqlx::query("UPDATE managed_owner_bindings SET state='retired'")
            .execute(&scope.pool)
            .await
            .unwrap();
        assert!(scope.contains(id).await);
        sqlx::query("UPDATE bridge_values SET value='other' WHERE key='identity'")
            .execute(&scope.pool)
            .await
            .unwrap();
        assert!(!scope.contains(id).await);
    }

    #[test]
    fn settings_only_change_model_and_effort_for_the_selected_thread() {
        let params = json!({"threadId":"a","model":"gpt-6.3-astra","effort":"xhigh"});
        let check = |p: &Value| narrow("thread/settings/update", "a", p);
        assert_eq!(check(&params), Some(params.clone()));
        for (key, value) in [
            ("model", json!("")),
            ("model", json!("../other")),
            ("model", json!("x".repeat(129))),
            ("effort", json!("unknown")),
            ("threadId", json!("b")),
            ("cwd", json!(".")),
            ("sandboxPolicy", json!(null)),
            ("permissions", json!("anything")),
            ("approvalPolicy", json!("anything")),
            ("collaborationMode", json!({})),
        ] {
            let mut invalid = params.clone();
            invalid[key] = value;
            assert!(check(&invalid).is_none());
        }
        assert!(narrow("turn/settings/update", "a", &params).is_none());
    }

    #[test]
    fn inputs_need_a_correlation_id_and_one_plain_text_item() {
        let mut params = json!({"input":[{"type":"text","text":"check"}]});
        assert!(narrow("turn/start", "a", &params).is_none());
        params["clientUserMessageId"] = json!("m");
        params["expectedTurnId"] = json!("t");
        assert!(narrow("turn/steer", "a", &params).is_some());
        for input in [
            json!([]),
            json!([{"type":"text","text":"   "}]),
            json!([{"type":"localImage","path":"/unused"}]),
            json!([{"type":"text","text":"a"},{"type":"text","text":"b"}]),
        ] {
            params["input"] = input;
            assert!(narrow("turn/start", "a", &params).is_none());
            assert!(narrow("turn/steer", "a", &params).is_none());
        }
    }

    #[test]
    fn control_is_closed_by_default() {
        for method in [
            "command/exec",
            "thread/start",
            "thread/archive",
            "thread/settings/update",
            "turn/interrupt",
            "turn/steer",
        ] {
            assert!(narrow(method, "a", &json!({})).is_none());
        }
        let params = json!({"input":[{"type":"text","text":"hello"}],"clientUserMessageId":"m","sandboxPolicy":{"type":"dangerFullAccess"}});
        let Some(start) = narrow("turn/start", "a", &params) else {
            panic!("missing start")
        };
        assert!(start.get("sandboxPolicy").is_none());
        assert!(narrow("turn/steer", "a", &params).is_none());
        assert!(
            narrow("thread/resume", "a", &json!({"path":"/unused"}))
                .is_some_and(|v| v.get("path").is_none())
        );
    }
}
