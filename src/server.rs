//! Authenticated transport for the fixed analytical API. This does not execute
//! application JavaScript or expose SQL supplied by clients.
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{
    Extension, Json, Router,
    extract::{
        DefaultBodyLimit, Query, Request, State,
        rejection::JsonRejection,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    sync::{Semaphore, watch},
    time::{Instant, MissedTickBehavior, timeout},
};

use crate::telemetry::{Counters, increment};
use crate::{
    AnalyticsError, AuthConfig, AuthFailure, Coordinator, CoordinatorError, Event, Permission,
    TenantContext, TimeseriesQuery,
};

pub const PROTOCOL_VERSION: u32 = 1;
const MAX_WIRE_BYTES: usize = 4 * 1_048_576;

#[derive(Clone)]
pub struct ServerOptions {
    pub max_http_requests: usize,
    pub max_websockets: usize,
    pub http_timeout: Duration,
    pub handshake_timeout: Duration,
    pub send_timeout: Duration,
    pub heartbeat_interval: Duration,
}

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            max_http_requests: 32,
            max_websockets: 64,
            http_timeout: Duration::from_secs(10),
            handshake_timeout: Duration::from_secs(5),
            send_timeout: Duration::from_secs(5),
            heartbeat_interval: Duration::from_secs(20),
        }
    }
}

struct ServerState {
    owner: Coordinator,
    auth: AuthConfig,
    options: ServerOptions,
    requests: Arc<Semaphore>,
    sockets: Arc<Semaphore>,
    shutdown: watch::Sender<bool>,
    counters: Counters,
    data_sends: AtomicU64,
    started: std::time::Instant,
}

#[derive(Clone)]
pub struct AnalyticsServer {
    state: Arc<ServerState>,
}

impl AnalyticsServer {
    pub fn new(owner: Coordinator, auth: AuthConfig) -> Self {
        Self::with_options(owner, auth, ServerOptions::default())
            .expect("valid default server options")
    }

    pub fn with_options(
        owner: Coordinator,
        auth: AuthConfig,
        options: ServerOptions,
    ) -> Result<Self, AnalyticsError> {
        if !(1..=1024).contains(&options.max_http_requests)
            || !(1..=1024).contains(&options.max_websockets)
            || [
                options.http_timeout,
                options.handshake_timeout,
                options.send_timeout,
                options.heartbeat_interval,
            ]
            .iter()
            .any(|duration| duration.is_zero() || *duration > Duration::from_secs(300))
        {
            return Err(AnalyticsError::InvalidInput("invalid server limits".into()));
        }
        let (shutdown, _) = watch::channel(false);
        Ok(Self {
            state: Arc::new(ServerState {
                owner,
                auth,
                requests: Arc::new(Semaphore::new(options.max_http_requests)),
                sockets: Arc::new(Semaphore::new(options.max_websockets)),
                options,
                shutdown,
                counters: Counters::default(),
                data_sends: AtomicU64::new(0),
                started: std::time::Instant::now(),
            }),
        })
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/health", get(health))
            .route("/v1/ingest", post(ingest))
            .route("/v1/query", post(query))
            .route("/v1/schema", get(schema_status).post(deploy_schema))
            .route("/v1/schema/stages", post(stage_schema).get(schema_stage))
            .route("/v1/schema/stages/cancel", post(cancel_schema_stage))
            .route("/v1/subscribe", get(subscribe))
            .layer(DefaultBodyLimit::max(1_048_576))
            .layer(middleware::from_fn_with_state(self.state.clone(), admit))
            .with_state(self.state.clone())
    }

    /// Trusted host diagnostics only; this is deliberately not a network route.
    pub fn telemetry_snapshot(&self) -> Value {
        json!({"type":"analytics_telemetry", "formatVersion":1, "pid":std::process::id(),
            "elapsedMs":self.state.started.elapsed().as_secs_f64() * 1000.0,
            "process":crate::telemetry::resources(), "counters":self.state.counters.snapshot(),
            "reads":self.state.owner.read_telemetry(),
            "gauges":{"httpActive":self.state.options.max_http_requests - self.state.requests.available_permits(),
                "websocketsActive":self.state.options.max_websockets - self.state.sockets.available_permits(),
                "dataSendsActive":self.state.data_sends.load(Ordering::Relaxed)}})
    }

    /// Signal WebSocket tasks before awaiting Axum's graceful HTTP shutdown.
    pub fn shutdown(&self) {
        self.state.shutdown.send_replace(true);
    }
}

struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }
    fn unavailable() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "server is shutting down or unavailable",
        )
    }
    fn invalid_json(rejection: JsonRejection) -> Self {
        if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
            Self::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                "request exceeds 1 MiB",
            )
        } else {
            Self::new(
                StatusCode::BAD_REQUEST,
                "invalid_json",
                "invalid request JSON or content type",
            )
        }
    }
    fn wire(&self) -> Value {
        json!({"type":"error", "protocolVersion":PROTOCOL_VERSION, "error":{"code":self.code,"message":self.message}})
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response = (self.status, Json(self.wire())).into_response();
        if self.status == StatusCode::UNAUTHORIZED {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        if self.status == StatusCode::SERVICE_UNAVAILABLE {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        }
        response
    }
}

impl From<AuthFailure> for ApiError {
    fn from(error: AuthFailure) -> Self {
        match error {
            AuthFailure::Unauthorized => Self::new(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "authentication required",
            ),
            AuthFailure::Forbidden => Self::new(
                StatusCode::FORBIDDEN,
                "forbidden",
                "credential does not grant this permission",
            ),
        }
    }
}

impl From<CoordinatorError> for ApiError {
    fn from(error: CoordinatorError) -> Self {
        match error {
            CoordinatorError::ReadDeadlineExceeded => Self::new(
                StatusCode::GATEWAY_TIMEOUT,
                "deadline_exceeded",
                "analytical read deadline exceeded",
            ),
            CoordinatorError::ReadCancelled => Self::new(
                StatusCode::REQUEST_TIMEOUT,
                "read_cancelled",
                "analytical read cancelled",
            ),
            CoordinatorError::Busy => Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "overloaded",
                "database admission capacity exhausted; retry later",
            ),
            CoordinatorError::Unavailable | CoordinatorError::Startup(_) => Self::unavailable(),
            CoordinatorError::Database(AnalyticsError::InvalidInput(message)) => {
                Self::new(StatusCode::BAD_REQUEST, "invalid_input", message)
            }
            CoordinatorError::Database(AnalyticsError::Conflict(message)) => {
                Self::new(StatusCode::CONFLICT, "idempotency_conflict", message)
            }
            CoordinatorError::Database(AnalyticsError::SchemaValidation(message)) => {
                Self::new(StatusCode::BAD_REQUEST, "schema_validation_failed", message)
            }
            CoordinatorError::Database(AnalyticsError::SchemaIncompatible(message)) => {
                Self::new(StatusCode::CONFLICT, "schema_incompatible", message)
            }
            CoordinatorError::Database(AnalyticsError::SchemaConflict(message)) => {
                Self::new(StatusCode::CONFLICT, "schema_version_conflict", message)
            }
            CoordinatorError::Database(AnalyticsError::SchemaLimit(message)) => Self::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "schema_validation_limit",
                message,
            ),
            CoordinatorError::Database(AnalyticsError::SchemaStageBusy) => Self::new(
                StatusCode::CONFLICT,
                "schema_stage_busy",
                "a staged schema is already validating for this tenant",
            ),
            CoordinatorError::Database(AnalyticsError::SchemaStageCapacity) => Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "schema_stage_capacity",
                "staged validation capacity exhausted or reader unavailable",
            ),
            CoordinatorError::Database(AnalyticsError::SchemaStageNotFound) => Self::new(
                StatusCode::NOT_FOUND,
                "schema_stage_not_found",
                "staged schema not found",
            ),
            CoordinatorError::Database(_) => Self::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "database_error",
                "database operation failed",
            ),
        }
    }
}

fn bearer(headers: &HeaderMap) -> Result<&str, AuthFailure> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let value = values.next().ok_or(AuthFailure::Unauthorized)?;
    if values.next().is_some() {
        return Err(AuthFailure::Unauthorized);
    }
    let (scheme, token) = value
        .to_str()
        .map_err(|_| AuthFailure::Unauthorized)?
        .split_once(' ')
        .ok_or(AuthFailure::Unauthorized)?;
    if !scheme.eq_ignore_ascii_case("Bearer") {
        return Err(AuthFailure::Unauthorized);
    }
    Ok(token)
}

async fn admit(
    State(state): State<Arc<ServerState>>,
    mut request: Request,
    next: Next,
) -> Response {
    increment(&state.counters.http_requests);
    let (origin, repeated) = {
        let mut origins = request.headers().get_all(header::ORIGIN).iter();
        (origins.next().cloned(), origins.next().is_some())
    };
    let allowed_origin = origin
        .as_ref()
        .filter(|value| {
            value
                .to_str()
                .is_ok_and(|value| state.auth.allows_origin(value))
        })
        .cloned();
    let result: Result<Response, ApiError> = async {
        if *state.shutdown.borrow() || state.owner.is_stopping() {
            return Err(ApiError::unavailable());
        }
        let _permit = state.requests.clone().try_acquire_owned().map_err(|_| {
            increment(&state.counters.http_rejected);
            ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "overloaded",
                "too many active requests",
            )
        })?;
        if repeated || (origin.is_some() && allowed_origin.is_none()) {
            return Err(ApiError::new(
                StatusCode::FORBIDDEN,
                "origin_denied",
                "origin is not allowed",
            ));
        }
        if request.method() == Method::OPTIONS {
            return Ok(StatusCode::NO_CONTENT.into_response());
        }
        let permission = match request.uri().path() {
            "/v1/ingest" => Some(Permission::Ingest),
            "/v1/query" => Some(Permission::Read),
            "/v1/schema" => Some(Permission::Deploy),
            "/v1/schema/stages" | "/v1/schema/stages/cancel" => Some(Permission::Deploy),
            _ => None,
        };
        if let Some(permission) = permission {
            let tenant = state
                .auth
                .authenticate(bearer(request.headers())?, permission)?;
            request.extensions_mut().insert(tenant);
        }
        timeout(state.options.http_timeout, next.run(request))
            .await
            .map_err(|_| {
                increment(&state.counters.http_timeouts);
                ApiError::new(
                    StatusCode::GATEWAY_TIMEOUT,
                    "deadline_exceeded",
                    "request timed out; retry writes with the same requestId",
                )
            })
    }
    .await;
    let mut response = result.unwrap_or_else(IntoResponse::into_response);
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
        .headers_mut()
        .insert(header::VARY, HeaderValue::from_static("Origin"));
    if let Some(origin) = allowed_origin {
        response
            .headers_mut()
            .insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        response.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, POST, OPTIONS"),
        );
        response.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static("Authorization, Content-Type"),
        );
        response.headers_mut().insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            HeaderValue::from_static("Retry-After"),
        );
    }
    response
}

async fn health() -> Json<Value> {
    Json(json!({"status":"ok", "protocolVersion":PROTOCOL_VERSION}))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IngestRequest {
    request_id: String,
    events: Vec<Event>,
}

async fn ingest(
    State(state): State<Arc<ServerState>>,
    Extension(tenant): Extension<TenantContext>,
    body: Result<Json<IngestRequest>, JsonRejection>,
) -> Result<Json<crate::IngestReceipt>, ApiError> {
    let Json(body) = body.map_err(ApiError::invalid_json)?;
    Ok(Json(
        state
            .owner
            .ingest(tenant, body.request_id, body.events)
            .await?,
    ))
}

async fn query(
    State(state): State<Arc<ServerState>>,
    Extension(tenant): Extension<TenantContext>,
    body: Result<Json<TimeseriesQuery>, JsonRejection>,
) -> Result<Json<crate::QueryResult>, ApiError> {
    let Json(query) = body.map_err(ApiError::invalid_json)?;
    increment(&state.counters.query_attempts);
    let result = state.owner.query(tenant, query).await;
    if matches!(&result, Err(CoordinatorError::Busy)) {
        increment(&state.counters.query_overloaded);
    }
    Ok(Json(result?))
}

async fn schema_status(
    State(state): State<Arc<ServerState>>,
    Extension(tenant): Extension<TenantContext>,
) -> Result<Json<crate::SchemaStatus>, ApiError> {
    Ok(Json(state.owner.schema_status(tenant).await?))
}

async fn deploy_schema(
    State(state): State<Arc<ServerState>>,
    Extension(tenant): Extension<TenantContext>,
    body: Result<Json<crate::SchemaDeployment>, JsonRejection>,
) -> Result<Json<crate::SchemaReceipt>, ApiError> {
    let Json(request) = body.map_err(ApiError::invalid_json)?;
    Ok(Json(state.owner.deploy_schema(tenant, request).await?))
}

async fn stage_schema(
    State(state): State<Arc<ServerState>>,
    Extension(tenant): Extension<TenantContext>,
    body: Result<Json<crate::SchemaDeployment>, JsonRejection>,
) -> Result<(StatusCode, Json<crate::SchemaStage>), ApiError> {
    let Json(request) = body.map_err(ApiError::invalid_json)?;
    Ok((
        StatusCode::ACCEPTED,
        Json(state.owner.stage_schema(tenant, request).await?),
    ))
}
async fn schema_stage(
    State(state): State<Arc<ServerState>>,
    Extension(tenant): Extension<TenantContext>,
    Query(request): Query<StageRequest>,
) -> Result<Json<crate::SchemaStage>, ApiError> {
    Ok(Json(
        state
            .owner
            .schema_stage(tenant, request.request_id, false)
            .await?,
    ))
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StageRequest {
    request_id: String,
}
async fn cancel_schema_stage(
    State(state): State<Arc<ServerState>>,
    Extension(tenant): Extension<TenantContext>,
    body: Result<Json<StageRequest>, JsonRejection>,
) -> Result<Json<crate::SchemaStage>, ApiError> {
    let Json(request) = body.map_err(ApiError::invalid_json)?;
    Ok(Json(
        state
            .owner
            .schema_stage(tenant, request.request_id, true)
            .await?,
    ))
}

async fn subscribe(
    State(state): State<Arc<ServerState>>,
    uri: axum::http::Uri,
    upgrade: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    if uri.query().is_some() {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_input",
            "WebSocket credentials and cursors are not accepted in URLs",
        ));
    }
    let permit = state.sockets.clone().try_acquire_owned().map_err(|_| {
        increment(&state.counters.socket_limit_rejected);
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "overloaded",
            "too many WebSocket connections",
        )
    })?;
    Ok(upgrade
        .max_message_size(8192)
        .max_frame_size(8192)
        .read_buffer_size(8192)
        .write_buffer_size(0)
        .max_write_buffer_size(MAX_WIRE_BYTES * 2)
        .on_upgrade(move |socket| async move {
            let _permit = permit;
            increment(&state.counters.socket_sessions);
            socket_session(state, socket).await
        }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SubscribeRequest {
    #[serde(rename = "type")]
    kind: String,
    protocol_version: u32,
    token: String,
    query: TimeseriesQuery,
}

async fn send(socket: &mut WebSocket, value: Value, deadline: Duration) -> bool {
    let text = value.to_string();
    send_text(socket, text, deadline).await
}

async fn send_text(socket: &mut WebSocket, text: String, deadline: Duration) -> bool {
    if text.len() > MAX_WIRE_BYTES {
        let error = ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "result_too_large",
            "subscription result exceeds 4 MiB; narrow the query",
        );
        let _ = timeout(
            deadline,
            socket.send(Message::Text(error.wire().to_string().into())),
        )
        .await;
        close(socket, 1009, "result too large", deadline).await;
        return false;
    }
    send_before_deadline(socket.send(Message::Text(text.into())), deadline).await
}

async fn send_before_deadline<E>(
    sending: impl std::future::Future<Output = Result<(), E>>,
    deadline: Duration,
) -> bool {
    matches!(timeout(deadline, sending).await, Ok(Ok(())))
}

// A cancelled partial data frame must not be followed by another write on the
// same transport. Both callers return immediately on false and drop the socket.
async fn send_data(
    state: &ServerState,
    socket: &mut WebSocket,
    value: Value,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    // Finish synchronous encoding before observing send-stage liveness. Check
    // shutdown afterwards so it cannot be lost while encoding monopolizes a poll.
    let text = value.to_string();
    if *shutdown.borrow() {
        return false;
    }
    struct Active<'a>(&'a AtomicU64);
    impl Drop for Active<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Relaxed);
        }
    }
    increment(&state.data_sends);
    let _active = Active(&state.data_sends);
    tokio::select! {
        biased;
        _ = shutdown.changed() => false,
        sent = send_text(socket, text, state.options.send_timeout) => sent,
    }
}

async fn close(socket: &mut WebSocket, code: u16, reason: &'static str, deadline: Duration) {
    let _ = timeout(
        deadline,
        socket.send(Message::Close(Some(CloseFrame {
            code,
            reason: reason.into(),
        }))),
    )
    .await;
}

async fn fail(socket: &mut WebSocket, error: ApiError, deadline: Duration) {
    let code = if error.status.is_server_error() {
        1011
    } else {
        1008
    };
    let _ = send(socket, error.wire(), deadline).await;
    close(socket, code, "subscription ended", deadline).await;
}

enum SocketReadError {
    Overloaded,
    Closed,
}

/// Continue observing socket teardown while a native evaluation is in flight.
/// Leaving this function drops the evaluation future and its cancellation guard.
async fn socket_read<T>(
    state: &ServerState,
    socket: &mut WebSocket,
    shutdown: &mut watch::Receiver<bool>,
    refreshing: bool,
    last_pong: &mut Instant,
    read: impl std::future::Future<Output = Result<T, CoordinatorError>>,
) -> Result<T, SocketReadError> {
    increment(if refreshing {
        &state.counters.refresh_attempts
    } else {
        &state.counters.setup_attempts
    });
    let mut read = Box::pin(timeout(state.options.http_timeout, read));
    loop {
        if *shutdown.borrow() {
            drop(read);
            close(
                socket,
                1001,
                "server shutting down",
                state.options.send_timeout,
            )
            .await;
            return Err(SocketReadError::Closed);
        }
        tokio::select! {
            _ = shutdown.changed() => {
                drop(read);
                close(socket, 1001, "server shutting down", state.options.send_timeout).await;
                return Err(SocketReadError::Closed);
            }
            result = &mut read => {
                drop(read);
                match result {
                    Ok(Ok(result)) => return Ok(result),
                    Ok(Err(error)) => {
                        match &error {
                            CoordinatorError::Busy => increment(if refreshing { &state.counters.refresh_overloaded } else { &state.counters.setup_overloaded }),
                            CoordinatorError::ReadDeadlineExceeded => increment(&state.counters.socket_native_deadlines),
                            CoordinatorError::Database(_) => increment(&state.counters.socket_database_errors),
                            _ => {},
                        }
                        if refreshing && matches!(error, CoordinatorError::Busy) {
                            return Err(SocketReadError::Overloaded);
                        }
                        fail(socket, error.into(), state.options.send_timeout).await;
                    }
                    Err(_) => {
                        increment(&state.counters.socket_transport_deadlines);
                        fail(socket, ApiError::new(StatusCode::GATEWAY_TIMEOUT, "deadline_exceeded", "subscription evaluation timed out"), state.options.send_timeout).await;
                    }
                }
                return Err(SocketReadError::Closed);
            }
            incoming = socket.recv() => match incoming {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => { increment(&state.counters.socket_peer_closed); return Err(SocketReadError::Closed); },
                Some(Ok(Message::Ping(payload))) => {
                    if !matches!(timeout(state.options.send_timeout, socket.send(Message::Pong(payload))).await, Ok(Ok(()))) { return Err(SocketReadError::Closed); }
                }
                Some(Ok(Message::Pong(_))) => { *last_pong = Instant::now(); increment(&state.counters.socket_pongs); },
                _ => {
                    drop(read);
                    fail(socket, ApiError::new(StatusCode::BAD_REQUEST, "invalid_message", "one subscription is supported per connection; reconnect to change it"), state.options.send_timeout).await;
                    return Err(SocketReadError::Closed);
                }
            }
        }
    }
}

async fn socket_session(state: Arc<ServerState>, mut socket: WebSocket) {
    let mut shutdown = state.shutdown.subscribe();
    let already_shutting_down = *shutdown.borrow();
    if already_shutting_down {
        close(
            &mut socket,
            1001,
            "server shutting down",
            state.options.send_timeout,
        )
        .await;
        return;
    }
    let hello = tokio::select! {
        _ = shutdown.changed() => return,
        message = timeout(state.options.handshake_timeout, socket.recv()) => message,
    };
    let request = match hello {
        Ok(Some(Ok(Message::Text(text)))) => serde_json::from_str::<SubscribeRequest>(&text).ok(),
        _ => None,
    };
    let Some(request) = request.filter(|request| {
        request.kind == "subscribe" && request.protocol_version == PROTOCOL_VERSION
    }) else {
        fail(
            &mut socket,
            ApiError::new(
                StatusCode::BAD_REQUEST,
                "invalid_subscription",
                "send a version 1 subscribe message before the authentication deadline",
            ),
            state.options.send_timeout,
        )
        .await;
        return;
    };
    let tenant = match state.auth.authenticate(&request.token, Permission::Read) {
        Ok(tenant) => tenant,
        Err(error) => {
            fail(&mut socket, error.into(), state.options.send_timeout).await;
            return;
        }
    };
    drop(request.token);
    // Watch before initial evaluation. Mark notification versions BEFORE a
    // refresh, never afterwards: a commit during evaluation must stay unseen.
    let mut commits = state.owner.notifications();
    let mut last_pong = Instant::now();
    let Ok((mut subscription, initial)) = socket_read(
        &state,
        &mut socket,
        &mut shutdown,
        false,
        &mut last_pong,
        state.owner.subscribe(tenant, request.query),
    )
    .await
    else {
        return;
    };
    let mut last_sent = initial.fresh_through_commit.clone();
    let first_frame = json!({"type":"snapshot", "protocolVersion":PROTOCOL_VERSION,"reset":true,"result":initial});
    drop(initial);
    if !send_data(&state, &mut socket, first_frame, &mut shutdown).await {
        increment(&state.counters.data_send_failures);
        return;
    }
    let mut heartbeat = tokio::time::interval_at(
        Instant::now() + state.options.heartbeat_interval,
        state.options.heartbeat_interval,
    );
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
    last_pong = Instant::now();
    let mut pending_since = None;
    let mut retry_at = Instant::now();
    loop {
        tokio::select! {
            _ = shutdown.changed() => { close(&mut socket, 1001, "server shutting down", state.options.send_timeout).await; return; }
            changed = commits.changed() => {
                if changed.is_err() { fail(&mut socket, ApiError::unavailable(), state.options.send_timeout).await; return; }
                if pending_since.is_none() { pending_since = Some(Instant::now()); retry_at = Instant::now(); }
            }
            _ = tokio::time::sleep_until(retry_at), if pending_since.is_some() => {
                if pending_since.unwrap().elapsed() >= state.options.http_timeout {
                    increment(&state.counters.refresh_admission_timeouts);
                    fail(&mut socket, CoordinatorError::Busy.into(), state.options.send_timeout).await; return;
                }
                // Mark before evaluation, never after. Busy attempts retain the
                // original cursor and a dirty flag even if no more writes arrive.
                drop(commits.borrow_and_update());
                let (updated, result) = match socket_read(&state, &mut socket, &mut shutdown, true, &mut last_pong, state.owner.refresh(subscription.clone())).await {
                    Ok(result) => result,
                    Err(SocketReadError::Closed) => return,
                    Err(SocketReadError::Overloaded) => {
                        increment(&state.counters.refresh_deferred);
                        retry_at = Instant::now() + Duration::from_millis(50);
                        continue;
                    }
                };
                pending_since = None;
                subscription = updated;
                let head = subscription.fresh_through_commit();
                if head == last_sent { continue; }
                let message = match result {
                    Some(result) => json!({"type":"update","protocolVersion":PROTOCOL_VERSION,"result":result}),
                    None => json!({"type":"advance","protocolVersion":PROTOCOL_VERSION,"freshThroughCommit":head}),
                };
                if !send_data(&state, &mut socket, message, &mut shutdown).await { increment(&state.counters.data_send_failures); return; }
                last_sent = head;
            }
            _ = heartbeat.tick() => {
                if last_pong.elapsed() > state.options.heartbeat_interval * 2 {
                    increment(&state.counters.heartbeat_expired);
                    close(&mut socket, 1001, "heartbeat expired", state.options.send_timeout).await; return;
                }
                if !matches!(timeout(state.options.send_timeout, socket.send(Message::Ping(Vec::new().into()))).await, Ok(Ok(()))) { return; }
            }
            incoming = socket.recv() => match incoming {
                Some(Ok(Message::Pong(_))) => { last_pong = Instant::now(); increment(&state.counters.socket_pongs); },
                Some(Ok(Message::Ping(payload))) => {
                    if !matches!(timeout(state.options.send_timeout, socket.send(Message::Pong(payload))).await, Ok(Ok(()))) { return; }
                }
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => { increment(&state.counters.socket_peer_closed); return; },
                _ => { fail(&mut socket, ApiError::new(StatusCode::BAD_REQUEST, "invalid_message", "one subscription is supported per connection; reconnect to change it"), state.options.send_timeout).await; return; }
            }
        }
    }
}

#[cfg(test)]
mod read_tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use tokio::sync::oneshot;

    mod stress;
    mod tcp;

    const KEY: &str = "synthetic-read-cancellation-test-key-0000";

    struct Fixture {
        owner: Coordinator,
        worker: crate::DatabaseWorker,
        server: AnalyticsServer,
        stop: oneshot::Sender<()>,
        task: tokio::task::JoinHandle<std::io::Result<()>>,
        client: reqwest::Client,
        address: std::net::SocketAddr,
        writes: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Fixture {
        async fn start(read_timeout: Duration, http_timeout: Duration) -> Self {
            Self::with_heartbeat(read_timeout, http_timeout, Duration::from_secs(20)).await
        }

        async fn with_heartbeat(
            read_timeout: Duration,
            http_timeout: Duration,
            heartbeat_interval: Duration,
        ) -> Self {
            Self::configured(
                read_timeout,
                ServerOptions {
                    http_timeout,
                    heartbeat_interval,
                    ..ServerOptions::default()
                },
                None,
            )
            .await
        }

        async fn configured(
            read_timeout: Duration,
            options: ServerOptions,
            send_buffer: Option<u32>,
        ) -> Self {
            Self::configured_at(":memory:", read_timeout, options, send_buffer).await
        }

        async fn configured_at(
            path: impl AsRef<std::path::Path>,
            read_timeout: Duration,
            options: ServerOptions,
            send_buffer: Option<u32>,
        ) -> Self {
            let (owner, worker) =
                Coordinator::start_with_read_timeout(path, 8, read_timeout).unwrap();
            let auth = AuthConfig::from_json(
                json!({"keys":[{"token":KEY,"tenantId":"one","permissions":["read"]}]})
                    .to_string()
                    .as_bytes(),
            )
            .unwrap();
            let server = AnalyticsServer::with_options(owner.clone(), auth, options).unwrap();
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            if let Some(bytes) = send_buffer {
                socket.set_send_buffer_size(bytes).unwrap();
            }
            socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let listener = socket.listen(128).unwrap();
            let address = listener.local_addr().unwrap();
            let writes = Arc::new(std::sync::atomic::AtomicUsize::new(usize::MAX));
            let listener = tcp::Listener::new(listener, writes.clone());
            let router = server.router();
            let (stop, stopped) = oneshot::channel();
            let task = tokio::spawn(async move {
                axum::serve(listener, router)
                    .with_graceful_shutdown(async {
                        let _ = stopped.await;
                    })
                    .await
            });
            let client = reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap();
            Self {
                owner,
                worker,
                server,
                stop,
                task,
                client,
                address,
                writes,
            }
        }

        fn query(&self) -> reqwest::RequestBuilder {
            self.client
                .post(format!("http://{}/v1/query", self.address))
                .bearer_auth(KEY)
                .json(&json!({"fromMs":0,"toMs":60000}))
        }

        async fn socket(
            &self,
        ) -> tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        > {
            let (mut socket, _) =
                tokio_tungstenite::connect_async(format!("ws://{}/v1/subscribe", self.address))
                    .await
                    .unwrap();
            socket.send(tokio_tungstenite::tungstenite::Message::Text(json!({"type":"subscribe","protocolVersion":1,"token":KEY,"query":{"fromMs":0,"toMs":60000}}).to_string().into())).await.unwrap();
            socket
        }

        async fn finish(self) {
            self.server.shutdown();
            self.stop.send(()).unwrap();
            timeout(Duration::from_secs(5), self.task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            self.worker.shutdown().await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_and_http_deadlines_return_redacted_errors_and_reads_recover() {
        for native_first in [true, false] {
            let fixture = Fixture::start(
                Duration::from_secs(if native_first { 1 } else { 30 }),
                if native_first {
                    Duration::from_secs(5)
                } else {
                    Duration::from_millis(500)
                },
            )
            .await;
            let ready = fixture.owner.slow_next_read();
            let request = fixture.query();
            let running = tokio::spawn(async move { request.send().await.unwrap() });
            timeout(Duration::from_secs(5), ready)
                .await
                .unwrap()
                .unwrap();
            let response = running.await.unwrap();
            assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
            let wire: Value = response.json().await.unwrap();
            assert_eq!(wire["error"]["code"], "deadline_exceeded");
            if native_first {
                assert_eq!(
                    wire["error"]["message"],
                    "analytical read deadline exceeded"
                );
            }
            assert!(!wire.to_string().contains("sin("));
            assert_eq!(
                fixture.query().send().await.unwrap().status(),
                StatusCode::OK
            );
            if native_first {
                let ready = fixture.owner.slow_next_read();
                let mut socket = fixture.socket().await;
                timeout(Duration::from_secs(5), ready)
                    .await
                    .unwrap()
                    .unwrap();
                let message = timeout(Duration::from_secs(5), socket.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                let wire: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
                assert_eq!(wire["type"], "error");
                assert_eq!(wire["error"]["code"], "deadline_exceeded");
                socket.close(None).await.ok();
            }
            fixture.finish().await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn websocket_disconnect_interrupts_initial_and_refresh_evaluations() {
        let fixture = Fixture::start(Duration::from_secs(30), Duration::from_secs(10)).await;
        // If closing a socket leaves its native work running, both workers fill
        // and the third iteration cannot enter its snapshot within this fixture.
        for (index, refreshing) in [false, true, false, true].into_iter().enumerate() {
            let (mut socket, ready) = if refreshing {
                let mut socket = fixture.socket().await;
                let message = timeout(Duration::from_secs(5), socket.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(message.to_text().unwrap()).unwrap()["type"],
                    "snapshot"
                );
                let ready = fixture.owner.slow_next_read();
                fixture
                    .owner
                    .ingest(
                        TenantContext::new("one").unwrap(),
                        format!("request-{index}"),
                        vec![Event {
                            event_id: format!("event-{index}"),
                            subject_id: "subject".into(),
                            event: "visit".into(),
                            event_time_ms: 0,
                            amount_micros: None,
                            properties: Default::default(),
                        }],
                    )
                    .await
                    .unwrap();
                (socket, ready)
            } else {
                let ready = fixture.owner.slow_next_read();
                (fixture.socket().await, ready)
            };
            timeout(Duration::from_secs(5), ready)
                .await
                .unwrap()
                .unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            socket.close(None).await.unwrap();
        }
        assert_eq!(
            fixture.query().send().await.unwrap().status(),
            StatusCode::OK
        );
        fixture.finish().await;
    }

    async fn saturate_reads(
        fixture: &Fixture,
    ) -> (
        Vec<std::sync::mpsc::Sender<()>>,
        Vec<oneshot::Receiver<Result<crate::QueryResult, CoordinatorError>>>,
    ) {
        let held = vec![
            fixture.owner.hold_test_read().await,
            fixture.owner.hold_test_read().await,
        ];
        let queued = (0..4)
            .map(|_| {
                fixture
                    .owner
                    .enqueue_test_read(TenantContext::new("one").unwrap())
            })
            .collect();
        (held, queued)
    }

    async fn write(fixture: &Fixture, id: &str) {
        fixture
            .owner
            .ingest(
                TenantContext::new("one").unwrap(),
                id.into(),
                vec![Event {
                    event_id: id.into(),
                    subject_id: "user".into(),
                    event: "visit".into(),
                    event_time_ms: 1,
                    amount_micros: Some(7),
                    properties: Default::default(),
                }],
            )
            .await
            .unwrap();
    }

    async fn wait_for_deferral(fixture: &Fixture) {
        timeout(Duration::from_secs(5), async {
            while fixture
                .server
                .state
                .counters
                .refresh_deferred
                .load(std::sync::atomic::Ordering::Relaxed)
                == 0
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn overloaded_refresh_retains_socket_cursor_and_retries_without_another_notification() {
        let fixture = Fixture::start(Duration::from_secs(30), Duration::from_secs(5)).await;
        let mut socket = fixture.socket().await;
        let initial = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(initial.to_text().unwrap()).unwrap()["result"]["freshThroughCommit"],
            "0"
        );
        let (held, queued) = saturate_reads(&fixture).await;
        write(&fixture, "first").await;
        wait_for_deferral(&fixture).await;
        write(&fixture, "second").await; // Coalesce while the original cursor remains dirty.
        for release in held {
            release.send(()).unwrap();
        }
        for result in queued {
            result.await.unwrap().unwrap();
        }
        // There are no further writes. A consumed watch notification must not
        // cause a missed update; retry is driven by the retained dirty flag.
        let message = timeout(Duration::from_secs(5), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let wire: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
        assert_eq!(wire["type"], "update");
        assert_eq!(wire["result"]["freshThroughCommit"], "2");
        assert_eq!(wire["result"]["rows"][0]["count"], "2");
        assert_eq!(wire["result"]["rows"][0]["totalAmountMicros"], "14");
        assert_eq!(
            fixture.server.telemetry_snapshot()["counters"]["socket_sessions"],
            1
        );
        socket.close(None).await.ok();
        fixture.finish().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn persistent_refresh_admission_overload_closes_after_the_bounded_retry_window() {
        let fixture = Fixture::start(Duration::from_secs(30), Duration::from_millis(300)).await;
        let mut socket = fixture.socket().await;
        socket.next().await.unwrap().unwrap();
        let (held, queued) = saturate_reads(&fixture).await;
        write(&fixture, "first").await;
        wait_for_deferral(&fixture).await;
        let message = timeout(Duration::from_secs(5), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let wire: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
        assert_eq!(wire["type"], "error");
        assert_eq!(wire["error"]["code"], "overloaded");
        assert_eq!(
            fixture.server.telemetry_snapshot()["counters"]["refresh_admission_timeouts"],
            1
        );
        for release in held {
            release.send(()).unwrap();
        }
        for result in queued {
            result.await.unwrap().unwrap();
        }
        socket.close(None).await.ok();
        fixture.finish().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pong_during_queued_refresh_keeps_heartbeat_live_and_silent_peer_still_expires() {
        use tokio_tungstenite::tungstenite::Message as Frame;
        let fixture = Fixture::with_heartbeat(
            Duration::from_secs(30),
            Duration::from_secs(10),
            Duration::from_secs(1),
        )
        .await;
        let mut socket = fixture.socket().await;
        socket.next().await.unwrap().unwrap();
        socket.send(Frame::Pong(Vec::new().into())).await.unwrap();
        let first = fixture.owner.hold_test_read().await;
        socket.send(Frame::Pong(Vec::new().into())).await.unwrap();
        let second = fixture.owner.hold_test_read().await;
        write(&fixture, "heartbeat-refresh").await;
        timeout(Duration::from_secs(5), async {
            while fixture
                .server
                .state
                .counters
                .refresh_attempts
                .load(std::sync::atomic::Ordering::Relaxed)
                == 0
                || fixture
                    .server
                    .state
                    .counters
                    .socket_pongs
                    .load(std::sync::atomic::Ordering::Relaxed)
                    < 2
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // The evaluation helper owns recv while a refresh waits for a worker.
        // Cross the old timestamp's grace period before acknowledging a Ping.
        tokio::time::sleep(Duration::from_millis(2500)).await;
        socket.send(Frame::Pong(Vec::new().into())).await.unwrap();
        timeout(Duration::from_secs(5), async {
            while fixture
                .server
                .state
                .counters
                .socket_pongs
                .load(std::sync::atomic::Ordering::Relaxed)
                < 3
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        first.send(()).unwrap();
        second.send(()).unwrap();
        // A healthy session must publish its update and then another Ping,
        // rather than closing against the obsolete pre-evaluation timestamp.
        let mut update = false;
        timeout(Duration::from_secs(5), async {
            loop {
                match socket.next().await.unwrap().unwrap() {
                    Frame::Text(text) => {
                        assert_eq!(
                            serde_json::from_str::<Value>(&text).unwrap()["type"],
                            "update"
                        );
                        update = true;
                    }
                    Frame::Ping(payload) if update => {
                        socket.send(Frame::Pong(payload)).await.unwrap();
                        break;
                    }
                    Frame::Ping(payload) => {
                        socket.send(Frame::Pong(payload)).await.unwrap();
                    }
                    other => panic!("healthy peer unexpectedly closed: {other:?}"),
                }
            }
        })
        .await
        .unwrap();
        assert!(update);
        timeout(Duration::from_secs(5), async {
            while fixture
                .server
                .state
                .counters
                .socket_pongs
                .load(std::sync::atomic::Ordering::Relaxed)
                < 4
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            fixture.server.telemetry_snapshot()["counters"]["heartbeat_expired"],
            0
        );
        // Stop receiving, so tungstenite cannot automatically answer new Pings.
        timeout(Duration::from_secs(5), async {
            while fixture.server.telemetry_snapshot()["counters"]["heartbeat_expired"] == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            fixture.server.telemetry_snapshot()["counters"]["socket_sessions"],
            1
        );
        drop(socket);
        fixture.finish().await;
    }
}
