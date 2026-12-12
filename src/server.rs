//! Authenticated transport for the fixed analytical API. This does not execute
//! application JavaScript, expose SQL, or promise parallel analytical execution.
use std::{sync::Arc, time::Duration};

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
            CoordinatorError::Busy => Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "overloaded",
                "database queue is full; retry later",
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
    Ok(Json(state.owner.query(tenant, query).await?))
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
    matches!(
        timeout(deadline, socket.send(Message::Text(text.into()))).await,
        Ok(Ok(()))
    )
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
    let (mut subscription, initial) = match timeout(
        state.options.http_timeout,
        state.owner.subscribe(tenant, request.query),
    )
    .await
    {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => {
            fail(&mut socket, error.into(), state.options.send_timeout).await;
            return;
        }
        Err(_) => {
            fail(
                &mut socket,
                ApiError::new(
                    StatusCode::GATEWAY_TIMEOUT,
                    "deadline_exceeded",
                    "subscription evaluation timed out",
                ),
                state.options.send_timeout,
            )
            .await;
            return;
        }
    };
    let mut last_sent = initial.fresh_through_commit.clone();
    let first_frame = json!({"type":"snapshot", "protocolVersion":PROTOCOL_VERSION,"reset":true,"result":initial});
    drop(initial);
    if !send(&mut socket, first_frame, state.options.send_timeout).await {
        return;
    }
    let mut heartbeat = tokio::time::interval_at(
        Instant::now() + state.options.heartbeat_interval,
        state.options.heartbeat_interval,
    );
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut last_pong = Instant::now();
    loop {
        tokio::select! {
            _ = shutdown.changed() => { close(&mut socket, 1001, "server shutting down", state.options.send_timeout).await; return; }
            changed = commits.changed() => {
                if changed.is_err() { fail(&mut socket, ApiError::unavailable(), state.options.send_timeout).await; return; }
                let (updated, result) = match timeout(state.options.http_timeout, state.owner.refresh(subscription)).await {
                    Ok(Ok(result)) => result,
                    Ok(Err(error)) => { fail(&mut socket, error.into(), state.options.send_timeout).await; return; }
                    Err(_) => { fail(&mut socket, ApiError::new(StatusCode::GATEWAY_TIMEOUT, "deadline_exceeded", "subscription evaluation timed out"), state.options.send_timeout).await; return; }
                };
                subscription = updated;
                let head = subscription.fresh_through_commit();
                if head == last_sent { continue; }
                let message = match result {
                    Some(result) => json!({"type":"update","protocolVersion":PROTOCOL_VERSION,"result":result}),
                    None => json!({"type":"advance","protocolVersion":PROTOCOL_VERSION,"freshThroughCommit":head}),
                };
                if !send(&mut socket, message, state.options.send_timeout).await { return; }
                last_sent = head;
            }
            _ = heartbeat.tick() => {
                if last_pong.elapsed() > state.options.heartbeat_interval * 2 {
                    close(&mut socket, 1001, "heartbeat expired", state.options.send_timeout).await; return;
                }
                if !matches!(timeout(state.options.send_timeout, socket.send(Message::Ping(Vec::new().into()))).await, Ok(Ok(()))) { return; }
            }
            incoming = socket.recv() => match incoming {
                Some(Ok(Message::Pong(_))) => last_pong = Instant::now(),
                Some(Ok(Message::Ping(payload))) => {
                    if !matches!(timeout(state.options.send_timeout, socket.send(Message::Pong(payload))).await, Ok(Ok(()))) { return; }
                }
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return,
                _ => { fail(&mut socket, ApiError::new(StatusCode::BAD_REQUEST, "invalid_message", "one subscription is supported per connection; reconnect to change it"), state.options.send_timeout).await; return; }
            }
        }
    }
}
