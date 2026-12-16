use std::{convert::Infallible, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::{
        Path, Query, State, WebSocketUpgrade,
        rejection::JsonRejection,
        ws::{Message, WebSocket},
    },
    http::{HeaderValue, StatusCode, header::LOCATION},
    response::{Html, IntoResponse, Response, Sse, sse::Event},
    routing::{delete, get, post},
};
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tower_http::cors::CorsLayer;
use utoipa::{OpenApi, ToSchema};

use crate::{
    config::{Backend, LoadBalance, LoadBalanceInput, Protocol, Route, Strategy},
    metrics,
    state::{State as AppState, route_index},
};

use crate::udp::{PrepareError, RouteStatus};
impl From<PrepareError> for ApiError {
    fn from(error: PrepareError) -> Self {
        match error {
            PrepareError::Invalid(detail) => Self::invalid(detail),
            PrepareError::Conflict(detail) => Self::conflict(detail),
        }
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    let feed = Arc::new(metrics_feed(state.clone()));
    Router::new()
        .route("/", get(|| async { Html(include_str!("api/index.html")) }))
        .route("/events", get(events).layer(axum::Extension(feed.clone())))
        .route("/route", post(create_route))
        .route(
            "/route/{subdomain}",
            get(get_route).put(update_route).delete(delete_route),
        )
        .route("/route/{subdomain}/backend", post(add_backend))
        .route(
            "/route/{subdomain}/backend/{endpoint}",
            delete(remove_backend),
        )
        .route("/routes", get(list_routes))
        .route("/health", get(health))
        .route("/ws/status", get(websocket).layer(axum::Extension(feed)))
        .route("/openapi.json", get(|| async { Json(ApiDoc::openapi()) }))
        .route("/docs", get(|| async { Html(SWAGGER) }))
        .route("/redoc", get(|| async { Html(REDOC) }))
        .with_state(state)
        .layer(CorsLayer::permissive().expose_headers([LOCATION]))
}

#[derive(OpenApi)]
#[openapi(
    info(title = "Minegate API", version = "3.0.0"),
    paths(
        get_route,
        create_route,
        update_route,
        delete_route,
        add_backend,
        remove_backend,
        list_routes,
        events,
        health,
    ),
    components(schemas(
        Backend,
        Strategy,
        LoadBalance,
        LoadBalanceInput,
        CreateRoute,
        UpdateRoute,
        RouteResponse,
        BackendResponse,
        BackendStatus,
        Protocol,
        crate::udp::RouteStatus,
        ErrorBody
    ))
)]
struct ApiDoc;

const SWAGGER: &str = r##"<!doctype html>
<html lang="en"><meta charset="utf-8"><title>Minegate API</title>
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css">
<div id="swagger-ui"></div>
<script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
<script>SwaggerUIBundle({ url: "/openapi.json", dom_id: "#swagger-ui" });</script>
</html>"##;

const REDOC: &str = r#"<!doctype html>
<html lang="en"><meta charset="utf-8"><title>Minegate API</title>
<redoc spec-url="/openapi.json"></redoc>
<script src="https://cdn.jsdelivr.net/npm/redoc@2/bundles/redoc.standalone.js"></script>
</html>"#;

#[derive(Deserialize, ToSchema)]
struct CreateRoute {
    subdomain: String,
    #[serde(default)]
    backends: Vec<Backend>,
    load_balance: Option<LoadBalanceInput>,
}

#[derive(Deserialize, ToSchema)]
struct UpdateRoute {
    backends: Option<Vec<Backend>>,
    load_balance: Option<LoadBalanceInput>,
}

#[derive(Serialize, ToSchema)]
struct BackendStatus {
    #[serde(flatten)]
    backend: Backend,
    #[serde(skip_serializing_if = "Option::is_none")]
    online: Option<bool>,
    #[serde(flatten)]
    relay: Option<RouteStatus>,
    active_connections: usize,
}

#[derive(Serialize, ToSchema)]
struct BackendResponse {
    #[serde(flatten)]
    status: BackendStatus,
    ping_ms: Option<f64>,
}

#[derive(Serialize, ToSchema)]
struct RouteResponse {
    subdomain: String,
    backends: Vec<BackendResponse>,
    active_connections: usize,
    load_balance_strategy: Strategy,
}

struct ApiError(StatusCode, String);

#[derive(Serialize, ToSchema)]
struct ErrorBody {
    detail: String,
}

impl ApiError {
    fn missing_route(subdomain: &str) -> Self {
        Self(
            StatusCode::NOT_FOUND,
            format!("Route '{subdomain}' not found"),
        )
    }

    fn invalid(detail: impl Into<String>) -> Self {
        Self(StatusCode::UNPROCESSABLE_ENTITY, detail.into())
    }

    fn conflict(detail: String) -> Self {
        Self(StatusCode::CONFLICT, detail)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        tracing::warn!(status = self.0.as_u16(), detail = ?self.1, "API request rejected");
        (self.0, Json(ErrorBody { detail: self.1 })).into_response()
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(error: anyhow::Error) -> Self {
        tracing::error!(%error, "could not persist route changes");
        Self(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not save config".into(),
        )
    }
}

fn request<T>(body: Result<Json<T>, JsonRejection>) -> Result<T, ApiError> {
    body.map(|Json(body)| body)
        .map_err(|error| ApiError::invalid(error.body_text()))
}

async fn edit_routes<T: Send + 'static>(
    state: Arc<AppState>,
    action: &'static str,
    route: String,
    update: impl FnOnce(&mut Vec<Route>) -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    run_edit(async move {
        let result = state.edit_routes(update).await?;
        tracing::info!(action, route = ?route, "Route configuration saved");
        Ok(result)
    })
    .await
}

async fn run_edit<T: Send + 'static>(
    edit: impl Future<Output = Result<T, ApiError>> + Send + 'static,
) -> Result<T, ApiError> {
    // Let an in-progress config commit finish if the requesting client disconnects.
    tokio::spawn(edit)
        .await
        .map_err(|error| ApiError::from(anyhow::Error::from(error)))?
}

fn existing_route<'a>(routes: &'a mut [Route], subdomain: &str) -> Result<&'a mut Route, ApiError> {
    let index = route_index(routes, subdomain).ok_or_else(|| ApiError::missing_route(subdomain))?;
    Ok(&mut routes[index])
}

#[derive(Clone, Copy)]
enum ProbeMode {
    Cached,
    Refresh,
}

async fn backend_response(
    state: &AppState,
    subdomain: &str,
    backend: Backend,
    mode: ProbeMode,
) -> BackendResponse {
    if backend.protocol == Protocol::Udp {
        let relay = state.udp.status(&backend.listener_key());
        return BackendResponse {
            status: BackendStatus {
                backend,
                online: None,
                relay,
                active_connections: 0,
            },
            ping_ms: None,
        };
    }
    let probe = match mode {
        ProbeMode::Cached => state.cached_ping(&backend),
        ProbeMode::Refresh => Some(state.ping(&backend).await),
    };
    let ping_ms = probe.flatten();
    let active_connections = state.backend_connections(subdomain, &backend);
    BackendResponse {
        status: BackendStatus {
            backend,
            online: probe.map(|ping| ping.is_some()),
            relay: None,
            active_connections,
        },
        ping_ms,
    }
}

async fn route_response(state: &AppState, route: Route) -> RouteResponse {
    route_status(state, route, ProbeMode::Refresh).await
}

async fn route_status(state: &AppState, route: Route, mode: ProbeMode) -> RouteResponse {
    let backends: Vec<_> = stream::iter(route.backends)
        .map(|backend| backend_response(state, &route.subdomain, backend, mode))
        .buffered(8)
        .collect()
        .await;
    let active_connections = backends
        .iter()
        .map(|backend| backend.status.active_connections)
        .sum();
    RouteResponse {
        subdomain: route.subdomain,
        load_balance_strategy: route.load_balance.strategy,
        backends,
        active_connections,
    }
}

#[utoipa::path(get, path = "/route/{subdomain}", params(("subdomain" = String, Path)), responses((status = 200, body = RouteResponse), (status = 404)))]
async fn get_route(
    State(state): State<Arc<AppState>>,
    Path(subdomain): Path<String>,
) -> Result<Json<RouteResponse>, ApiError> {
    let route = state
        .route(&subdomain)
        .ok_or_else(|| ApiError::missing_route(&subdomain))?;
    Ok(Json(route_response(&state, route).await))
}

#[utoipa::path(post, path = "/route", request_body = CreateRoute, responses((status = 201, body = RouteResponse), (status = 409), (status = 422)))]
async fn create_route(
    State(state): State<Arc<AppState>>,
    body: Result<Json<CreateRoute>, JsonRejection>,
) -> Result<(StatusCode, Json<RouteResponse>), ApiError> {
    let body = request(body)?;
    let route = edit_routes(
        state.clone(),
        "create",
        body.subdomain.clone(),
        move |routes| {
            if route_index(routes, &body.subdomain).is_some() {
                return Err(ApiError::conflict(format!(
                    "Route '{}' already exists",
                    body.subdomain
                )));
            }
            if body.backends.is_empty() {
                return Err(ApiError::invalid("At least one backend is required"));
            }
            let route = Route {
                subdomain: body.subdomain,
                backends: body.backends,
                load_balance: body.load_balance.map(LoadBalance::from).unwrap_or_default(),
            };
            routes.push(route.clone());
            Ok(route)
        },
    )
    .await?;
    Ok((
        StatusCode::CREATED,
        Json(route_response(&state, route).await),
    ))
}

#[utoipa::path(put, path = "/route/{subdomain}", params(("subdomain" = String, Path)), request_body = UpdateRoute, responses((status = 200, body = RouteResponse), (status = 404), (status = 422)))]
async fn update_route(
    State(state): State<Arc<AppState>>,
    Path(subdomain): Path<String>,
    body: Result<Json<UpdateRoute>, JsonRejection>,
) -> Result<Json<RouteResponse>, ApiError> {
    let body = request(body)?;
    let route = edit_routes(state.clone(), "update", subdomain.clone(), move |routes| {
        let route = existing_route(routes, &subdomain)?;
        if let Some(backends) = body.backends {
            if backends.is_empty() {
                return Err(ApiError::invalid("At least one backend is required"));
            }
            route.backends = backends;
        }
        if let Some(load_balance) = body.load_balance {
            route.load_balance = load_balance.into();
        }
        Ok(route.clone())
    })
    .await?;
    Ok(Json(route_response(&state, route).await))
}

#[utoipa::path(delete, path = "/route/{subdomain}", params(("subdomain" = String, Path)), responses((status = 200, body = Value), (status = 404)))]
async fn delete_route(
    State(state): State<Arc<AppState>>,
    Path(subdomain): Path<String>,
) -> Result<Json<Value>, ApiError> {
    edit_routes(state, "delete", subdomain.clone(), move |routes| {
        let index =
            route_index(routes, &subdomain).ok_or_else(|| ApiError::missing_route(&subdomain))?;
        routes.remove(index);
        Ok(Json(
            json!({"message": format!("Route '{subdomain}' deleted")}),
        ))
    })
    .await
}

#[utoipa::path(post, path = "/route/{subdomain}/backend", params(("subdomain" = String, Path)), request_body = Backend, responses((status = 201, body = BackendResponse), (status = 404), (status = 409), (status = 422)))]
async fn add_backend(
    State(state): State<Arc<AppState>>,
    Path(subdomain): Path<String>,
    body: Result<Json<Backend>, JsonRejection>,
) -> Result<(StatusCode, Json<BackendResponse>), ApiError> {
    let backend = request(body)?;
    let (subdomain, backend) = edit_routes(
        state.clone(),
        "add_backend",
        subdomain.clone(),
        move |routes| {
            let route = existing_route(routes, &subdomain)?;
            if route.backends.iter().any(|current| {
                current.protocol == backend.protocol && current.endpoint() == backend.endpoint()
            }) {
                return Err(ApiError::conflict(format!(
                    "Backend {}:{} already exists",
                    backend.host, backend.port
                )));
            }
            route.backends.push(backend.clone());
            Ok((subdomain, backend))
        },
    )
    .await?;
    Ok((
        StatusCode::CREATED,
        Json(backend_response(&state, &subdomain, backend, ProbeMode::Refresh).await),
    ))
}

#[derive(Deserialize)]
struct BackendQuery {
    protocol: Option<Protocol>,
}

#[utoipa::path(delete, path = "/route/{subdomain}/backend/{endpoint}", params(("subdomain" = String, Path), ("endpoint" = String, Path, description = "Backend host:port"), ("protocol" = Option<Protocol>, Query)), responses((status = 200, body = Value), (status = 404), (status = 422)))]
async fn remove_backend(
    State(state): State<Arc<AppState>>,
    Query(query): Query<BackendQuery>,
    Path((subdomain, endpoint)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    let (host, port) = endpoint
        .rsplit_once(':')
        .and_then(|(host, port)| Some((host, port.parse::<u16>().ok()?)))
        .ok_or_else(|| ApiError::invalid("Backend endpoint must end with a valid port"))?;
    let host = host.to_owned();
    edit_routes(state, "remove_backend", subdomain.clone(), move |routes| {
        let route = existing_route(routes, &subdomain)?;
        let mut matches = route.backends.iter().enumerate().filter(|(_, b)| {
            b.endpoint() == (host.as_str(), port) && query.protocol.is_none_or(|p| p == b.protocol)
        });
        let Some((index, _)) = matches.next() else {
            return Err(ApiError(
                StatusCode::NOT_FOUND,
                format!("Backend {host}:{port} not found in route '{subdomain}'"),
            ));
        };
        if matches.next().is_some() {
            return Err(ApiError::invalid(
                "Specify ?protocol=tcp or ?protocol=udp for this endpoint",
            ));
        }
        route.backends.remove(index);
        if route.backends.is_empty() {
            return Err(ApiError::invalid(
                "Cannot remove the last backend. Delete the route instead.",
            ));
        }
        Ok(Json(
            json!({"message": format!("Backend {host}:{port} removed from route '{subdomain}'")}),
        ))
    })
    .await
}

#[derive(Clone, Copy, Default, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum RouteListFormat {
    #[default]
    Sse,
    Json,
}

#[derive(Deserialize)]
struct RouteListQuery {
    #[serde(default)]
    format: RouteListFormat,
}

#[utoipa::path(get, path = "/routes",
    params(("format" = Option<RouteListFormat>, Query, description = "Choose json for an array or sse for route events")),
    responses((status = 200, content(
        (Vec<RouteResponse> = "application/json"),
        (String = "text/event-stream")
    ), description = "Route array or one event per route followed by complete"))
)]
async fn list_routes(
    State(state): State<Arc<AppState>>,
    Query(query): Query<RouteListQuery>,
) -> Response {
    let routes = state.routes();
    if matches!(query.format, RouteListFormat::Json) {
        let routes = stream::iter(routes)
            .map(|route| route_response(&state, route))
            .buffered(8)
            .collect::<Vec<_>>()
            .await;
        return Json(routes).into_response();
    }
    let events = async_stream::stream! {
        for route in routes {
            let payload = route_response(&state, route).await;
            yield Ok::<_, Infallible>(Event::default().event("route").json_data(payload).expect("serializable route"));
        }
        yield Ok(Event::default().event("complete").data("[]"));
    };
    (
        [("x-accel-buffering", HeaderValue::from_static("no"))],
        Sse::new(events).keep_alive(axum::response::sse::KeepAlive::default()),
    )
        .into_response()
}

async fn status_data(state: &AppState, mode: ProbeMode) -> Value {
    let mut routes = Vec::new();
    let mut total_backends = 0;
    let mut online_backends = 0;
    let mut offline_backends = 0;
    let mut total_connections = 0;
    let mut responses = stream::iter(state.routes())
        .map(|route| route_status(state, route, mode))
        .buffered(8);
    while let Some(response) = responses.next().await {
        let active_connections = state.route_connections(&response.subdomain);
        total_backends += response.backends.len();
        total_connections += active_connections;
        let backends = response.backends;
        for backend in &backends {
            online_backends += usize::from(backend.status.online == Some(true));
            offline_backends += usize::from(backend.status.online == Some(false));
        }
        routes.push(json!({
            "subdomain": response.subdomain,
            "load_balance_strategy": response.load_balance_strategy,
            "backends": backends,
            "active_connections": active_connections,
        }));
    }
    let (process, system) = tokio::task::spawn_blocking(metrics::sample)
        .await
        .unwrap_or((Value::Null, Value::Null));
    let uptime = state.started_at.elapsed();
    let seconds = uptime.as_secs();
    let days = seconds / 86400;
    let hours = seconds % 86400 / 3600;
    let minutes = seconds % 3600 / 60;
    let seconds = seconds % 60;
    json!({
        "status": "ok",
        "root_domain": state.config.root_domain,
        "uptime": format!("{days}d {hours}h {minutes}m {seconds}s"),
        "uptime_seconds": uptime.as_secs_f64().round() as u64,
        "process": process,
        "system": system,
        "throughput": state.throughput(),
        "network": {
            "total_routes": routes.len(),
            "total_backends": total_backends,
            "online_backends": online_backends,
            "offline_backends": offline_backends,
            "total_connections": total_connections,
            "root_domain": state.config.root_domain,
        },
        "routes": routes,

    })
}

// Share one sample across dashboards so subscribers don't reset each other's rates.
type MetricsFeed = tokio::sync::watch::Receiver<Option<Arc<str>>>;

fn metrics_feed(state: Arc<AppState>) -> MetricsFeed {
    let (sender, receiver) = tokio::sync::watch::channel(None);
    tokio::spawn(async move {
        let mut probes = tokio::task::JoinSet::new();
        let mut interval = tokio::time::interval(Duration::from_millis(500));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = sender.closed() => break,
                _ = interval.tick() => {
                    if sender.receiver_count() > 1 {
                        // Only one probe pass at a time, regardless of subscriber count.
                        while probes.try_join_next().is_some() {}
                        if probes.is_empty() {
                            let state = state.clone();
                            probes.spawn(async move {
                                let tcp = state.routes().into_iter().flat_map(|r| r.backends)
                                    .filter(|b| b.protocol == Protocol::Tcp);
                                stream::iter(tcp).for_each_concurrent(8, |backend| {
                                    let state = &state;
                                    async move { state.ping(&backend).await; }
                                }).await;
                            });
                        }
                        let snapshot = status_data(&state, ProbeMode::Cached).await.to_string();
                        sender.send_replace(Some(Arc::from(snapshot)));
                    }
                }
            }
        }
    });
    receiver
}

#[utoipa::path(get, path = "/events", responses((status = 200, description = "Live health snapshots every 500 ms", body = String, content_type = "text/event-stream")))]
async fn events(axum::Extension(shared): axum::Extension<Arc<MetricsFeed>>) -> Response {
    let mut feed = shared.as_ref().clone();
    feed.mark_unchanged();
    let stream = async_stream::stream! {
        let mut last_logs = None;
        while feed.changed().await.is_ok() {
            let snapshot = feed.borrow_and_update().clone();
            if let Some(json) = snapshot {
                yield Ok::<_, Infallible>(Event::default().data(&*json));
                if let Some((revision, entries)) = crate::logs::changes_since(last_logs) {
                    last_logs = Some(revision);
                    yield Ok(Event::default().event("logs").json_data(entries).expect("serializable logs"));
                }
            }
        }
    };
    (
        [("x-accel-buffering", "no"), ("cache-control", "no-cache")],
        Sse::new(stream).keep_alive(axum::response::sse::KeepAlive::default()),
    )
        .into_response()
}

#[utoipa::path(get, path = "/health", responses((status = 200, body = Value)))]
async fn health(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(status_data(&state, ProbeMode::Refresh).await)
}

async fn websocket(
    axum::Extension(shared): axum::Extension<Arc<MetricsFeed>>,
    upgrade: WebSocketUpgrade,
) -> Response {
    upgrade.on_upgrade(move |socket| stream_status(socket, shared.as_ref().clone()))
}

async fn stream_status(mut socket: WebSocket, mut feed: MetricsFeed) {
    feed.mark_unchanged();
    loop {
        tokio::select! {
            changed = feed.changed() => {
                if changed.is_err() { break; }
                let snapshot = feed.borrow_and_update().clone();
                if let Some(text) = snapshot && socket.send(Message::Text(text.to_string().into())).await.is_err() {
                    break;
                }
            }
            message = socket.recv() => match message {
                None | Some(Err(_) | Ok(Message::Close(_))) => break,
                _ => {}
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config;
    use tokio::{net::UdpSocket, time::timeout};

    #[tokio::test]
    async fn mixed_route_relay_and_atomic_edits() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let backend = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = backend.local_addr().unwrap().port();
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let listen = UdpSocket::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        std::fs::write(
            &path,
            format!(
                "routes:
- subdomain: play
  backends: [{{host: 127.0.0.1, port: {port}}}]
udp_routes:
- name: play
  listen_host: 127.0.0.1
  listen_port: {}
  backend_host: 127.0.0.1
  backend_port: {port}
",
                listen.port()
            ),
        )
        .unwrap();
        let config = config::load(&path).unwrap();
        let saved = std::fs::read_to_string(&path).unwrap();
        assert!(!saved.contains("udp_routes"));
        assert_eq!(config::load(&path).unwrap().routes[0].backends.len(), 2);
        let state = AppState::new(config, path.clone()).await.unwrap();
        let route = state.route("play").unwrap();
        for _ in 0..2 {
            assert_eq!(
                state
                    .select_backend(route.clone(), false)
                    .await
                    .unwrap()
                    .0
                    .protocol,
                Protocol::Tcp
            );
        }
        let mut bad = route.backends.clone();
        bad[1].listen_port = Some(client.local_addr().unwrap().port());
        let result = update_route(
            State(state.clone()),
            Path("play".into()),
            Ok(Json(UpdateRoute {
                backends: Some(bad),
                load_balance: None,
            })),
        )
        .await;
        assert!(matches!(result, Err(ApiError(StatusCode::CONFLICT, _))));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), saved);
        timeout(Duration::from_secs(2), async {
            client.send_to(b"hello", listen).await.unwrap();
            let mut buf = [0; 16];
            let (n, peer) = backend.recv_from(&mut buf).await.unwrap();
            backend.send_to(&buf[..n], peer).await.unwrap();
            let n = client.recv(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"hello");
        })
        .await
        .unwrap();
        let response = serde_json::to_value(route_response(&state, route).await).unwrap();
        assert_eq!(response["backends"][1]["active_sessions"], 1);
        let remove = |protocol| {
            remove_backend(
                State(state.clone()),
                Query(BackendQuery { protocol }),
                Path(("play".into(), format!("127.0.0.1:{port}"))),
            )
        };
        assert!(remove(None).await.is_err());
        assert!(remove(Some(Protocol::Udp)).await.is_ok());
        assert_eq!(config::load(&path).unwrap().routes[0].backends.len(), 1);
        assert!(UdpSocket::bind(listen).await.is_ok());
    }
}
