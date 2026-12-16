use std::{
    collections::{BTreeMap, HashMap},
    fmt, io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        Arc, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result};
use serde::Serialize;
use tokio::{
    net::{UdpSocket, lookup_host},
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet},
    time::{Instant, sleep_until, timeout},
};
use utoipa::ToSchema;

use crate::config::{self, Protocol, Route, UdpRoute};

const DATAGRAM_BUFFER: usize = 65_536;
const QUEUE_DEPTH: usize = 4;
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

pub struct Relay {
    listener: Arc<UdpSocket>,
    backend: SocketAddr,
    max_sessions: usize,
    idle_timeout: Duration,
}

#[derive(Debug)]
pub enum PrepareError {
    Invalid(String),
    Conflict(String),
}

impl fmt::Display for PrepareError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(detail) | Self::Conflict(detail) => formatter.write_str(detail),
        }
    }
}

impl std::error::Error for PrepareError {}

pub struct PreparedRoute {
    config: UdpRoute,
    relay: Relay,
}

struct ActiveRoute {
    config: UdpRoute,
    listener: Arc<UdpSocket>,
    active_sessions: Arc<AtomicUsize>,
    task: Option<(oneshot::Sender<()>, JoinHandle<()>)>,
}

#[derive(Serialize, ToSchema)]
pub struct RouteStatus {
    /// Whether the relay is running. UDP backend health is application-specific.
    pub running: bool,
    /// Number of client addresses currently assigned a relay socket.
    active_sessions: usize,
}

impl ActiveRoute {
    fn status(&self) -> RouteStatus {
        let running = self
            .task
            .as_ref()
            .is_some_and(|(_, task)| !task.is_finished());
        RouteStatus {
            running,
            active_sessions: if running {
                self.active_sessions.load(Ordering::Relaxed)
            } else {
                0
            },
        }
    }
}

impl PreparedRoute {
    fn start(self) -> ActiveRoute {
        let (stop, shutdown) = oneshot::channel();
        let active_sessions = Arc::new(AtomicUsize::new(0));
        let listener = self.relay.listener.clone();
        let name = self.config.name.clone();
        let sessions = active_sessions.clone();
        tracing::info!(route = %name, local = ?listener.local_addr(), backend = %self.relay.backend, "UDP relay listening");
        let task = tokio::spawn(async move {
            if let Err(error) = self.relay.run(shutdown, sessions).await {
                tracing::error!(route = %name, %error, "UDP relay stopped");
            }
        });
        ActiveRoute {
            config: self.config,
            listener,
            active_sessions,
            task: Some((stop, task)),
        }
    }
}

#[derive(Default)]
pub struct Router {
    routes: RwLock<BTreeMap<String, ActiveRoute>>,
}

pub fn listeners(routes: &[Route]) -> Result<Vec<UdpRoute>, PrepareError> {
    let mut listeners = Vec::new();
    let mut keys = std::collections::HashSet::new();
    for route in routes {
        let mut endpoints = std::collections::HashSet::new();
        for b in &route.backends {
            if !endpoints.insert((b.protocol, b.endpoint())) {
                return Err(PrepareError::Conflict(format!(
                    "Duplicate backend {}:{} in {}",
                    b.host, b.port, route.subdomain
                )));
            }
            if b.protocol == Protocol::Tcp {
                if b.listen_host.is_some()
                    || b.listen_port.is_some()
                    || b.max_sessions.is_some()
                    || b.idle_timeout_seconds.is_some()
                {
                    return Err(PrepareError::Invalid(
                        "Listener and session settings require protocol udp".into(),
                    ));
                }
                continue;
            }
            let name = b.listener_key();
            if !keys.insert(name.clone()) {
                return Err(PrepareError::Conflict(format!(
                    "Duplicate UDP listener {name}"
                )));
            }
            listeners.push(UdpRoute {
                name,
                listen_host: b.listen_host.clone().unwrap_or_else(|| "0.0.0.0".into()),
                listen_port: b.listen_port.unwrap_or(b.port),
                backend_host: b.host.clone(),
                backend_port: b.port,
                max_sessions: b.max_sessions.unwrap_or_else(config::udp_session_limit),
                idle_timeout_seconds: b
                    .idle_timeout_seconds
                    .unwrap_or_else(config::udp_idle_timeout),
            });
        }
    }
    Ok(listeners)
}

impl Router {
    pub async fn start(config: Vec<UdpRoute>) -> Result<Self> {
        let router = Self::default();
        for route in config {
            let name = route.name.clone();
            let prepared = router
                .prepare(route)
                .await
                .with_context(|| format!("configure UDP route '{name}'"))?;
            router.replace(name, Some(prepared)).await;
        }
        Ok(router)
    }

    pub fn config(&self) -> Vec<UdpRoute> {
        self.routes
            .read()
            .unwrap()
            .values()
            .map(|route| route.config.clone())
            .collect()
    }

    pub fn status(&self, name: &str) -> Option<RouteStatus> {
        self.routes
            .read()
            .unwrap()
            .get(name)
            .map(ActiveRoute::status)
    }

    pub async fn prepare(&self, config: UdpRoute) -> Result<PreparedRoute, PrepareError> {
        if config.listen_host.trim().is_empty() || config.backend_host.trim().is_empty() {
            return Err(PrepareError::Invalid(
                "Listen and backend hosts are required".into(),
            ));
        }
        if config.listen_port == 0 || config.backend_port == 0 {
            return Err(PrepareError::Invalid(
                "Listen and backend ports must be between 1 and 65535".into(),
            ));
        }
        if config.max_sessions == 0 {
            return Err(PrepareError::Invalid(
                "max_sessions must be positive".into(),
            ));
        }
        let idle_timeout = Duration::from_secs(config.idle_timeout_seconds);
        if idle_timeout.is_zero() || Instant::now().checked_add(idle_timeout).is_none() {
            return Err(PrepareError::Invalid(
                "idle_timeout_seconds must be positive and representable".into(),
            ));
        }

        let existing_listener = self
            .routes
            .read()
            .unwrap()
            .get(&config.name)
            .filter(|current| {
                current.config.listen_host == config.listen_host
                    && current.config.listen_port == config.listen_port
            })
            .map(|current| current.listener.clone());
        let listener = match existing_listener {
            Some(listener) => listener,
            None => {
                let endpoint = (config.listen_host.as_str(), config.listen_port);
                let detail = || format!("UDP listener {}:{}", endpoint.0, endpoint.1);
                let socket = timeout(LOOKUP_TIMEOUT, UdpSocket::bind(endpoint))
                    .await
                    .map_err(|_| PrepareError::Invalid(format!("Timed out binding {}", detail())))?
                    .map_err(|error| {
                        if error.kind() == io::ErrorKind::AddrInUse {
                            PrepareError::Conflict(format!("{} is already in use", detail()))
                        } else {
                            PrepareError::Invalid(format!("Could not bind {}: {error}", detail()))
                        }
                    })?;
                Arc::new(socket)
            }
        };

        let backend_host = (config.backend_host.as_str(), config.backend_port);
        let backend = timeout(LOOKUP_TIMEOUT, lookup_host(backend_host))
            .await
            .ok()
            .and_then(Result::ok)
            .and_then(|mut addresses| addresses.next())
            .ok_or_else(|| {
                PrepareError::Invalid(format!(
                    "Could not resolve UDP backend {}:{}",
                    backend_host.0, backend_host.1
                ))
            })?;
        let local = listener
            .local_addr()
            .map_err(|error| PrepareError::Invalid(error.to_string()))?;
        if backend.ip().is_unspecified() {
            return Err(PrepareError::Invalid(
                "UDP backend must use a destination address".into(),
            ));
        }
        if local.port() == backend.port()
            && (local.ip() == backend.ip()
                || (local.ip().is_unspecified() && backend.ip().is_loopback()))
        {
            return Err(PrepareError::Invalid(format!(
                "UDP listener {local} would forward to itself at {backend}"
            )));
        }
        let relay = Relay {
            listener,
            backend,
            max_sessions: config.max_sessions,
            idle_timeout,
        };
        Ok(PreparedRoute { config, relay })
    }

    pub async fn replace(&self, name: String, next: Option<PreparedRoute>) -> Option<RouteStatus> {
        let previous = self
            .routes
            .write()
            .unwrap()
            .get_mut(&name)
            .and_then(|route| route.task.take());
        if let Some((stop, task)) = previous {
            let _ = stop.send(());
            let _ = task.await;
        }
        let mut routes = self.routes.write().unwrap();
        match next {
            Some(route) => {
                let active = route.start();
                let status = active.status();
                routes.insert(name, active);
                Some(status)
            }
            None => {
                routes.remove(&name);
                None
            }
        }
    }
}

impl Relay {
    async fn run(
        self,
        mut stop: oneshot::Receiver<()>,
        active_sessions: Arc<AtomicUsize>,
    ) -> Result<()> {
        let mut sessions = HashMap::<SocketAddr, mpsc::Sender<Vec<u8>>>::new();
        let mut workers = JoinSet::new();
        let mut datagram = vec![0; DATAGRAM_BUFFER];

        loop {
            tokio::select! {
                biased;
                _ = &mut stop => {
                    workers.shutdown().await;
                    return Ok(());
                }
                finished = workers.join_next(), if !workers.is_empty() => {
                    if let Some(result) = finished {
                        sessions.remove(&result.context("UDP session task failed")?);
                        active_sessions.store(sessions.len(), Ordering::Relaxed);
                    }
                }
                packet = self.listener.recv_from(&mut datagram) => {
                    let (length, client) = match packet {
                        Ok(packet) => packet,
                        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => continue,
                        Err(error) => return Err(error).context("receive UDP datagram"),
                    };
                    if let Some(session) = sessions.get(&client) {
                        if let Ok(permit) = session.try_reserve() {
                            permit.send(datagram[..length].to_vec());
                        }
                    } else if sessions.len() < self.max_sessions {
                        let (send, receive) = mpsc::channel(QUEUE_DEPTH);
                        send.try_send(datagram[..length].to_vec())
                            .expect("new UDP session queue has room");
                        sessions.insert(client, send);
                        active_sessions.store(sessions.len(), Ordering::Relaxed);
                        let listener = self.listener.clone();
                        let backend = self.backend;
                        let idle_timeout = self.idle_timeout;
                        workers.spawn(async move {
                            if let Err(error) = session(listener, client, backend, receive, idle_timeout).await {
                                tracing::debug!(%client, %backend, %error, "UDP session closed");
                            }
                            client
                        });
                    }
                }
            }
        }
    }
}

async fn session(
    listener: Arc<UdpSocket>,
    client: SocketAddr,
    backend: SocketAddr,
    mut inbound: mpsc::Receiver<Vec<u8>>,
    idle_timeout: Duration,
) -> io::Result<()> {
    let wildcard = match backend.ip() {
        IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
    };
    let upstream = UdpSocket::bind((wildcard, 0)).await?;
    upstream.connect(backend).await?;
    let mut reply = vec![0; DATAGRAM_BUFFER];
    let idle = sleep_until(Instant::now() + idle_timeout);
    tokio::pin!(idle);

    loop {
        tokio::select! {
            _ = &mut idle => return Ok(()),
            packet = inbound.recv() => {
                let Some(packet) = packet else { return Ok(()); };
                upstream.send(&packet).await?;
                idle.as_mut().reset(Instant::now() + idle_timeout);
            }
            length = upstream.recv(&mut reply) => {
                listener.send_to(&reply[..length?], client).await?;
            }
        }
    }
}
