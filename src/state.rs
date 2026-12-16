use std::{
    collections::{BTreeMap, HashMap},
    path::PathBuf,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use futures_util::{StreamExt, stream};
use rand::{Rng, distr::weighted::WeightedIndex, prelude::*};
use serde::Serialize;
use tokio::{
    net::TcpStream,
    sync::{Mutex as AsyncMutex, Semaphore},
    time::timeout,
};

use crate::{
    config::{self, Backend, Config, Protocol, Route, Strategy},
    udp,
};

type Endpoint = (String, u16);
type BackendKey = (String, Endpoint);

#[derive(Default)]
struct Selection {
    connections: HashMap<BackendKey, usize>,
    round_robin: HashMap<String, usize>,
}

pub struct Connection {
    state: Arc<State>,
    key: BackendKey,
}

impl Drop for Connection {
    fn drop(&mut self) {
        let mut selection = self.state.selection.lock().unwrap();
        if let Some(count) = selection.connections.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                selection.connections.remove(&self.key);
            }
        }
    }
}

#[derive(Default)]
pub struct TunnelBytes {
    pub sent: AtomicU64,
    pub received: AtomicU64,
}

#[derive(Default)]
struct Traffic {
    counters: BTreeMap<String, Arc<TunnelBytes>>,
    previous: BTreeMap<String, (u64, u64)>,
    last_sample: Option<Instant>,
}

#[derive(Default, Serialize)]
pub struct RouteTraffic {
    bytes_sent: u64,
    bytes_recv: u64,
    bytes_sent_rate: f64,
    bytes_recv_rate: f64,
}

#[derive(Default, Serialize)]
pub struct Throughput {
    total_bytes_sent: u64,
    total_bytes_recv: u64,
    bytes_sent_rate: f64,
    bytes_recv_rate: f64,
    bytes_sent_rate_human: String,
    bytes_recv_rate_human: String,
    per_route: BTreeMap<String, RouteTraffic>,
}

pub struct State {
    pub config: Config,
    pub udp: udp::Router,
    pub started_at: Instant,
    config_path: PathBuf,
    routes: RwLock<Vec<Route>>,
    config_write: AsyncMutex<()>,
    selection: Mutex<Selection>,
    probes: Mutex<HashMap<Endpoint, (Instant, Option<f64>)>>,
    probe_slots: Semaphore,
    traffic: Mutex<Traffic>,
}

impl State {
    pub async fn new(mut config: Config, config_path: PathBuf) -> anyhow::Result<Arc<Self>> {
        let mut routes: Vec<Route> = Vec::new();
        for route in std::mem::take(&mut config.routes) {
            if let Some(index) = route_index(&routes, &route.subdomain) {
                routes[index] = route;
            } else {
                routes.push(route);
            }
        }
        let udp = udp::Router::start(udp::listeners(&routes)?).await?;
        Ok(Arc::new(Self {
            config,
            udp,
            started_at: Instant::now(),
            config_path,
            routes: RwLock::new(routes),
            config_write: AsyncMutex::new(()),
            selection: Mutex::new(Selection::default()),
            probes: Mutex::new(HashMap::new()),
            probe_slots: Semaphore::new(8),
            traffic: Mutex::new(Traffic::default()),
        }))
    }

    pub fn route(&self, subdomain: &str) -> Option<Route> {
        let routes = self.routes.read().unwrap();
        route_index(&routes, subdomain).map(|index| routes[index].clone())
    }

    pub fn routes(&self) -> Vec<Route> {
        self.routes.read().unwrap().clone()
    }

    pub async fn edit_routes<T, E>(
        &self,
        edit: impl FnOnce(&mut Vec<Route>) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<anyhow::Error> + From<udp::PrepareError>,
    {
        let _write = self.config_write.lock().await;
        let mut routes = self.routes();
        let result = edit(&mut routes)?;
        let mut current = self
            .udp
            .config()
            .into_iter()
            .map(|r| (r.name.clone(), r))
            .collect::<HashMap<_, _>>();
        let mut changes = Vec::new();
        for listener in udp::listeners(&routes)? {
            let name = listener.name.clone();
            if current.remove(&name).as_ref() != Some(&listener)
                || !self.udp.status(&name).is_some_and(|s| s.running)
            {
                changes.push((name, self.udp.prepare(listener).await?));
            }
        }
        self.save(&routes).await?;
        for name in current.into_keys() {
            self.udp.replace(name, None).await;
        }
        for (name, prepared) in changes {
            self.udp.replace(name, Some(prepared)).await;
        }
        *self.routes.write().unwrap() = routes;
        Ok(result)
    }

    async fn save(&self, routes: &[Route]) -> anyhow::Result<()> {
        let mut config = self.config.clone();
        config.routes = routes.to_vec();
        let path = self.config_path.clone();
        tokio::task::spawn_blocking(move || config::save(&path, &config)).await?
    }

    // A pending refresh must not stall live metrics. Keep the previous result
    // during the connection timeout, then report unknown if it is too old.
    pub fn cached_ping(&self, backend: &Backend) -> Option<Option<f64>> {
        self.probes
            .lock()
            .unwrap()
            .get(&(backend.host.clone(), backend.port))
            .filter(|(time, _)| time.elapsed() < Duration::from_secs(8))
            .map(|(_, ping)| *ping)
    }

    pub async fn ping(&self, backend: &Backend) -> Option<f64> {
        let endpoint = (backend.host.clone(), backend.port);
        let _permit = self.probe_slots.acquire().await.expect("semaphore is open");
        if let Some(&(time, ping)) = self.probes.lock().unwrap().get(&endpoint)
            && time.elapsed() < Duration::from_secs(5)
        {
            return ping;
        }

        let start = Instant::now();
        let ping = timeout(
            Duration::from_secs(2),
            TcpStream::connect(backend.endpoint()),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .map(|_| start.elapsed().as_secs_f64() * 1000.0);
        let mut probes = self.probes.lock().unwrap();
        probes.retain(|_, (last_check, _)| last_check.elapsed() < Duration::from_secs(8));
        probes.insert(endpoint, (Instant::now(), ping));
        ping
    }

    pub async fn select_backend(
        self: &Arc<Self>,
        mut route: Route,
        login: bool,
    ) -> Option<(Backend, Option<Connection>)> {
        route.backends.retain(|b| b.protocol == Protocol::Tcp);
        let strategy = route.load_balance.strategy;
        let mut candidates = if login || matches!(strategy, Strategy::LeastPing) {
            stream::iter(route.backends)
                .map(|backend| async {
                    let ping = self.ping(&backend).await;
                    (backend, ping)
                })
                .buffered(8)
                .filter(|(_, ping)| std::future::ready(ping.is_some()))
                .collect::<Vec<_>>()
                .await
        } else {
            route
                .backends
                .into_iter()
                .map(|backend| (backend, None))
                .collect()
        };

        let subdomain = route.subdomain.to_lowercase();
        let mut selection = self.selection.lock().unwrap();
        let index = match candidates.len() {
            0 => return None,
            1 => 0,
            count => match strategy {
                Strategy::RoundRobin => {
                    let next = selection.round_robin.entry(subdomain.clone()).or_default();
                    let index = *next % count;
                    *next = next.wrapping_add(1);
                    index
                }
                Strategy::LeastConnections => candidates
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, (backend, _))| {
                        selection
                            .connections
                            .get(&backend_key(&subdomain, backend))
                            .copied()
                            .unwrap_or(0)
                    })
                    .map_or(0, |(index, _)| index),
                Strategy::LeastPing => candidates
                    .iter()
                    .enumerate()
                    .min_by(|(_, (_, left)), (_, (_, right))| {
                        left.unwrap_or(f64::INFINITY)
                            .total_cmp(&right.unwrap_or(f64::INFINITY))
                    })
                    .map_or(0, |(index, _)| index),
                Strategy::WeightedRandom => {
                    let mut rng = rand::rng();
                    WeightedIndex::new(
                        candidates
                            .iter()
                            .map(|(backend, _)| backend.weight.max(0) as u128),
                    )
                    .map_or_else(
                        |_| rand::rng().random_range(0..count),
                        |weights| weights.sample(&mut rng),
                    )
                }
                Strategy::Random => rand::rng().random_range(0..count),
            },
        };

        let (backend, _) = candidates.swap_remove(index);
        let connection = login.then(|| {
            let key = backend_key(&subdomain, &backend);
            *selection.connections.entry(key.clone()).or_default() += 1;
            Connection {
                state: self.clone(),
                key,
            }
        });
        Some((backend, connection))
    }

    pub fn backend_connections(&self, subdomain: &str, backend: &Backend) -> usize {
        self.selection
            .lock()
            .unwrap()
            .connections
            .get(&backend_key(&subdomain.to_lowercase(), backend))
            .copied()
            .unwrap_or(0)
    }

    pub fn route_connections(&self, subdomain: &str) -> usize {
        let subdomain = subdomain.to_lowercase();
        self.selection
            .lock()
            .unwrap()
            .connections
            .iter()
            .filter_map(|((route, _), &count)| (route == &subdomain).then_some(count))
            .sum()
    }

    pub fn tunnel(&self, subdomain: &str) -> Arc<TunnelBytes> {
        self.traffic
            .lock()
            .unwrap()
            .counters
            .entry(subdomain.to_lowercase())
            .or_default()
            .clone()
    }

    pub fn throughput(&self) -> Throughput {
        let mut traffic = self.traffic.lock().unwrap();
        let mut result = Throughput::default();
        let now = Instant::now();
        let elapsed = traffic.last_sample.map(|last| (now - last).as_secs_f64());
        let mut snapshot = BTreeMap::new();
        for (subdomain, counters) in &traffic.counters {
            let bytes_sent = counters.sent.load(Ordering::Relaxed);
            let bytes_recv = counters.received.load(Ordering::Relaxed);
            snapshot.insert(subdomain.clone(), (bytes_sent, bytes_recv));
            result.total_bytes_sent += bytes_sent;
            result.total_bytes_recv += bytes_recv;
            if let Some(seconds) = elapsed.filter(|seconds| *seconds > 0.0) {
                let (previous_sent, previous_recv) =
                    traffic.previous.get(subdomain).copied().unwrap_or_default();
                let sent_rate = (bytes_sent - previous_sent) as f64 / seconds;
                let recv_rate = (bytes_recv - previous_recv) as f64 / seconds;
                result.bytes_sent_rate += sent_rate;
                result.bytes_recv_rate += recv_rate;
                result.per_route.insert(
                    subdomain.clone(),
                    RouteTraffic {
                        bytes_sent,
                        bytes_recv,
                        bytes_sent_rate: round_rate(sent_rate),
                        bytes_recv_rate: round_rate(recv_rate),
                    },
                );
            }
        }
        traffic.previous = snapshot;
        traffic.last_sample = Some(now);
        result.bytes_sent_rate = round_rate(result.bytes_sent_rate);
        result.bytes_recv_rate = round_rate(result.bytes_recv_rate);
        result.bytes_sent_rate_human = format_rate(result.bytes_sent_rate);
        result.bytes_recv_rate_human = format_rate(result.bytes_recv_rate);
        result
    }
}

pub fn route_index(routes: &[Route], subdomain: &str) -> Option<usize> {
    let key = subdomain.to_lowercase();
    routes
        .iter()
        .position(|route| route.subdomain.to_lowercase() == key)
}

fn backend_key(subdomain: &str, backend: &Backend) -> BackendKey {
    (subdomain.to_owned(), (backend.host.clone(), backend.port))
}

fn round_rate(value: f64) -> f64 {
    (value * 10.0).round() / 10.0
}

fn format_rate(mut rate: f64) -> String {
    for unit in ["B/s", "KB/s", "MB/s", "GB/s"] {
        if rate.abs() < 1024.0 {
            return format!("{rate:.1} {unit}");
        }
        rate /= 1024.0;
    }
    format!("{rate:.1} TB/s")
}
