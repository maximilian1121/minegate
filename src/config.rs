use std::{
    collections::HashSet,
    env, fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Strategy {
    #[default]
    RoundRobin,
    LeastConnections,
    LeastPing,
    WeightedRandom,
    Random,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, ToSchema)]
pub struct LoadBalance {
    #[serde(default)]
    pub strategy: Strategy,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    #[default]
    Tcp,
    Udp,
}

#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
pub struct Backend {
    #[serde(default)]
    pub protocol: Protocol,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listen_host: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listen_port: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_sessions: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_timeout_seconds: Option<u64>,
    pub host: String,
    #[serde(default = "minecraft_port")]
    pub port: u16,
    #[serde(default = "default_weight")]
    pub weight: i64,
    #[serde(default)]
    pub priority: i64,
}

impl Backend {
    pub fn listener_key(&self) -> String {
        format!(
            "{}:{}",
            self.listen_host.as_deref().unwrap_or("0.0.0.0"),
            self.listen_port.unwrap_or(self.port)
        )
    }

    pub fn endpoint(&self) -> (&str, u16) {
        (&self.host, self.port)
    }
}

fn minecraft_port() -> u16 {
    25565
}

fn default_weight() -> i64 {
    1
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize, ToSchema)]
pub struct UdpRoute {
    #[serde(default)]
    #[schema(
        required = true,
        example = "voice-chat",
        pattern = "^[a-z0-9][a-z0-9_-]{0,62}$"
    )]
    pub name: String,
    #[schema(example = "0.0.0.0")]
    pub listen_host: String,
    #[schema(minimum = 1, example = 24454)]
    pub listen_port: u16,
    #[schema(example = "192.168.1.100")]
    pub backend_host: String,
    #[schema(minimum = 1, example = 24454)]
    pub backend_port: u16,
    #[serde(default = "udp_session_limit")]
    #[schema(minimum = 1, default = 256)]
    pub max_sessions: usize,
    #[serde(default = "udp_idle_timeout")]
    #[schema(minimum = 1, default = 60)]
    pub idle_timeout_seconds: u64,
}

impl UdpRoute {
    pub fn has_valid_name(&self) -> bool {
        let mut bytes = self.name.bytes();
        let alphanumeric = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
        self.name.len() <= 63
            && bytes.next().is_some_and(alphanumeric)
            && bytes.all(|byte| alphanumeric(byte) || matches!(byte, b'-' | b'_'))
    }
}

fn name_udp_routes(routes: &mut [UdpRoute]) -> Result<()> {
    let mut names = HashSet::new();
    for route in routes.iter().filter(|route| !route.name.is_empty()) {
        ensure!(
            route.has_valid_name(),
            "invalid UDP route name '{}'",
            route.name
        );
        ensure!(
            names.insert(route.name.clone()),
            "duplicate UDP route name '{}'",
            route.name
        );
    }
    for route in routes.iter_mut().filter(|route| route.name.is_empty()) {
        let prefix = format!("udp-{}", route.listen_port);
        let mut name = prefix.clone();
        let mut suffix = 2;
        while !names.insert(name.clone()) {
            name = format!("{prefix}-{suffix}");
            suffix += 1;
        }
        route.name = name;
    }
    Ok(())
}

pub fn udp_session_limit() -> usize {
    256
}

pub fn udp_idle_timeout() -> u64 {
    60
}

#[derive(Clone, Debug, Serialize)]
pub struct Route {
    pub subdomain: String,
    pub backends: Vec<Backend>,
    pub load_balance: LoadBalance,
}

#[derive(Deserialize, ToSchema)]
#[serde(untagged)]
pub enum LoadBalanceInput {
    Strategy(Strategy),
    Settings(LoadBalance),
}

impl From<LoadBalanceInput> for LoadBalance {
    fn from(input: LoadBalanceInput) -> Self {
        match input {
            LoadBalanceInput::Strategy(strategy) => Self { strategy },
            LoadBalanceInput::Settings(settings) => settings,
        }
    }
}

#[derive(Deserialize)]
struct ConfigRoute {
    subdomain: String,
    backends: Option<Vec<Backend>>,
    load_balance: Option<LoadBalanceInput>,
    host: Option<String>,
    #[serde(default = "minecraft_port")]
    port: u16,
}

impl From<ConfigRoute> for Route {
    fn from(route: ConfigRoute) -> Self {
        let mut backends = route.backends.unwrap_or_default();
        if backends.is_empty()
            && let Some(host) = route.host
        {
            backends.push(Backend {
                protocol: Protocol::Tcp,
                listen_host: None,
                listen_port: None,
                max_sessions: None,
                idle_timeout_seconds: None,
                host,
                port: route.port,
                weight: default_weight(),
                priority: 0,
            });
        }
        let load_balance = route
            .load_balance
            .map(LoadBalance::from)
            .unwrap_or_default();
        Self {
            subdomain: route.subdomain,
            backends,
            load_balance,
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct Config {
    pub root_domain: String,
    pub mc_listen_host: String,
    pub mc_listen_port: u16,
    pub api_listen_host: String,
    pub api_listen_port: u16,
    pub root_domain_motd: String,
    pub root_domain_icon: Option<String>,
    pub not_found_motd: String,
    pub not_found_icon: Option<String>,
    pub server_offline_motd: String,
    pub server_offline_icon: Option<String>,

    #[serde(skip_deserializing)]
    pub routes: Vec<Route>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            root_domain: "mc.example.net".into(),
            mc_listen_host: "0.0.0.0".into(),
            mc_listen_port: minecraft_port(),
            api_listen_host: "0.0.0.0".into(),
            api_listen_port: 8000,
            root_domain_motd: "§aWelcome to Minegate§r\n§fA fast §eRust §fserver router".into(),
            root_domain_icon: None,
            not_found_motd: "Server does not exist".into(),
            not_found_icon: None,
            server_offline_motd: "Server %s is offline!".into(),
            server_offline_icon: None,

            routes: Vec::new(),
        }
    }
}

pub fn config_path() -> PathBuf {
    env::var_os("MINEGATE_CONFIG")
        .filter(|path| !path.is_empty())
        .map_or_else(|| "config.yaml".into(), PathBuf::from)
}

#[derive(Deserialize)]
struct ConfigFile {
    #[serde(flatten)]
    settings: Config,
    #[serde(default)]
    routes: Vec<ConfigRoute>,
    #[serde(default)]
    udp_routes: Vec<UdpRoute>,
}

pub fn load(path: &Path) -> Result<Config> {
    match fs::read(path) {
        Ok(data) => {
            let file = serde_yaml_ng::from_slice::<Option<ConfigFile>>(&data)
                .with_context(|| format!("parse {}", path.display()))?;
            let Some(mut file) = file else {
                return Ok(Config::default());
            };
            let migrated =
                !file.udp_routes.is_empty() || file.routes.iter().any(|route| route.host.is_some());
            let mut config = file.settings;
            config.routes = file.routes.into_iter().map(Route::from).collect();
            name_udp_routes(&mut file.udp_routes)
                .with_context(|| format!("validate {}", path.display()))?;
            for udp in file.udp_routes {
                let backend = Backend {
                    protocol: Protocol::Udp,
                    host: udp.backend_host,
                    port: udp.backend_port,
                    listen_host: Some(udp.listen_host),
                    listen_port: Some(udp.listen_port),
                    max_sessions: Some(udp.max_sessions),
                    idle_timeout_seconds: Some(udp.idle_timeout_seconds),
                    weight: 1,
                    priority: 0,
                };
                if let Some(route) = config
                    .routes
                    .iter_mut()
                    .rev()
                    .find(|r| r.subdomain.eq_ignore_ascii_case(&udp.name))
                {
                    route.backends.push(backend);
                } else {
                    config.routes.push(Route {
                        subdomain: udp.name,
                        backends: vec![backend],
                        load_balance: LoadBalance::default(),
                    });
                }
            }
            if migrated {
                save(path, &config)?;
                tracing::info!("migrated legacy routes to multi-backend format");
            }
            Ok(config)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let config = Config::default();
            save(path, &config)?;
            Ok(config)
        }
        Err(error) => Err(error).with_context(|| format!("read {}", path.display())),
    }
}

pub fn save(path: &Path, config: &Config) -> Result<()> {
    let directory = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let data = serde_yaml_ng::to_string(config)?;
    (|| -> io::Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(directory)?;
        match fs::metadata(path) {
            Ok(metadata) => file.as_file().set_permissions(metadata.permissions())?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        file.write_all(data.as_bytes())?;
        file.as_file().sync_all()?;
        file.persist(path)?;
        Ok(())
    })()
    .with_context(|| format!("write {}", path.display()))
}
