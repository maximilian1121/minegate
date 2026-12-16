mod api;
mod config;
mod logs;
mod metrics;
mod minecraft;
mod state;
mod udp;

use anyhow::{Context, Result};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<()> {
    use tracing_subscriber::prelude::*;
    tracing_subscriber::registry()
        .with(logs::DashboardLogs)
        .with(tracing_subscriber::fmt::layer())
        .with(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("minegate=info".parse()?),
        )
        .init();

    let path = config::config_path();
    let config = config::load(&path)?;
    let minecraft = TcpListener::bind((config.mc_listen_host.as_str(), config.mc_listen_port))
        .await
        .context("bind Minecraft listener")?;
    let http = TcpListener::bind((config.api_listen_host.as_str(), config.api_listen_port))
        .await
        .context("bind HTTP listener")?;
    let state = state::State::new(config, path).await?;

    tracing::info!(minecraft = %minecraft.local_addr()?, api = %http.local_addr()?, root_domain = %state.config.root_domain, "Minegate listening");
    tokio::select! {
        result = minecraft::serve(minecraft, state.clone()) => result.context("Minecraft listener")?,
        result = axum::serve(http, api::router(state)) => result.context("HTTP listener")?,
        result = shutdown() => result?,
    }
    Ok(())
}

async fn shutdown() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result?,
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;

    tracing::info!("shutting down");
    Ok(())
}
