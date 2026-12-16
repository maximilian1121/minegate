use std::{
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use serde_json::{Value, json};
use tokio::{
    io::{
        AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf, copy_bidirectional_with_sizes,
    },
    net::{TcpListener, TcpStream},
    time::timeout,
};

use crate::state::State;

const HANDSHAKE_LIMIT: usize = 128 * 1024;
const PACKET_TIMEOUT: Duration = Duration::from_secs(10);
const TUNNEL_BUFFER: usize = 64 * 1024;

#[derive(Clone, Copy)]
enum Intent {
    Status,
    Login,
}

struct Handshake<'a> {
    protocol: i32,
    address: &'a str,
    intent: Intent,
}

pub async fn serve(listener: TcpListener, state: Arc<State>) -> io::Result<()> {
    loop {
        let (stream, peer) = listener.accept().await?;
        let state = state.clone();
        tokio::spawn(async move {
            if let Err(error) = handle_client(stream, state).await {
                tracing::debug!(%peer, %error, "Minecraft connection closed");
            }
        });
    }
}

async fn handle_client(mut client: TcpStream, state: Arc<State>) -> io::Result<()> {
    client.set_nodelay(true)?;
    let (prefix, packet) =
        timeout(PACKET_TIMEOUT, read_packet(&mut client, HANDSHAKE_LIMIT)).await??;
    let handshake = parse_handshake(&packet)?;
    let config = &state.config;
    let Some(subdomain) = subdomain(handshake.address, &config.root_domain) else {
        let reason = format!(
            "§cCould not connect you to Minegate!§r\nYou must join via a subdomain§r\nExample: play.{}",
            config.root_domain
        );
        return fallback(
            &mut client,
            &handshake,
            &config.root_domain_motd,
            config.root_domain_icon.as_deref(),
            &reason,
        )
        .await;
    };

    let Some(route) = state.route(subdomain.as_str()) else {
        return fallback(
            &mut client,
            &handshake,
            &config.not_found_motd,
            config.not_found_icon.as_deref(),
            &config.not_found_motd,
        )
        .await;
    };

    let login = matches!(handshake.intent, Intent::Login);
    let offline = config.server_offline_motd.replace("%s", &subdomain);
    let Some((backend, _connection)) = state.select_backend(route, login).await else {
        return fallback(
            &mut client,
            &handshake,
            &offline,
            config.server_offline_icon.as_deref(),
            &offline,
        )
        .await;
    };
    if !login && state.ping(&backend).await.is_none() {
        return fallback(
            &mut client,
            &handshake,
            &offline,
            config.server_offline_icon.as_deref(),
            &offline,
        )
        .await;
    }

    let Ok(Ok(mut server)) = timeout(
        Duration::from_secs(5),
        TcpStream::connect(backend.endpoint()),
    )
    .await
    else {
        return fallback(
            &mut client,
            &handshake,
            &offline,
            config.server_offline_icon.as_deref(),
            "Failed to connect to backend server",
        )
        .await;
    };
    server.set_nodelay(true)?;
    timeout(PACKET_TIMEOUT, async {
        server.write_all(&prefix).await?;
        server.write_all(&packet).await
    })
    .await??;

    if login {
        tracing::info!(route = ?subdomain, backend = ?backend.endpoint(), "Minecraft login forwarded");
    }
    let traffic = state.tunnel(&subdomain);
    let mut client = CountWrites {
        stream: client,
        count: &traffic.received,
    };
    let mut server = CountWrites {
        stream: server,
        count: &traffic.sent,
    };
    let result =
        copy_bidirectional_with_sizes(&mut client, &mut server, TUNNEL_BUFFER, TUNNEL_BUFFER).await;
    if login {
        tracing::info!(route = ?subdomain, "Minecraft tunnel closed");
    }
    result?;
    Ok(())
}

fn subdomain(address: &str, root: &str) -> Option<String> {
    let address = address.split('\0').next()?.split("///").next()?;
    let address = address.trim_end_matches('.').to_lowercase();
    let suffix = format!(".{}", root.trim_end_matches('.').to_lowercase());
    address
        .strip_suffix(&suffix)
        .filter(|label| !label.is_empty())
        .map(str::to_owned)
}

async fn fallback(
    client: &mut TcpStream,
    handshake: &Handshake<'_>,
    motd: &str,
    icon: Option<&str>,
    login_reason: &str,
) -> io::Result<()> {
    timeout(PACKET_TIMEOUT, async {
        match handshake.intent {
            Intent::Login => write_json(client, &json!({"text": login_reason})).await,
            Intent::Status => {
                let (_, request) = read_packet(client, 5).await?;
                let mut fields = request.as_slice();
                if parse_varint(&mut fields)? != 0 || !fields.is_empty() {
                    return Err(invalid_packet());
                }
                let mut status = json!({
                    "version": {"name": "1.20.4", "protocol": handshake.protocol},
                    "players": {"max": 0, "online": 0},
                    "description": {"text": motd},
                });
                if let Some(icon) = icon.filter(|icon| !icon.is_empty()) {
                    status["favicon"] = json!(icon);
                }
                write_json(client, &status).await?;

                let (_, ping) = match read_packet(client, 13).await {
                    Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
                    result => result?,
                };
                let mut payload = ping.as_slice();
                if parse_varint(&mut payload)? != 1 || payload.len() != 8 {
                    return Err(invalid_packet());
                }
                write_packet(client, &ping).await
            }
        }
    })
    .await?
}

fn parse_handshake(packet: &[u8]) -> io::Result<Handshake<'_>> {
    let mut data = packet;
    if parse_varint(&mut data)? != 0 {
        return Err(invalid_packet());
    }
    let protocol = parse_varint(&mut data)?;
    let length = usize::try_from(parse_varint(&mut data)?).map_err(|_| invalid_packet())?;
    let (address, rest) = data.split_at_checked(length).ok_or_else(invalid_packet)?;
    let address = std::str::from_utf8(address).map_err(|_| invalid_packet())?;
    // The client port is forwarded as-is, including for clients behind another proxy.
    let mut data = rest.get(2..).ok_or_else(invalid_packet)?;
    let intent = match parse_varint(&mut data)? {
        1 => Intent::Status,
        2 => Intent::Login,
        _ => return Err(invalid_packet()),
    };
    if !data.is_empty() {
        return Err(invalid_packet());
    }
    Ok(Handshake {
        protocol,
        address,
        intent,
    })
}

async fn read_packet(stream: &mut TcpStream, limit: usize) -> io::Result<(Vec<u8>, Vec<u8>)> {
    let mut prefix = Vec::with_capacity(5);
    for _ in 0..5 {
        let byte = stream.read_u8().await?;
        prefix.push(byte);
        if byte & 0x80 == 0 {
            let size = parse_varint(&mut prefix.as_slice())?;
            let size = usize::try_from(size).map_err(|_| invalid_packet())?;
            if size == 0 || size > limit {
                return Err(invalid_packet());
            }
            let mut packet = vec![0; size];
            stream.read_exact(&mut packet).await?;
            return Ok((prefix, packet));
        }
    }
    Err(invalid_packet())
}

fn parse_varint(data: &mut &[u8]) -> io::Result<i32> {
    let mut value = 0u32;
    for shift in (0..32).step_by(7) {
        let (&byte, rest) = data.split_first().ok_or_else(invalid_packet)?;
        *data = rest;
        if shift == 28 && byte > 0x0f {
            break;
        }
        value |= u32::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value as i32);
        }
    }
    Err(invalid_packet())
}

fn push_length(value: usize, output: &mut Vec<u8>) -> io::Result<()> {
    let mut value = u32::try_from(value)
        .ok()
        .filter(|value| *value <= i32::MAX as u32)
        .ok_or_else(invalid_packet)?;
    while value >= 128 {
        output.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    output.push(value as u8);
    Ok(())
}

fn invalid_packet() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Minecraft packet")
}

async fn write_json(stream: &mut TcpStream, value: &Value) -> io::Result<()> {
    let json = serde_json::to_vec(value)?;
    let mut packet = Vec::with_capacity(json.len() + 6);
    packet.push(0);
    push_length(json.len(), &mut packet)?;
    packet.extend(json);
    write_packet(stream, &packet).await
}

async fn write_packet(stream: &mut TcpStream, packet: &[u8]) -> io::Result<()> {
    let mut length = Vec::with_capacity(5);
    push_length(packet.len(), &mut length)?;
    stream.write_all(&length).await?;
    stream.write_all(packet).await
}

struct CountWrites<'a> {
    stream: TcpStream,
    count: &'a AtomicU64,
}

impl AsyncRead for CountWrites<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buffer)
    }
}

impl AsyncWrite for CountWrites<'_> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = std::task::ready!(Pin::new(&mut self.stream).poll_write(cx, bytes))?;
        self.count.fetch_add(written as u64, Ordering::Relaxed);
        Poll::Ready(Ok(written))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}
