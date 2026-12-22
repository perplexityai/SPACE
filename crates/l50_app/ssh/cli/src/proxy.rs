//! Secret-free `ProxyCommand` WebSocket SSH byte relay.
//!
//! The SPACE API key comes from `SPACE_API_KEY` or the saved login, never from
//! argv or `~/.ssh/config`. Connects to `GET /v1/sandboxes/{sandbox_id}/ssh/relay`
//! over WebSocket and bridges stdin/stdout. OpenSSH verifies the host key against
//! the one in the certificate response, through `known_hosts`.

use std::os::fd::{AsFd, BorrowedFd};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nix::poll::{PollFd, PollFlags, PollTimeout, poll};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::Uri;
use tokio_tungstenite::tungstenite::http::header::{AUTHORIZATION, HeaderValue};
use tokio_tungstenite::tungstenite::{self, Message};

/// The relay URI for `api_url`. The URI is parsed once and the connection is
/// made to that parsed value, so the host that passed the plaintext check is
/// the host that receives the API key.
fn build_relay_ws_uri(api_url: &str, sandbox_id: &str) -> Result<Uri, String> {
    let base: Uri = api_url
        .trim()
        .trim_end_matches('/')
        .parse()
        .map_err(|error| format!("invalid api_url: {error}"))?;
    let authority = base
        .authority()
        .ok_or_else(|| "api_url must name a host".to_string())?;
    if authority.as_str().contains('@') {
        return Err("api_url must not contain a username or password".to_string());
    }
    if base.query().is_some() {
        return Err("api_url must not contain a query".to_string());
    }
    let scheme = match base.scheme_str() {
        Some("https" | "wss") => "wss",
        Some("http" | "ws") => {
            if !matches!(authority.host(), "localhost" | "127.0.0.1" | "[::1]") {
                return Err(
                    "refusing to send SPACE_API_KEY in plaintext to a non-loopback host; use https://"
                        .to_string(),
                );
            }
            "ws"
        }
        _ => {
            return Err(
                "api_url must use https:// or wss:// (or http:// / ws:// on loopback)".to_string(),
            );
        }
    };
    let prefix = base.path().trim_end_matches('/');
    Uri::builder()
        .scheme(scheme)
        .authority(authority.clone())
        .path_and_query(format!("{prefix}/v1/sandboxes/{sandbox_id}/ssh/relay"))
        .build()
        .map_err(|error| format!("invalid relay URL: {error}"))
}

/// Whether the API key may be sent to `api_url`.
pub fn check_api_url(api_url: &str) -> Result<(), String> {
    build_relay_ws_uri(api_url, "sbx").map(drop)
}

/// The API says in the body why it refused, for example a suspended sandbox.
fn relay_refusal(error: &tungstenite::Error) -> String {
    #[derive(serde::Deserialize)]
    struct Refusal {
        message: String,
    }
    if let tungstenite::Error::Http(response) = error
        && let Some(body) = response.body()
        && let Ok(refusal) = serde_json::from_slice::<Refusal>(body)
    {
        // It can quote the guest, so escape it for the terminal.
        return format!("the API refused: {:?}", refusal.message);
    }
    format!("failed to connect SSH relay WebSocket: {error}")
}

/// How often the proxy checks that the `ssh` it serves still runs.
const SSH_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// Whether `ssh` closed its end of `output`. This holds for the process that
/// `ssh -f` or `ControlPersist` leaves behind, which is not this one's parent.
fn reader_is_gone(output: BorrowedFd<'_>) -> bool {
    // macOS reports the hang-up only when asked about writing.
    let mut fds = [PollFd::new(output, PollFlags::POLLOUT)];
    poll(&mut fds, PollTimeout::ZERO).is_ok()
        && fds[0]
            .revents()
            .is_some_and(|seen| seen.intersects(PollFlags::POLLHUP | PollFlags::POLLERR))
}

/// Relay until either side ends. An `ssh` that was killed cannot stop this
/// process, and its closed pipe goes unseen while the API has not answered yet
/// or the sandbox is not taking input, so the pipe is watched separately.
pub async fn run_proxy(api_url: &str, sandbox_id: &str, api_key: &str) -> Result<(), String> {
    let ssh_exited = async {
        while !reader_is_gone(std::io::stdout().as_fd()) {
            tokio::time::sleep(SSH_CHECK_INTERVAL).await;
        }
    };
    tokio::select! {
        result = relay(api_url, sandbox_id, api_key) => result,
        () = ssh_exited => Ok(()),
    }
}

async fn relay(api_url: &str, sandbox_id: &str, api_key: &str) -> Result<(), String> {
    let ws_uri = build_relay_ws_uri(api_url, sandbox_id)?;
    let mut request = ws_uri
        .into_client_request()
        .map_err(|e| format!("invalid relay WebSocket URL: {e}"))?;
    let auth_header = HeaderValue::from_str(&format!("Bearer {}", api_key.trim()))
        .map_err(|_| "the API key has characters a header cannot hold".to_string())?;
    request.headers_mut().insert(AUTHORIZATION, auth_header);

    let (ws_stream, _) = tokio_tungstenite::connect_async(request)
        .await
        .map_err(|e| relay_refusal(&e))?;

    let (mut ws_write, mut ws_read) = ws_stream.split();
    let mut stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();

    let stdin_to_ws = async {
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            match stdin.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let Some(slice) = buf.get(..n) else { break };
                    if ws_write
                        .send(Message::Binary(slice.to_vec().into()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        }
        let _ = ws_write.close().await;
    };

    let ws_to_stdout = async {
        while let Some(msg) = ws_read.next().await {
            match msg {
                Ok(Message::Binary(bytes)) => {
                    if stdout.write_all(&bytes).await.is_err() || stdout.flush().await.is_err() {
                        break;
                    }
                }
                Ok(Message::Close(_)) | Err(_) => break,
                Ok(_) => {}
            }
        }
    };

    tokio::select! {
        () = stdin_to_ws => {}
        () = ws_to_stdout => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests;
