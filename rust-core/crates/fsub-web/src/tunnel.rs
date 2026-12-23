use fsub_config::AppConfig;
use fsub_db::AppDatabase;
use regex::Regex;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// Supervised Cloudflare Tunnel runner.
/// - If `CLOUDFLARED_TOKEN` is configured: runs a permanent Named Tunnel.
/// - Otherwise if `AUTO_CLOUDFLARED=true`: starts a quick `trycloudflare.com` tunnel and persists its URL to MongoDB.
pub fn spawn_cloudflared_supervisor(
    config: Arc<AppConfig>,
    db: AppDatabase,
    cancel: CancellationToken,
) {
    if !config.auto_cloudflared && config.cloudflared_token.is_none() {
        return;
    }

    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let url_re = Regex::new(r"https://[a-zA-Z0-9-]+\.trycloudflare\.com").unwrap();

        loop {
            if cancel.is_cancelled() {
                break;
            }

            let mut cmd = Command::new("cloudflared");
            if let Some(token) = &config.cloudflared_token {
                info!("Starting Named Cloudflare Tunnel (HTTP/2, stable domain mode)");
                cmd.args([
                    "tunnel",
                    "--no-autoupdate",
                    "--protocol",
                    "http2",
                    "run",
                    "--token",
                    token,
                ]);
            } else {
                info!(port = config.web_port, "Starting Quick Cloudflare Tunnel (HTTP/2)");
                cmd.args([
                    "tunnel",
                    "--no-autoupdate",
                    "--protocol",
                    "http2",
                    "--url",
                    &format!("http://127.0.0.1:{}", config.web_port),
                ]);
            }

            cmd.stdout(Stdio::null()).stderr(Stdio::piped());

            let mut child = match cmd.spawn() {
                Ok(c) => c,
                Err(e) => {
                    warn!("cloudflared not available ({e}); retrying in 30s");
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_secs(30)) => continue,
                    }
                }
            };

            if let Some(stderr) = child.stderr.take() {
                let mut reader = BufReader::new(stderr).lines();
                let db_clone = db.clone();
                let re_clone = url_re.clone();
                tokio::spawn(async move {
                    while let Ok(Some(line)) = reader.next_line().await {
                        if let Some(m) = re_clone.find(&line) {
                            let cf_url = m.as_str().to_string();
                            info!(url = %cf_url, "Cloudflare Tunnel active — saving runtime WEB_APP_URL to MongoDB");
                            let _ = db_clone.set_runtime_webapp_url(&cf_url).await;
                        } else if line.contains("Registered tunnel connection") {
                            info!(detail = %line.trim(), "Cloudflare Tunnel edge connected");
                        } else if line.contains("ERR ") || line.contains("error") {
                            warn!(detail = %line.trim(), "cloudflared stderr");
                        }
                    }
                });
            }

            tokio::select! {
                _ = cancel.cancelled() => {
                    let _ = child.kill().await;
                    break;
                }
                status = child.wait() => {
                    warn!("cloudflared exited ({status:?}); restarting in 5s...");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    });
}
