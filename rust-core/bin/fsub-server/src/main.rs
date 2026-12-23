use anyhow::Result;
use dashmap::DashMap;
use fsub_bot::BotManager;
use fsub_config::AppConfig;
use fsub_db::AppDatabase;
use fsub_web::WebState;
use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::EnvFilter;

const LOG_HISTORY_CAPACITY: usize = 500;

#[derive(Clone)]
struct TeeLogMakeWriter {
    tx: broadcast::Sender<String>,
    history: Arc<Mutex<VecDeque<String>>>,
}

struct TeeLogWriter {
    tx: broadcast::Sender<String>,
    history: Arc<Mutex<VecDeque<String>>>,
    buf: Vec<u8>,
}

impl<'a> MakeWriter<'a> for TeeLogMakeWriter {
    type Writer = TeeLogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        TeeLogWriter {
            tx: self.tx.clone(),
            history: Arc::clone(&self.history),
            buf: Vec::with_capacity(256),
        }
    }
}

impl Write for TeeLogWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let _ = io::stdout().write_all(data);
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        io::stdout().flush()
    }
}

impl Drop for TeeLogWriter {
    fn drop(&mut self) {
        if self.buf.is_empty() {
            return;
        }
        let text = String::from_utf8_lossy(&self.buf);
        for raw_line in text.lines() {
            let line = raw_line.trim_end();
            if line.is_empty() {
                continue;
            }
            let owned = line.to_string();
            if let Ok(mut guard) = self.history.lock() {
                if guard.len() >= LOG_HISTORY_CAPACITY {
                    guard.pop_front();
                }
                guard.push_back(owned.clone());
            }
            let _ = self.tx.send(owned);
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let (log_tx, _) = broadcast::channel::<String>(512);
    let log_history: Arc<Mutex<VecDeque<String>>> =
        Arc::new(Mutex::new(VecDeque::with_capacity(LOG_HISTORY_CAPACITY)));

    let tee_writer = TeeLogMakeWriter {
        tx: log_tx.clone(),
        history: Arc::clone(&log_history),
    };

    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(tee_writer)
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,fsub_server=debug,fsub_bot=info")),
        )
        .init();

    info!("================================================");
    info!("  Fsub v2 — Pure Rust Multi-FileSharing Engine");
    info!("================================================");

    let config = Arc::new(AppConfig::from_env()?);
    let db = AppDatabase::connect(
        &config.mongo_uri,
        &config.mongo_db_name,
        &config.redis_url,
        config.harga_fsub,
        config.harga_fsub_pro,
    )
    .await?;

    let shutdown = CancellationToken::new();
    let bot_manager = BotManager::new(Arc::clone(&config), db.clone(), shutdown.clone()).await?;

    // Start Main Bot + all Child FileSharing Bots + Daily 05:30 WIB Scheduler (non-blocking)
    let boot_mgr = bot_manager.clone();
    tokio::spawn(async move {
        boot_mgr.start_all().await;
    });

    // Start Axum Admin Dashboard + Seller Mini App + Optional Cloudflared Tunnel
    let web_state = WebState {
        config: Arc::clone(&config),
        db,
        bot: bot_manager.clone(),
        log_tx,
        log_history,
        broadcast_jobs: Arc::new(DashMap::new()),
    };
    let web_shutdown = shutdown.clone();
    let web_handle = tokio::spawn(async move {
        if let Err(e) = fsub_web::serve(web_state, web_shutdown).await {
            error!("Web server exited with error: {e}");
        }
    });

    wait_for_shutdown_signal().await;
    warn!("Shutdown signal received — menghentikan semua bot & web server...");
    shutdown.cancel();
    bot_manager.stop_all();
    let _ = web_handle.await;

    info!("Fsub v2 berhenti dengan bersih.");
    Ok(())
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
