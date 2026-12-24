pub mod auth;
pub mod bot_settings_api;
pub mod sales_api;
pub mod tunnel;

use crate::auth::{create_admin_jwt, is_admin_request, verify_telegram_webapp_init_data};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Form, Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Asia::Jakarta;
use dashmap::DashMap;
use fsub_bot::{escape_html, markdown_to_telegram_html, BotManager};
use fsub_config::AppConfig;
use fsub_db::{is_pro_plan, normalize_plan, AppDatabase};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

const LOGIN_HTML: &str = include_str!("../../../../templates/login.html");
const DASHBOARD_HTML: &str = include_str!("../../../../templates/dashboard.html");
const WEBAPP_DEPLOY_HTML: &str = include_str!("../../../../templates/webapp_deploy.html");

#[derive(Debug, Clone, Serialize)]
pub struct BroadcastJobStatus {
    pub job_id: String,
    pub target: String,
    pub total: usize,
    pub sent: usize,
    pub success: usize,
    pub failed: usize,
    pub done: bool,
    pub message: String,
}

#[derive(Clone)]
pub struct WebState {
    pub config: Arc<AppConfig>,
    pub db: AppDatabase,
    pub bot: BotManager,
    pub log_tx: broadcast::Sender<String>,
    pub log_history: Arc<Mutex<VecDeque<String>>>,
    pub broadcast_jobs: Arc<DashMap<String, BroadcastJobStatus>>,
}

pub fn build_router(state: WebState) -> Router {
    Router::new()
        // Pages
        .route("/login", get(login_page))
        .route("/", get(dashboard_page))
        .route("/webapp", get(webapp_deploy_page))
        .route("/bot-settings", get(bot_settings_api::bot_settings_page))
        .route("/seller-webapp", get(sales_api::seller_webapp_page))
        // Per-Bot Web Settings Mini App API (HMAC-SHA256 verified via Child Bot or Main Bot token)
        .route(
            "/api/bot-settings/state",
            post(bot_settings_api::api_bot_settings_state),
        )
        .route(
            "/api/bot-settings/update",
            post(bot_settings_api::api_bot_settings_update),
        )
        .route(
            "/api/bot-settings/broadcast",
            post(bot_settings_api::api_bot_settings_broadcast),
        )
        .route(
            "/api/bot-settings/broadcast/status",
            post(bot_settings_api::api_bot_settings_broadcast_status),
        )
        .route(
            "/api/bot-settings/stats",
            post(bot_settings_api::api_bot_settings_stats),
        )
        // Buyer Deploy & Manage Bot Mini App API (HMAC-SHA256 verified)
        .route("/api/webapp/status", post(api_webapp_status))
        .route("/api/webapp/check_token", post(api_webapp_check_token))
        .route("/api/webapp/deploy", post(api_webapp_deploy))
        .route("/api/webapp/replace", post(api_webapp_replace))
        .route("/api/webapp/restart", post(api_webapp_restart))
        // Seller Mini App API (HMAC-SHA256 verified)
        .route("/api/seller-webapp/me", post(sales_api::api_seller_webapp_me))
        .route(
            "/api/seller-webapp/settle",
            post(sales_api::api_seller_webapp_settle),
        )
        // Admin Auth
        .route("/api/auth/login", post(api_login))
        .route("/api/auth/logout", post(api_logout))
        // Admin Seller & Sales Tracking API (JWT protected)
        .route("/api/sales/overview", get(sales_api::api_sales_overview))
        .route("/api/sales/sellers", get(sales_api::api_sales_sellers))
        .route(
            "/api/sales/sellers/{seller_id}",
            get(sales_api::api_sales_seller_detail),
        )
        .route(
            "/api/sales/sellers/status",
            post(sales_api::api_sales_seller_status),
        )
        .route(
            "/api/sales/sellers/pay",
            post(sales_api::api_sales_seller_pay),
        )
        .route(
            "/api/sales/settlements",
            get(sales_api::api_sales_settlements),
        )
        .route(
            "/api/sales/settlements/action",
            post(sales_api::api_sales_settlement_action),
        )
        .route(
            "/api/sales/activities",
            get(sales_api::api_sales_activities),
        )
        .route(
            "/api/sales/transactions",
            get(sales_api::api_sales_transactions),
        )
        .route(
            "/api/sales/transactions/status",
            post(sales_api::api_sales_transaction_status),
        )
        .route(
            "/api/sales/transactions/edit_months",
            post(sales_api::api_sales_transaction_edit_months),
        )
        .route(
            "/api/sales/adjustments",
            get(sales_api::api_sales_adjustments),
        )
        .route(
            "/api/sales/adjustments/action",
            post(sales_api::api_sales_adjustment_action),
        )
        .route("/api/sales/monthly", get(sales_api::api_sales_monthly))
        .route(
            "/api/sales/prices",
            get(sales_api::api_sales_get_prices).post(sales_api::api_sales_set_prices),
        )
        .route("/api/sales/export", get(sales_api::api_sales_export))
        .route("/api/sales/reset_all", post(sales_api::api_sales_reset_all))
        // System & Child Bot Management
        .route("/api/system/stats", get(api_system_stats))
        .route("/api/system/logs", get(api_system_logs))
        .route("/api/bots", get(api_get_bots))
        .route("/api/bots/action", post(api_bot_action))
        .route("/api/bots/expiry", post(api_bot_expiry))
        .route("/api/bots/plan", post(api_bot_plan))
        .route("/api/bots/add", post(api_bot_add))
        .route("/api/bots/fake", post(api_bot_fake))
        .route("/api/bots/send_dm", post(api_bot_send_dm))
        .route("/api/bots/bulk_restart", post(api_bots_bulk_restart))
        .route("/api/bots/run_expiry_check", post(api_run_expiry_check))
        // Akses (Pending Deploy)
        .route("/api/akses", get(api_get_akses))
        .route("/api/akses/remove", post(api_remove_akses))
        .route("/api/akses/cleanup_stale", post(api_cleanup_stale_akses))
        // Broadcast with live progress
        .route("/api/broadcast", post(api_broadcast))
        .route("/api/broadcast/status/{job_id}", get(api_broadcast_status))
        // Authenticated Live Logs WebSocket
        .route("/ws/logs", get(ws_logs))
        .with_state(state)
}

pub async fn serve(state: WebState, cancel: CancellationToken) -> anyhow::Result<()> {
    tunnel::spawn_cloudflared_supervisor(
        Arc::clone(&state.config),
        state.db.clone(),
        cancel.clone(),
    );

    let addr = format!("{}:{}", state.config.web_host, state.config.web_port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    info!(%addr, "Fsub v2 Axum Web Dashboard & Seller Mini App listening");

    let app = build_router(state);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            cancel.cancelled().await;
        })
        .await?;
    Ok(())
}

// ==================== PAGES ====================

async fn login_page(State(st): State<WebState>, headers: HeaderMap) -> Response {
    if is_admin_request(&headers, &st.config.web_username, &st.config.jwt_secret_key) {
        return Redirect::to("/").into_response();
    }
    Html(LOGIN_HTML).into_response()
}

async fn dashboard_page(State(st): State<WebState>, headers: HeaderMap) -> Response {
    if !is_admin_request(&headers, &st.config.web_username, &st.config.jwt_secret_key) {
        return Redirect::to("/login").into_response();
    }
    Html(DASHBOARD_HTML).into_response()
}

async fn webapp_deploy_page() -> Html<&'static str> {
    Html(WEBAPP_DEPLOY_HTML)
}

// ==================== ADMIN AUTH ====================

#[derive(Deserialize)]
struct LoginForm {
    username: String,
    password: String,
}

async fn api_login(State(st): State<WebState>, Form(form): Form<LoginForm>) -> Response {
    if form.username != st.config.web_username || form.password != st.config.web_password {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "success": false, "message": "Username atau password salah." })),
        )
            .into_response();
    }

    let Ok(token) = create_admin_jwt(&st.config.web_username, &st.config.jwt_secret_key) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "success": false, "message": "Gagal membuat JWT token." })),
        )
            .into_response();
    };

    let secure_attr = if st.config.cookie_secure {
        "; Secure"
    } else {
        ""
    };
    let cookie =
        format!("access_token={token}; HttpOnly; SameSite=Lax; Path=/; Max-Age=86400{secure_attr}");

    let mut resp = Json(json!({ "success": true })).into_response();
    if let Ok(val) = HeaderValue::from_str(&cookie) {
        resp.headers_mut().insert(header::SET_COOKIE, val);
    }
    resp
}

async fn api_logout() -> Response {
    let mut resp = Redirect::to("/login").into_response();
    resp.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_static("access_token=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0"),
    );
    resp
}

fn require_admin(st: &WebState, headers: &HeaderMap) -> Result<(), (StatusCode, Json<Value>)> {
    if is_admin_request(headers, &st.config.web_username, &st.config.jwt_secret_key) {
        Ok(())
    } else {
        Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "success": false, "message": "Unauthorized" })),
        ))
    }
}

// ==================== HOST METRICS & SYSTEM STATS ====================

#[derive(Default)]
struct HostMetrics {
    cpu_pct: f64,
    cpu_cores: usize,
    load_avg: String,
    ram_pct: f64,
    ram_total_gb: f64,
    ram_free_gb: f64,
    proc_rss_mb: f64,
    disk_pct: f64,
    disk_total_gb: f64,
    disk_used_gb: f64,
    disk_avail_gb: f64,
    host_uptime_secs: u64,
    os_name: String,
}

fn parse_proc_meminfo(contents: &str) -> (f64, f64, f64) {
    let mut total_kb: f64 = 0.0;
    let mut avail_kb: f64 = 0.0;
    for line in contents.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            total_kb = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<f64>().ok())
                .unwrap_or(0.0);
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            avail_kb = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<f64>().ok())
                .unwrap_or(0.0);
        }
    }
    let total_gb = total_kb / (1024.0 * 1024.0);
    let free_gb = avail_kb / (1024.0 * 1024.0);
    let ram_pct = if total_gb > 0.0 {
        ((total_gb - free_gb) / total_gb) * 100.0
    } else {
        0.0
    };
    (ram_pct, total_gb, free_gb)
}

fn collect_host_metrics() -> HostMetrics {
    let cpu_cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let mut m = HostMetrics {
        os_name: format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
        cpu_cores,
        load_avg: "-".to_string(),
        ..Default::default()
    };

    if let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo") {
        let (ram_pct, total_gb, free_gb) = parse_proc_meminfo(&meminfo);
        m.ram_pct = ram_pct;
        m.ram_total_gb = total_gb;
        m.ram_free_gb = free_gb;
    }

    if let Ok(loadavg) = std::fs::read_to_string("/proc/loadavg") {
        let cols: Vec<&str> = loadavg.split_whitespace().collect();
        if cols.len() >= 3 {
            m.load_avg = format!("{} / {} / {}", cols[0], cols[1], cols[2]);
            let load1 = cols[0].parse::<f64>().unwrap_or(0.0);
            m.cpu_pct = ((load1 / (cpu_cores as f64).max(1.0)) * 100.0).clamp(0.0, 100.0);
        }
    }

    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                if let Some(kb) = rest
                    .split_whitespace()
                    .next()
                    .and_then(|v| v.parse::<f64>().ok())
                {
                    m.proc_rss_mb = kb / 1024.0;
                }
                break;
            }
        }
    }

    if let Ok(up) = std::fs::read_to_string("/proc/uptime") {
        if let Some(secs) = up
            .split_whitespace()
            .next()
            .and_then(|v| v.parse::<f64>().ok())
        {
            m.host_uptime_secs = secs.max(0.0) as u64;
        }
    }

    if let Ok(os_rel) = std::fs::read_to_string("/etc/os-release") {
        for line in os_rel.lines() {
            if let Some(pretty) = line.strip_prefix("PRETTY_NAME=") {
                m.os_name = pretty.trim_matches('"').to_string();
                break;
            }
        }
    }

    #[cfg(target_os = "linux")]
    if let Ok(out) = std::process::Command::new("df").args(["-k", "/"]).output() {
        if out.status.success() {
            let stdout = String::from_utf8_lossy(&out.stdout);
            if let Some(line) = stdout.lines().nth(1) {
                let cols: Vec<&str> = line.split_whitespace().collect();
                if cols.len() >= 5 {
                    let tot_kb = cols[1].parse::<f64>().unwrap_or(0.0);
                    let used_kb = cols[2].parse::<f64>().unwrap_or(0.0);
                    let avail_kb = cols[3].parse::<f64>().unwrap_or(0.0);
                    let pct = cols[4].trim_end_matches('%').parse::<f64>().unwrap_or(0.0);
                    m.disk_total_gb = tot_kb / (1024.0 * 1024.0);
                    m.disk_used_gb = used_kb / (1024.0 * 1024.0);
                    m.disk_avail_gb = avail_kb / (1024.0 * 1024.0);
                    m.disk_pct = pct;
                }
            }
        }
    }

    m
}

async fn api_system_stats(
    State(st): State<WebState>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;

    let host = collect_host_metrics();
    let mongo_ok = st.db.ping_mongo().await;
    let redis_ok = st.db.ping_redis().await;

    let bots = st.db.get_bots().await.unwrap_or_default();
    let total_bots = bots.len();
    let online_bots = st.bot.active_child_count();
    let offline_bots = total_bots.saturating_sub(online_bots);

    let (total_end_users, _) = st.db.count_all_bot_users().await.unwrap_or_default();
    let main_users = st
        .db
        .get_users(st.config.bot_id)
        .await
        .map(|v| v.len())
        .unwrap_or(0);
    let akses_count = st.db.get_akses().await.map(|v| v.len()).unwrap_or(0);

    let now = Utc::now();
    let mut plan_fsub = 0usize;
    let mut plan_pro = 0usize;
    let mut exp_expired = 0usize;
    let mut exp_soon_3d = 0usize;
    let mut exp_active = 0usize;

    for b in &bots {
        let plan = st
            .db
            .get_plan(b.bot_id)
            .await
            .unwrap_or_else(|_| "fsub".to_string());
        if is_pro_plan(&plan) {
            plan_pro += 1;
        } else {
            plan_fsub += 1;
        }
        if let Ok(Some(exp)) = st.db.get_expired(b.bot_id).await {
            let secs = (exp - now).num_seconds();
            if secs <= 0 {
                exp_expired += 1;
            } else if secs <= 3 * 86_400 {
                exp_soon_3d += 1;
            } else {
                exp_active += 1;
            }
        } else {
            exp_active += 1;
        }
    }

    let main_me = st.bot.main_me().await;
    let webapp_url = st.bot.effective_webapp_url().await;

    Ok(Json(json!({
        "success": true,
        "brand": st.config.brand_name,
        "main_bot": {
            "id": main_me.id,
            "username": main_me.username,
            "first_name": main_me.first_name
        },
        "webapp_url": webapp_url,
        "uptime_secs": st.bot.uptime_secs(),
        "host": {
            "cpu_pct": (host.cpu_pct * 10.0).round() / 10.0,
            "cpu_cores": host.cpu_cores,
            "load_avg": host.load_avg,
            "ram_pct": (host.ram_pct * 10.0).round() / 10.0,
            "ram_total_gb": (host.ram_total_gb * 100.0).round() / 100.0,
            "ram_free_gb": (host.ram_free_gb * 100.0).round() / 100.0,
            "proc_rss_mb": (host.proc_rss_mb * 10.0).round() / 10.0,
            "disk_pct": (host.disk_pct * 10.0).round() / 10.0,
            "disk_total_gb": (host.disk_total_gb * 100.0).round() / 100.0,
            "disk_used_gb": (host.disk_used_gb * 100.0).round() / 100.0,
            "disk_avail_gb": (host.disk_avail_gb * 100.0).round() / 100.0,
            "host_uptime_secs": host.host_uptime_secs,
            "os_name": host.os_name,
        },
        "services": {
            "mongo": mongo_ok,
            "redis": redis_ok
        },
        "bots": {
            "total": total_bots,
            "online": online_bots,
            "offline": offline_bots,
            "plan_fsub": plan_fsub,
            "plan_fsubpro": plan_pro,
            "exp_active": exp_active,
            "exp_soon_3d": exp_soon_3d,
            "exp_expired": exp_expired
        },
        "users": {
            "main_users": main_users,
            "total_end_users": total_end_users,
            "pending_akses": akses_count
        }
    })))
}

async fn api_system_logs(
    State(st): State<WebState>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    let lines: Vec<String> = st
        .log_history
        .lock()
        .map(|g| g.iter().cloned().collect())
        .unwrap_or_default();
    Ok(Json(json!({ "success": true, "logs": lines })))
}

// ==================== CHILD BOTS MANAGEMENT ====================

async fn api_get_bots(
    State(st): State<WebState>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    let bots = st.db.get_bots().await.unwrap_or_default();
    let (_, user_counts) = st.db.count_all_bot_users().await.unwrap_or_default();
    let now = Utc::now();

    let mut rows = Vec::with_capacity(bots.len());
    for b in bots {
        let online = st.bot.is_child_online(b.bot_id);
        let username = st
            .bot
            .get_bot_username(b.bot_id)
            .or(b.username.clone())
            .or(st.db.get_username_by_bot_id(b.bot_id).await)
            .unwrap_or_default();
        let owner_id = st.db.get_owner(b.bot_id).await.ok().flatten().unwrap_or(0);
        let plan = st
            .db
            .get_plan(b.bot_id)
            .await
            .unwrap_or_else(|_| "fsub".to_string());
        let exp_dt = st.db.get_expired(b.bot_id).await.ok().flatten();
        let (exp_str, days_left) = match exp_dt {
            Some(dt) => {
                let wib = dt.with_timezone(&Jakarta);
                let days = ((dt - now).num_seconds() as f64 / 86_400.0).ceil() as i64;
                (wib.format("%Y-%m-%d %H:%M WIB").to_string(), Some(days))
            }
            None => ("-".to_string(), None),
        };
        let chdb = st.db.get_chdb(b.bot_id).await.ok().flatten();
        let fsub_count = st
            .db
            .get_chfsub(b.bot_id)
            .await
            .map(|v| v.len())
            .unwrap_or(0);
        let admins_count = st
            .db
            .get_admins(b.bot_id)
            .await
            .map(|v| v.len())
            .unwrap_or(0);
        let users_count = user_counts.get(&b.bot_id).copied().unwrap_or(0);
        let protect = st.db.get_protect(b.bot_id).await.unwrap_or(false);
        let listmode = st.db.get_listmode(b.bot_id).await.unwrap_or(false);
        let vvip = st.db.is_vvip_enabled(b.bot_id).await.unwrap_or(false);
        let fake_link = st.db.get_fake_button(b.bot_id).await.ok().flatten();

        rows.push(json!({
            "bot_id": b.bot_id,
            "username": username,
            "online": online,
            "owner_id": owner_id,
            "plan": plan,
            "is_pro": is_pro_plan(&plan),
            "expired_at": exp_str,
            "days_left": days_left,
            "chdb": chdb,
            "fsub_count": fsub_count,
            "admins_count": admins_count,
            "users_count": users_count,
            "protect": protect,
            "listmode": listmode,
            "vvip": vvip,
            "fake_link": fake_link,
        }));
    }

    rows.sort_by(|a, b| {
        let on_a = a["online"].as_bool().unwrap_or(false);
        let on_b = b["online"].as_bool().unwrap_or(false);
        on_b.cmp(&on_a)
            .then_with(|| b["users_count"].as_u64().cmp(&a["users_count"].as_u64()))
    });

    Ok(Json(json!({ "success": true, "bots": rows })))
}

#[derive(Deserialize)]
struct BotActionForm {
    bot_id: i64,
    action: String, // "start" | "restart" | "stop" | "delete"
}

async fn api_bot_action(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<BotActionForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    match form.action.to_ascii_lowercase().as_str() {
        "start" | "restart" => match st.bot.restart_child_bot(form.bot_id).await {
            Ok(me) => Ok(Json(json!({
                "success": true,
                "message": format!("Bot @{} ({}) berhasil dijalankan.", me.username, me.id)
            }))),
            Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
        },
        "stop" => {
            st.bot.stop_child_bot(form.bot_id);
            Ok(Json(json!({
                "success": true,
                "message": format!("Bot {} dihentikan.", form.bot_id)
            })))
        }
        "delete" => {
            st.bot.stop_child_bot(form.bot_id);
            let _ = st.db.remove_bot(form.bot_id).await;
            let _ = st.db.remove_expired(form.bot_id).await;
            Ok(Json(json!({
                "success": true,
                "message": format!("Bot {} dihentikan dan dihapus dari database.", form.bot_id)
            })))
        }
        other => Ok(Json(json!({
            "success": false,
            "message": format!("Aksi tidak dikenal: {other}")
        }))),
    }
}

#[derive(Deserialize)]
struct BotExpiryForm {
    bot_id: i64,
    date_str: Option<String>,
    add_days: Option<i64>,
}

fn parse_expiry_input(s: &str) -> Option<DateTime<Utc>> {
    let trimmed = s.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.with_timezone(&Utc));
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S")
        .or_else(|_| NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M"))
        .or_else(|_| NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%dT%H:%M"))
    {
        return Jakarta
            .from_local_datetime(&ndt)
            .single()
            .map(|dt| dt.with_timezone(&Utc));
    }
    if let Ok(nd) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        let ndt = nd.and_hms_opt(23, 59, 59)?;
        return Jakarta
            .from_local_datetime(&ndt)
            .single()
            .map(|dt| dt.with_timezone(&Utc));
    }
    None
}

async fn api_bot_expiry(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<BotExpiryForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    let target_dt = if let Some(days) = form.add_days.filter(|&d| d != 0) {
        let base = st
            .db
            .get_expired(form.bot_id)
            .await
            .ok()
            .flatten()
            .filter(|d| *d > Utc::now())
            .unwrap_or_else(Utc::now);
        base + chrono::Duration::days(days)
    } else if let Some(s) = form.date_str.as_deref().filter(|s| !s.trim().is_empty()) {
        match parse_expiry_input(s) {
            Some(dt) => dt,
            None => {
                return Ok(Json(json!({
                    "success": false,
                    "message": "Format tanggal tidak valid. Gunakan YYYY-MM-DD atau YYYY-MM-DD HH:MM."
                })))
            }
        }
    } else {
        return Ok(Json(json!({
            "success": false,
            "message": "Isi tanggal expired atau jumlah hari."
        })));
    };

    match st.db.add_expired(form.bot_id, target_dt).await {
        Ok(_) => {
            if target_dt > Utc::now() {
                let _ = st.bot.ensure_child_running(form.bot_id).await;
            }
            let wib = target_dt.with_timezone(&Jakarta);
            Ok(Json(json!({
                "success": true,
                "message": format!("Expired bot {} diatur ke {} WIB (auto aktif jika sebelumnya expired).", form.bot_id, wib.format("%Y-%m-%d %H:%M"))
            })))
        }
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

#[derive(Deserialize)]
struct BotPlanForm {
    bot_id: i64,
    plan: String,
}

async fn api_bot_plan(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<BotPlanForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    let prev_plan = st
        .db
        .get_plan(form.bot_id)
        .await
        .unwrap_or_else(|_| "fsub".to_string());
    let norm = normalize_plan(&form.plan);
    match st.db.add_plan(form.bot_id, &norm).await {
        Ok(_) => {
            let mut detail = String::new();
            if is_pro_plan(&prev_plan) && !is_pro_plan(&norm) {
                let (kept, trimmed) = st
                    .db
                    .enforce_basic_plan_downgrade(form.bot_id)
                    .await
                    .unwrap_or((0, 0));
                if let Some(api) = st.bot.get_child_api(form.bot_id) {
                    let _ = st.bot.reback_fsub(&api, form.bot_id).await;
                }
                if trimmed > 0 {
                    detail = format!(
                        " Channel Fsub dipangkas menjadi {kept} channel pertama ({trimmed} dihapus), Start Text & Button Text direset ke default, Mode VVIP & List Mode dimatikan."
                    );
                } else {
                    detail = " Start Text & Button Text direset ke default, Mode VVIP & List Mode dimatikan.".to_string();
                }
            }
            Ok(Json(json!({
                "success": true,
                "message": format!("Plan bot {} diubah menjadi {}.{}", form.bot_id, norm, detail)
            })))
        }
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

#[derive(Deserialize)]
struct BotAddForm {
    bot_token: String,
    owner_id: i64,
    plan: Option<String>,
    days: Option<i64>,
}

async fn api_bot_add(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<BotAddForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    let token = form.bot_token.trim();
    if !token.contains(':') {
        return Ok(Json(json!({ "success": false, "message": "Format BOT_TOKEN tidak valid." })));
    }
    let test_api = fsub_bot::TgBotApi::new(st.bot.http().clone(), token.to_string());
    let me = match test_api.get_me().await {
        Ok(m) => m,
        Err(e) => {
            return Ok(Json(json!({
                "success": false,
                "message": format!("Token gagal diverifikasi: {e}")
            })))
        }
    };

    let plan = normalize_plan(form.plan.as_deref().unwrap_or("fsub"));
    let days = form.days.unwrap_or(30).max(1);
    let exp = Utc::now() + chrono::Duration::days(days);

    if let Err(e) = st
        .db
        .add_bot(
            me.id,
            st.config.api_id,
            &st.config.api_hash,
            token,
            Some(&me.username),
        )
        .await
    {
        return Ok(Json(json!({ "success": false, "message": e.to_string() })));
    }
    let _ = st.db.add_backup_bot(&me.username, me.id).await;
    let _ = st.db.set_owner(me.id, form.owner_id).await;
    let _ = st
        .db
        .attach_bot_id_to_latest_grant_tx(form.owner_id, me.id)
        .await;
    let _ = st.db.add_plan(me.id, &plan).await;
    let _ = st.db.add_expired(me.id, exp).await;

    let rec = fsub_db::ChildBotRecord {
        bot_id: me.id,
        api_id: st.config.api_id,
        api_hash: st.config.api_hash.clone(),
        bot_token: token.to_string(),
        username: Some(me.username.clone()),
    };
    match st.bot.start_child_bot(&rec).await {
        Ok(_) => Ok(Json(json!({
            "success": true,
            "message": format!("Bot @{} ({}) berhasil ditambahkan dan langsung aktif ({plan}, {days} hari)!", me.username, me.id)
        }))),
        Err(e) => Ok(Json(json!({
            "success": false,
            "message": format!("Bot disimpan tapi gagal dijalankan: {e}")
        }))),
    }
}

#[derive(Deserialize)]
struct BotFakeForm {
    bot_id: i64,
    link: Option<String>,
}

async fn api_bot_fake(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<BotFakeForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    let link = form.link.as_deref().unwrap_or("").trim();
    if link.is_empty() {
        let _ = st.db.del_fake_button(form.bot_id).await;
        Ok(Json(json!({
            "success": true,
            "message": format!("Fake button bot {} dinonaktifkan.", form.bot_id)
        })))
    } else {
        let _ = st.db.set_fake_button(form.bot_id, link).await;
        Ok(Json(json!({
            "success": true,
            "message": format!("Fake button bot {} diset ke {}.", form.bot_id, link)
        })))
    }
}

#[derive(Deserialize)]
struct BotSendDmForm {
    user_id: i64,
    text: String,
}

async fn api_bot_send_dm(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<BotSendDmForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    if form.text.trim().is_empty() {
        return Ok(Json(json!({ "success": false, "message": "Pesan kosong." })));
    }
    let html = markdown_to_telegram_html(&form.text);
    match st
        .bot
        .main_api()
        .send_html(form.user_id, &html, None, None, true, None)
        .await
    {
        Ok(_) => Ok(Json(json!({
            "success": true,
            "message": format!("DM terkirim ke {}.", form.user_id)
        }))),
        Err(e) => Ok(Json(json!({
            "success": false,
            "message": format!("Gagal kirim DM: {e}")
        }))),
    }
}

async fn api_bots_bulk_restart(
    State(st): State<WebState>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    let (ok, fail) = st.bot.reload_all_child_bots().await;
    Ok(Json(json!({
        "success": true,
        "message": format!("Hot-reload selesai: {ok} bot aktif, {fail} gagal.")
    })))
}

async fn api_run_expiry_check(
    State(st): State<WebState>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    let exp = st.bot.run_expired_check().await;
    let soon = st.bot.run_expiring_soon_check().await;
    Ok(Json(json!({
        "success": true,
        "message": format!("Pengecekan selesai: {exp} bot expired dihapus, {soon} bot mendekati expired dinotifikasi.")
    })))
}

// ==================== AKSES MANAGEMENT ====================

async fn api_get_akses(
    State(st): State<WebState>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    let ids = st.db.get_akses().await.unwrap_or_default();
    let mut rows = Vec::with_capacity(ids.len());
    for uid in ids {
        let plan = st
            .db
            .get_plan(uid)
            .await
            .unwrap_or_else(|_| "fsub".to_string());
        let exp = st
            .db
            .get_expired(uid)
            .await
            .ok()
            .flatten()
            .map(|d| d.with_timezone(&Jakarta).format("%Y-%m-%d %H:%M WIB").to_string())
            .unwrap_or_else(|| "-".to_string());
        rows.push(json!({
            "user_id": uid,
            "plan": plan,
            "expired_at": exp
        }));
    }
    Ok(Json(json!({ "success": true, "akses": rows })))
}

#[derive(Deserialize)]
struct RemoveAksesForm {
    user_id: i64,
}

async fn api_remove_akses(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<RemoveAksesForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    let _ = st.db.remove_akses(form.user_id).await;
    let _ = st.db.remove_expired(form.user_id).await;
    Ok(Json(json!({
        "success": true,
        "message": format!("Akses user {} dihapus.", form.user_id)
    })))
}

async fn api_cleanup_stale_akses(
    State(st): State<WebState>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    match st.db.cleanup_stale_akses().await {
        Ok(removed) => Ok(Json(json!({
            "success": true,
            "removed": removed,
            "message": format!("{removed} akses tanpa/expired telah dibersihkan.")
        }))),
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

// ==================== ASYNC BROADCAST WITH LIVE SPINNER PROGRESS ====================

#[derive(Deserialize)]
struct BroadcastForm {
    target: String, // "main_users" | "bot_owners"
    message: String,
}

async fn api_broadcast(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<BroadcastForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    if form.message.trim().is_empty() {
        return Ok(Json(json!({ "success": false, "message": "Pesan broadcast tidak boleh kosong." })));
    }

    let recipients: Vec<i64> = if form.target == "bot_owners" {
        let bots = st.db.get_bots().await.unwrap_or_default();
        let mut set = std::collections::HashSet::new();
        for b in bots {
            if let Ok(Some(owner_id)) = st.db.get_owner(b.bot_id).await {
                if owner_id > 0 {
                    set.insert(owner_id);
                }
            }
        }
        set.into_iter().collect()
    } else {
        st.db.get_users(st.config.bot_id).await.unwrap_or_default()
    };

    let job_id = uuid::Uuid::new_v4().to_string();
    let total = recipients.len();
    st.broadcast_jobs.insert(
        job_id.clone(),
        BroadcastJobStatus {
            job_id: job_id.clone(),
            target: form.target.clone(),
            total,
            sent: 0,
            success: 0,
            failed: 0,
            done: total == 0,
            message: if total == 0 {
                "Tidak ada penerima.".to_string()
            } else {
                "Mengirim broadcast...".to_string()
            },
        },
    );

    if total > 0 {
        let st_bg = st.clone();
        let job_bg = job_id.clone();
        let html = markdown_to_telegram_html(&form.message);
        tokio::spawn(async move {
            let mut ok = 0usize;
            let mut fail = 0usize;
            for (idx, uid) in recipients.into_iter().enumerate() {
                match st_bg
                    .bot
                    .main_api()
                    .send_html(uid, &html, None, None, true, None)
                    .await
                {
                    Ok(_) => ok += 1,
                    Err(_) => fail += 1,
                }
                if let Some(mut entry) = st_bg.broadcast_jobs.get_mut(&job_bg) {
                    entry.sent = idx + 1;
                    entry.success = ok;
                    entry.failed = fail;
                }
                tokio::time::sleep(std::time::Duration::from_millis(45)).await;
            }
            if let Some(mut entry) = st_bg.broadcast_jobs.get_mut(&job_bg) {
                entry.done = true;
                entry.message = format!("Selesai! Berhasil: {ok}, Gagal: {fail}.");
            }
        });
    }

    Ok(Json(json!({
        "success": true,
        "job_id": job_id,
        "total": total
    })))
}

async fn api_broadcast_status(
    State(st): State<WebState>,
    headers: HeaderMap,
    Path(job_id): Path<String>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin(&st, &headers)?;
    match st.broadcast_jobs.get(&job_id) {
        Some(entry) => Ok(Json(json!({ "success": true, "job": entry.value() }))),
        None => Ok(Json(json!({ "success": false, "message": "Job tidak ditemukan." }))),
    }
}

// ==================== AUTHENTICATED LIVE LOGS WEBSOCKET ====================

async fn ws_logs(
    ws: WebSocketUpgrade,
    State(st): State<WebState>,
    headers: HeaderMap,
) -> Response {
    if !is_admin_request(&headers, &st.config.web_username, &st.config.jwt_secret_key) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    ws.on_upgrade(move |socket| handle_ws_logs(socket, st))
}

async fn handle_ws_logs(mut socket: WebSocket, st: WebState) {
    let history: Vec<String> = st
        .log_history
        .lock()
        .map(|g| g.iter().cloned().collect())
        .unwrap_or_default();
    for line in history {
        if socket.send(Message::Text(line.into())).await.is_err() {
            return;
        }
    }

    let mut rx = st.log_tx.subscribe();
    loop {
        tokio::select! {
            msg = rx.recv() => {
                match msg {
                    Ok(line) => {
                        if socket.send(Message::Text(line.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        let _ = socket.send(Message::Text(format!("[logs] skipped {n} lines").into())).await;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Ping(p))) => {
                        let _ = socket.send(Message::Pong(p)).await;
                    }
                    _ => {}
                }
            }
        }
    }
    warn!("Admin live log WebSocket disconnected");
}

// ==================== BUYER DEPLOY & MANAGE BOT WEBAPP API (HMAC-SHA256) ====================

#[derive(Deserialize)]
struct WebAppAuthOnly {
    init_data: String,
}

#[derive(Deserialize)]
struct WebAppCheckTokenReq {
    init_data: String,
    bot_token: String,
}

#[derive(Deserialize)]
struct WebAppDeployReq {
    init_data: String,
    bot_token: String,
    api_id: Option<i32>,
    api_hash: Option<String>,
}

#[derive(Deserialize)]
struct WebAppReplaceReq {
    init_data: String,
    old_bot_id: i64,
    new_bot_token: String,
}

#[derive(Deserialize)]
struct WebAppRestartReq {
    init_data: String,
    bot_id: i64,
}

async fn api_webapp_status(
    State(st): State<WebState>,
    Json(req): Json<WebAppAuthOnly>,
) -> Response {
    let Ok(tg_user) =
        verify_telegram_webapp_init_data(&req.init_data, &st.config.bot_token, 86400)
    else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "success": false,
                "message": "Sesi Telegram WebApp tidak valid atau kedaluwarsa. Tutup lalu buka ulang Mini App."
            })),
        )
            .into_response();
    };

    let has_akses = st.db.has_akses(tg_user.id).await.unwrap_or(false);
    let akses_plan = if has_akses {
        st.db
            .get_plan(tg_user.id)
            .await
            .unwrap_or_else(|_| "fsub".to_string())
    } else {
        String::new()
    };
    let akses_expired_at = if has_akses {
        st.db
            .get_expired(tg_user.id)
            .await
            .ok()
            .flatten()
            .map(|d| d.with_timezone(&Jakarta).format("%d-%m-%Y").to_string())
            .unwrap_or_else(|| "-".to_string())
    } else {
        String::new()
    };

    let owned_ids = st.db.get_bots_by_owner(tg_user.id).await.unwrap_or_default();
    let (_, user_counts) = st.db.count_all_bot_users().await.unwrap_or_default();
    let mut bots = Vec::new();
    for bid in owned_ids {
        let Some(rec) = st.db.get_bot(bid).await.ok().flatten() else {
            continue;
        };
        let username = st
            .bot
            .get_bot_username(bid)
            .or(rec.username)
            .or(st.db.get_username_by_bot_id(bid).await)
            .unwrap_or_default();
        let plan = st
            .db
            .get_plan(bid)
            .await
            .unwrap_or_else(|_| "fsub".to_string());
        let exp_str = st
            .db
            .get_expired(bid)
            .await
            .ok()
            .flatten()
            .map(|d| d.with_timezone(&Jakarta).format("%d-%m-%Y").to_string())
            .unwrap_or_else(|| "-".to_string());
        let fsub_count = st.db.get_chfsub(bid).await.map(|v| v.len()).unwrap_or(0);
        let users_count = user_counts.get(&bid).copied().unwrap_or(0);

        bots.push(json!({
            "bot_id": bid,
            "username": username,
            "online": st.bot.is_child_online(bid),
            "plan": plan,
            "is_pro": is_pro_plan(&plan),
            "expired_at": exp_str,
            "users_count": users_count,
            "fsub_count": fsub_count
        }));
    }

    let uname_str = tg_user.username.clone().unwrap_or_default();
    st.db
        .record_tg_user_cached(tg_user.id, &uname_str, &tg_user.full_name());

    Json(json!({
        "success": true,
        "brand": st.config.brand_name,
        "support_username": st.config.support_username,
        "tutorial_url": st.config.tutorial_url,
        "user": {
            "id": tg_user.id,
            "full_name": tg_user.full_name(),
            "username": uname_str
        },
        "has_akses": has_akses,
        "akses_plan": akses_plan,
        "akses_expired_at": akses_expired_at,
        "bots": bots
    }))
    .into_response()
}

async fn api_webapp_check_token(
    State(st): State<WebState>,
    Json(req): Json<WebAppCheckTokenReq>,
) -> Response {
    if verify_telegram_webapp_init_data(&req.init_data, &st.config.bot_token, 86400).is_err() {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "success": false, "message": "Sesi Telegram WebApp tidak valid." })),
        )
            .into_response();
    }
    let token = req.bot_token.trim();
    if !token.contains(':') {
        return Json(json!({
            "success": false,
            "message": "Format Bot Token tidak valid (harus seperti 123456:ABC...)."
        }))
        .into_response();
    }
    let test_api = fsub_bot::TgBotApi::new(st.bot.http().clone(), token.to_string());
    match test_api.get_me().await {
        Ok(me) => Json(json!({
            "success": true,
            "bot": {
                "id": me.id,
                "username": me.username,
                "first_name": me.first_name
            }
        }))
        .into_response(),
        Err(e) => Json(json!({
            "success": false,
            "message": format!("Token gagal diverifikasi oleh Telegram: {e}")
        }))
        .into_response(),
    }
}

async fn api_webapp_deploy(
    State(st): State<WebState>,
    Json(req): Json<WebAppDeployReq>,
) -> Response {
    let Ok(tg_user) =
        verify_telegram_webapp_init_data(&req.init_data, &st.config.bot_token, 86400)
    else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "success": false, "message": "Sesi Telegram WebApp tidak valid." })),
        )
            .into_response();
    };

    let has_akses = st.db.has_akses(tg_user.id).await.unwrap_or(false);
    if !has_akses {
        return Json(json!({
            "success": false,
            "message": "Anda belum memiliki akses deploy. Silakan order paket Fsub terlebih dahulu."
        }))
        .into_response();
    }

    let token = req.bot_token.trim();
    if !token.contains(':') {
        return Json(json!({
            "success": false,
            "message": "Format Bot Token tidak valid."
        }))
        .into_response();
    }

    let test_api = fsub_bot::TgBotApi::new(st.bot.http().clone(), token.to_string());
    let bot_me = match test_api.get_me().await {
        Ok(m) => m,
        Err(e) => {
            return Json(json!({
                "success": false,
                "message": format!("Bot Token tidak valid / ditolak Telegram: {e}")
            }))
            .into_response();
        }
    };

    if bot_me.id == st.config.bot_id {
        return Json(json!({
            "success": false,
            "message": "Tidak dapat menggunakan token Main Bot."
        }))
        .into_response();
    }

    // Prevent hijacking another user's existing bot
    if let Ok(Some(existing_owner)) = st.db.get_owner(bot_me.id).await {
        if existing_owner != 0 && existing_owner != tg_user.id && !st.config.is_owner(tg_user.id) {
            return Json(json!({
                "success": false,
                "message": "Bot ini sudah terdaftar atas nama owner lain."
            }))
            .into_response();
        }
    }

    let api_id = req.api_id.filter(|&v| v > 0).unwrap_or(st.config.api_id);
    let api_hash = req
        .api_hash
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&st.config.api_hash)
        .to_string();

    let plan = st
        .db
        .get_plan(tg_user.id)
        .await
        .unwrap_or_else(|_| "fsub".to_string());
    let exp = st
        .db
        .get_expired(tg_user.id)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| Utc::now() + chrono::Duration::days(30));

    if let Err(e) = st
        .db
        .add_bot(bot_me.id, api_id, &api_hash, token, Some(&bot_me.username))
        .await
    {
        return Json(json!({ "success": false, "message": format!("Gagal menyimpan bot: {e}") }))
            .into_response();
    }
    let _ = st.db.add_plan(bot_me.id, &plan).await;
    let _ = st.db.add_expired(bot_me.id, exp).await;
    let _ = st.db.add_backup_bot(&bot_me.username, bot_me.id).await;
    let _ = st.db.set_owner(bot_me.id, tg_user.id).await;
    let _ = st
        .db
        .attach_bot_id_to_latest_grant_tx(tg_user.id, bot_me.id)
        .await;
    let _ = st.db.remove_akses(tg_user.id).await;
    let _ = st.db.remove_expired(tg_user.id).await;
    let _ = st.db.remove_plan(tg_user.id).await;

    let rec = fsub_db::ChildBotRecord {
        bot_id: bot_me.id,
        api_id,
        api_hash,
        bot_token: token.to_string(),
        username: Some(bot_me.username.clone()),
    };
    if let Err(e) = st.bot.start_child_bot(&rec).await {
        warn!(bot_id = bot_me.id, error = %e, "WebApp deploy hot-start gagal");
    }

    let exp_str = exp.with_timezone(&Jakarta).format("%d-%B-%Y").to_string();
    let safe_uname = escape_html(&bot_me.username);
    let safe_fname = escape_html(&bot_me.first_name);
    let mention = format!(
        "<a href=\"tg://user?id={}\">{}</a>",
        tg_user.id,
        escape_html(&tg_user.full_name())
    );

    if st.config.log_grp != 0 {
        let log_msg = format!(
            "<b>🚀 Bot sudah Aktif (via WebApp)</b>\n\n\
             <blockquote><b>🤖 Bot:</b>\n\
             Nama Bot: <a href=\"https://t.me/{safe_uname}\">{safe_fname}</a>\n\
             Username: @{safe_uname}\n\
             Id Bot: <code>{}</code>\n\
             Plan: <b>{}</b>\n\
             Expired: <code>{exp_str}</code></blockquote>\n\n\
             <blockquote><b>👤 User:</b>\n\
             Nama User: {mention}\n\
             Id User: <code>{}</code></blockquote>",
            bot_me.id,
            escape_html(&plan),
            tg_user.id
        );
        if let Ok(sent) = st
            .bot
            .main_api()
            .send_html(st.config.log_grp, &log_msg, None, None, true, None)
            .await
        {
            if let Some(mid) = sent.get("message_id").and_then(|v| v.as_i64()) {
                let _ = st.bot.main_api().pin_message(st.config.log_grp, mid).await;
            }
        }
    }

    let _ = st
        .bot
        .main_api()
        .send_html(
            tg_user.id,
            &format!(
                "<b>✨ Bot Filesharing kamu sudah aktif (via WebApp)!</b>\n\n\
                 <blockquote>🤖 Bot: @{safe_uname}\n\
                 📦 Plan: <b>{}</b>\n\
                 📅 Expired: <code>{exp_str}</code></blockquote>\n\n\
                 <i>Silahkan ketik</i> /start <i>pada bot anda</i> @{safe_uname}",
                escape_html(&plan)
            ),
            None,
            None,
            true,
            None,
        )
        .await;

    Json(json!({
        "success": true,
        "message": format!("Bot @{} berhasil dideploy & langsung aktif ({plan}, expired {exp_str})!", bot_me.username)
    }))
    .into_response()
}

async fn api_webapp_replace(
    State(st): State<WebState>,
    Json(req): Json<WebAppReplaceReq>,
) -> Response {
    let Ok(tg_user) =
        verify_telegram_webapp_init_data(&req.init_data, &st.config.bot_token, 86400)
    else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "success": false, "message": "Sesi Telegram WebApp tidak valid." })),
        )
            .into_response();
    };

    let owner = st
        .db
        .get_owner(req.old_bot_id)
        .await
        .ok()
        .flatten()
        .unwrap_or(0);
    if owner != tg_user.id && !st.config.is_owner(tg_user.id) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "success": false, "message": "Anda bukan pemilik bot ini." })),
        )
            .into_response();
    }

    let token = req.new_bot_token.trim();
    if !token.contains(':') {
        return Json(json!({ "success": false, "message": "Format Bot Token baru tidak valid." }))
            .into_response();
    }
    let test_api = fsub_bot::TgBotApi::new(st.bot.http().clone(), token.to_string());
    let new_me = match test_api.get_me().await {
        Ok(m) => m,
        Err(e) => {
            return Json(json!({
                "success": false,
                "message": format!("Token bot baru gagal diverifikasi: {e}")
            }))
            .into_response();
        }
    };

    let plan = st
        .db
        .get_plan(req.old_bot_id)
        .await
        .unwrap_or_else(|_| "fsub".to_string());
    let exp = st
        .db
        .get_expired(req.old_bot_id)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| Utc::now() + chrono::Duration::days(30));

    let _ = st
        .db
        .add_bot(
            new_me.id,
            st.config.api_id,
            &st.config.api_hash,
            token,
            Some(&new_me.username),
        )
        .await;
    let _ = st.db.add_plan(new_me.id, &plan).await;
    let _ = st.db.add_expired(new_me.id, exp).await;
    let _ = st.db.set_owner(new_me.id, owner).await;
    let _ = st.db.add_backup_bot(&new_me.username, new_me.id).await;
    let _ = st.db.migrate_bot_settings(req.old_bot_id, new_me.id).await;

    st.bot.stop_child_bot(req.old_bot_id);
    if req.old_bot_id != new_me.id {
        let _ = st.db.remove_bot(req.old_bot_id).await;
    }

    let rec = fsub_db::ChildBotRecord {
        bot_id: new_me.id,
        api_id: st.config.api_id,
        api_hash: st.config.api_hash.clone(),
        bot_token: token.to_string(),
        username: Some(new_me.username.clone()),
    };
    let _ = st.bot.start_child_bot(&rec).await;

    let exp_str = exp.with_timezone(&Jakarta).format("%d-%B-%Y").to_string();
    let safe_uname = escape_html(&new_me.username);
    if st.config.log_grp != 0 {
        let log_msg = format!(
            "<b>🚀 Ganti Bot (via WebApp)</b>\n\n\
             <blockquote>🤖 Bot Baru: @{safe_uname} (<code>{}</code>)\n\
             📦 Plan: <b>{}</b> · Expired: <code>{exp_str}</code></blockquote>\n\
             <blockquote>👤 Owner: <code>{owner}</code> · Bot Lama: <code>{}</code></blockquote>",
            new_me.id,
            escape_html(&plan),
            req.old_bot_id
        );
        if let Ok(sent) = st
            .bot
            .main_api()
            .send_html(st.config.log_grp, &log_msg, None, None, true, None)
            .await
        {
            if let Some(mid) = sent.get("message_id").and_then(|v| v.as_i64()) {
                let _ = st.bot.main_api().pin_message(st.config.log_grp, mid).await;
            }
        }
    }

    Json(json!({
        "success": true,
        "message": format!("Pengaturan berhasil dipindahkan ke @{} dan langsung aktif!", new_me.username)
    }))
    .into_response()
}

async fn api_webapp_restart(
    State(st): State<WebState>,
    Json(req): Json<WebAppRestartReq>,
) -> Response {
    let Ok(tg_user) =
        verify_telegram_webapp_init_data(&req.init_data, &st.config.bot_token, 86400)
    else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "success": false, "message": "Sesi Telegram WebApp tidak valid." })),
        )
            .into_response();
    };

    let owner = st.db.get_owner(req.bot_id).await.ok().flatten().unwrap_or(0);
    if owner != tg_user.id && !st.config.is_owner(tg_user.id) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "success": false, "message": "Anda bukan pemilik bot ini." })),
        )
            .into_response();
    }

    match st.bot.restart_child_bot(req.bot_id).await {
        Ok(me) => Json(json!({
            "success": true,
            "message": format!("Bot @{} berhasil di-restart!", me.username)
        }))
        .into_response(),
        Err(e) => Json(json!({
            "success": false,
            "message": format!("Gagal restart bot: {e}")
        }))
        .into_response(),
    }
}
