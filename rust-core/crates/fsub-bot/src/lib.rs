pub mod api;
pub mod child_bot;
pub mod fonts;
pub mod main_bot;

pub use api::{
    apply_button_decor, build_post_keyboard, decode_data_url_image, decode_payload, encode_payload,
    escape_html, extract_button_text_and_emoji, extract_telegram_html,
    extract_telegram_html_with_offset, format_user_template, markdown_to_telegram_html,
    normalize_button_style, normalize_custom_emoji_id, parse_button_text_and_emoji,
    parse_post_button_specs, user_mention_html, BotMe, TgBotApi,
};

use anyhow::{anyhow, Result};
use chrono::{Duration as ChronoDuration, Utc};
use chrono_tz::Asia::Jakarta;
use dashmap::DashMap;
use fsub_config::AppConfig;
use fsub_db::{AppDatabase, ChildBotRecord};
use serde::Serialize;
use serde_json::json;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

/// Runtime status of a single running Telegram bot (Main or Child).
#[derive(Debug, Clone, Serialize)]
pub struct BotRuntimeInfo {
    pub bot_id: i64,
    pub username: String,
    pub first_name: String,
    pub online: bool,
    pub uptime_secs: u64,
}

struct RunningBot {
    me: BotMe,
    api: TgBotApi,
    cancel: CancellationToken,
    started_at: Instant,
    task: JoinHandle<()>,
}

impl RunningBot {
    fn stop(&self) {
        self.cancel.cancel();
        self.task.abort();
    }
}

/// Interactive prompt states replacing Pyrogram `pyromod` `client.ask` / `client.listen` cleanly.
/// Keyed by `(bot_id, user_id)` with automatic expiration (5 minutes) so memory never leaks!
#[derive(Debug, Clone)]
pub enum ConvState {
    // Main bot interactive flows
    AwaitDeployToken { api_id: i32, api_hash: String },
    AwaitGantiBotToken { old_bot_id: i64 },
    // Child bot interactive flows
    AwaitBatchFirst,
    AwaitBatchSecond { first_msg_id: i64 },
    AwaitGenlinkMsg,
    AwaitIdPicker,
    AwaitAddAdmin,
    AwaitAddFsub,
    AwaitAddChdb,
    AwaitListModeLink,
    AwaitStartText,
    AwaitButtonText,
    AwaitChannelButtonText { channel_id: i64 },
    AwaitVvipText,
    AwaitVvipPaymentText,
    AwaitVvipChannel,
    AwaitVvipHarga { channel_id: i64 },
    AwaitVvipProof { channel_id: i64 },
    AwaitPostText,
    AwaitPostMedia,
    AwaitPostButton,
    AwaitFontText,
}

/// Bounded, TTL-expiring in-memory tracker for a user's latest Force-Subscribe prompt message
/// so `chat_member` join events can live-edit the joined channel's button with `✓` in real time.
#[derive(Debug, Clone)]
pub struct ActiveFsubPrompt {
    pub chat_id: i64,
    pub message_id: i64,
    pub retry_payload: Option<String>,
    pub joined_channels: HashSet<i64>,
    pub updated_at: Instant,
}

const FSUB_PROMPT_TTL: Duration = Duration::from_secs(900); // 15 minutes
const FSUB_PROMPT_MAX_ENTRIES: usize = 10_000;

/// Single-process Multi-Bot Engine managing 1 Main Deployer Bot + N Child FileSharing Bots
/// over a single shared HTTP/2 `reqwest::Client` connection pool (~30-60 MiB RAM for 100+ bots!).
#[derive(Clone)]
pub struct BotManager {
    config: Arc<AppConfig>,
    db: AppDatabase,
    http: reqwest::Client,
    started_at: Instant,
    main_api: TgBotApi,
    main_me: Arc<tokio::sync::RwLock<BotMe>>,
    /// Active child bots keyed by `bot_id`
    child_bots: Arc<DashMap<i64, RunningBot>>,
    /// Cached bot usernames (even if offline)
    usernames: Arc<DashMap<i64, String>>,
    /// Interactive conversation states keyed by `(bot_id, user_id)`
    conv_states: Arc<DashMap<(i64, i64), (ConvState, Instant)>>,
    /// Active Force-Subscribe prompt messages keyed by `(bot_id, user_id)` (bounded & auto-expiring)
    fsub_prompts: Arc<DashMap<(i64, i64), ActiveFsubPrompt>>,
    /// Root cancellation token
    root_cancel: CancellationToken,
}

impl BotManager {
    pub async fn new(
        config: Arc<AppConfig>,
        db: AppDatabase,
        root_cancel: CancellationToken,
    ) -> Result<Self> {
        let http = reqwest::Client::builder()
            .pool_max_idle_per_host(64)
            .tcp_keepalive(Duration::from_secs(30))
            .timeout(Duration::from_secs(50))
            .build()?;

        let main_api = TgBotApi::new(http.clone(), config.bot_token.clone());
        let main_me = match main_api.get_me().await {
            Ok(me) => {
                info!(bot_id = me.id, username = %me.username, "Main Bot terverifikasi");
                me
            }
            Err(e) => {
                warn!("getMe Main Bot gagal saat startup ({e}), menggunakan config fallback");
                BotMe {
                    id: config.bot_id,
                    first_name: config.brand_name.clone(),
                    username: config.bot_username.clone(),
                }
            }
        };

        let usernames = Arc::new(DashMap::new());
        usernames.insert(main_me.id, main_me.username.clone());

        Ok(Self {
            config,
            db,
            http,
            started_at: Instant::now(),
            main_api,
            main_me: Arc::new(tokio::sync::RwLock::new(main_me)),
            child_bots: Arc::new(DashMap::new()),
            usernames,
            conv_states: Arc::new(DashMap::new()),
            fsub_prompts: Arc::new(DashMap::new()),
            root_cancel,
        })
    }

    pub fn config(&self) -> &AppConfig {
        &self.config
    }

    pub fn db(&self) -> &AppDatabase {
        &self.db
    }

    pub fn http(&self) -> &reqwest::Client {
        &self.http
    }

    pub fn main_api(&self) -> &TgBotApi {
        &self.main_api
    }

    pub async fn main_me(&self) -> BotMe {
        self.main_me.read().await.clone()
    }

    pub fn uptime_secs(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    pub fn active_child_count(&self) -> usize {
        self.child_bots.len()
    }

    pub fn get_bot_username(&self, bot_id: i64) -> Option<String> {
        self.usernames.get(&bot_id).map(|v| v.clone())
    }

    pub fn find_bot_id_by_username_mem(&self, username: &str) -> Option<(i64, String)> {
        let clean = username.trim().trim_start_matches('@');
        if clean.is_empty() {
            return None;
        }
        for e in self.usernames.iter() {
            if e.value().eq_ignore_ascii_case(clean) {
                return Some((*e.key(), e.value().clone()));
            }
        }
        None
    }

    pub fn get_child_api(&self, bot_id: i64) -> Option<TgBotApi> {
        self.child_bots.get(&bot_id).map(|b| b.api.clone())
    }

    pub fn list_running_bots(&self) -> Vec<BotRuntimeInfo> {
        self.child_bots
            .iter()
            .map(|e| BotRuntimeInfo {
                bot_id: e.me.id,
                username: e.me.username.clone(),
                first_name: e.me.first_name.clone(),
                online: true,
                uptime_secs: e.started_at.elapsed().as_secs(),
            })
            .collect()
    }

    pub fn is_child_online(&self, bot_id: i64) -> bool {
        self.child_bots.contains_key(&bot_id)
    }

    // ==================== CONVERSATION STATE (`pyromod` replacement) ====================

    pub fn set_conv_state(&self, bot_id: i64, user_id: i64, state: ConvState) {
        self.conv_states
            .insert((bot_id, user_id), (state, Instant::now()));
    }

    pub fn clear_conv_state(&self, bot_id: i64, user_id: i64) {
        self.conv_states.remove(&(bot_id, user_id));
    }

    pub fn take_conv_state(&self, bot_id: i64, user_id: i64) -> Option<ConvState> {
        let (_, (state, created)) = self.conv_states.remove(&(bot_id, user_id))?;
        if created.elapsed() > Duration::from_secs(300) {
            return None;
        }
        Some(state)
    }

    pub fn peek_conv_state(&self, bot_id: i64, user_id: i64) -> Option<ConvState> {
        let entry = self.conv_states.get(&(bot_id, user_id))?;
        if entry.1.elapsed() > Duration::from_secs(300) {
            drop(entry);
            self.conv_states.remove(&(bot_id, user_id));
            return None;
        }
        Some(entry.0.clone())
    }

    // ==================== LIVE FSUB PROMPT TRACKING (BOUNDED RAM) ====================

    pub fn set_fsub_prompt(&self, bot_id: i64, user_id: i64, prompt: ActiveFsubPrompt) {
        if self.fsub_prompts.len() >= 2000 {
            self.fsub_prompts
                .retain(|_, v| v.updated_at.elapsed() <= FSUB_PROMPT_TTL);
        }
        if self.fsub_prompts.len() >= FSUB_PROMPT_MAX_ENTRIES {
            // Hard safety cap: drop oldest batch if still at max capacity
            let mut removed = 0usize;
            self.fsub_prompts.retain(|_, _| {
                if removed < 1000 {
                    removed += 1;
                    false
                } else {
                    true
                }
            });
        }
        self.fsub_prompts.insert((bot_id, user_id), prompt);
    }

    pub fn clear_fsub_prompt(&self, bot_id: i64, user_id: i64) {
        self.fsub_prompts.remove(&(bot_id, user_id));
    }

    /// Update a user's joined status for `channel_id` on their active Fsub prompt.
    /// Returns `Some(updated_prompt)` ONLY if the user has a live prompt AND membership changed.
    pub fn update_fsub_prompt_channel(
        &self,
        bot_id: i64,
        user_id: i64,
        channel_id: i64,
        is_joined: bool,
    ) -> Option<ActiveFsubPrompt> {
        let key = (bot_id, user_id);
        let mut expired = false;
        let result = if let Some(mut entry) = self.fsub_prompts.get_mut(&key) {
            if entry.updated_at.elapsed() > FSUB_PROMPT_TTL {
                expired = true;
                None
            } else {
                let changed = if is_joined {
                    entry.joined_channels.insert(channel_id)
                } else {
                    entry.joined_channels.remove(&channel_id)
                };
                if changed {
                    entry.updated_at = Instant::now();
                    Some(entry.clone())
                } else {
                    None
                }
            }
        } else {
            None
        };
        if expired {
            self.fsub_prompts.remove(&key);
        }
        result
    }

    // ==================== STARTUP & HOT LIFECYCLE ====================

    /// Start Main Bot polling + staggered startup of all Child Bots + daily 05:30 WIB scheduler.
    pub async fn start_all(&self) {
        // 1. Spawn Main Bot polling loop
        let mgr_main = self.clone();
        let main_cancel = self.root_cancel.child_token();
        tokio::spawn(async move {
            run_main_bot_loop(mgr_main, main_cancel).await;
        });

        // 2. Load and start all registered child bots from MongoDB
        let bots = self.db.get_bots().await.unwrap_or_default();
        info!(count = bots.len(), "Memulai semua Child Bot FileSharing...");
        for rec in bots {
            if self.root_cancel.is_cancelled() {
                break;
            }
            if let Some(ref u) = rec.username {
                if !u.trim().is_empty() {
                    self.usernames.insert(rec.bot_id, u.trim().trim_start_matches('@').to_string());
                }
            }
            if let Err(e) = self.start_child_bot(&rec).await {
                warn!(bot_id = rec.bot_id, error = %e, "Gagal start child bot saat boot");
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
        }

        // 3. Spawn Daily Expiry Scheduler (05:30 WIB, exact fsubbeta-main schedule — zero restart needed!)
        let mgr_sched = self.clone();
        let sched_cancel = self.root_cancel.child_token();
        tokio::spawn(async move {
            run_daily_expiry_scheduler(mgr_sched, sched_cancel).await;
        });

        info!(
            active_child_bots = self.active_child_count(),
            "Fsub v2 Multi-Bot Engine aktif!"
        );
    }

    /// Hot-start (or hot-restart) a single Child FileSharing Bot without touching any other bot!
    pub async fn start_child_bot(&self, rec: &ChildBotRecord) -> Result<BotMe> {
        // Stop previous instance if already running
        self.stop_child_bot(rec.bot_id);

        let api = TgBotApi::new(self.http.clone(), rec.bot_token.clone());
        let me = match api.get_me().await {
            Ok(m) => m,
            Err(e) => {
                let err_s = e.to_string();
                if err_s.contains("Unauthorized") || err_s.contains("401") {
                    warn!(bot_id = rec.bot_id, "Token bot tidak valid / terban (Unauthorized)");
                }
                return Err(anyhow!("Gagal verifikasi bot {}: {err_s}", rec.bot_id));
            }
        };

        self.usernames.insert(me.id, me.username.clone());
        if !me.username.is_empty() {
            let _ = self.db.add_backup_bot(&me.username, me.id).await;
            let _ = self
                .db
                .add_bot(me.id, rec.api_id, &rec.api_hash, &rec.bot_token, Some(&me.username))
                .await;
        }

        // Clear any leftover webhook on this child bot token so getUpdates won't hit 409 webhook conflict
        let _ = api.delete_webhook().await;

        // Refresh cached invite links for Force-Sub channels (`reback_fsub`)
        let _ = self.reback_fsub(&api, me.id).await;

        let cancel = self.root_cancel.child_token();
        let mgr_clone = self.clone();
        let me_clone = me.clone();
        let api_clone = api.clone();
        let loop_cancel = cancel.clone();
        let task = tokio::spawn(async move {
            run_child_bot_loop(mgr_clone, me_clone, api_clone, loop_cancel).await;
        });

        self.child_bots.insert(
            me.id,
            RunningBot {
                me: me.clone(),
                api,
                cancel,
                started_at: Instant::now(),
                task,
            },
        );
        info!(bot_id = me.id, username = %me.username, "Child Bot aktif");
        Ok(me)
    }

    pub fn stop_child_bot(&self, bot_id: i64) -> bool {
        self.fsub_prompts.retain(|(bid, _), _| *bid != bot_id);
        if let Some((_, running)) = self.child_bots.remove(&bot_id) {
            running.stop();
            info!(bot_id, "Child Bot dihentikan");
            true
        } else {
            false
        }
    }

    pub async fn restart_child_bot(&self, bot_id: i64) -> Result<BotMe> {
        let Some(rec) = self.db.get_bot(bot_id).await? else {
            return Err(anyhow!("Bot {bot_id} tidak ditemukan di database"));
        };
        self.start_child_bot(&rec).await
    }

    /// Ensures a child bot is actively polling (used when `/exfsub`, `/set`, `/abis`, or Web Dashboard extends an expired bot).
    /// If already running (e.g. in expired grace mode), refreshes Force-Sub cache and leaves it running seamlessly;
    /// if offline, starts it immediately from MongoDB without requiring bot re-creation!
    pub async fn ensure_child_running(&self, bot_id: i64) -> Result<bool> {
        if let Some(api) = self.get_child_api(bot_id) {
            let _ = self.reback_fsub(&api, bot_id).await;
            return Ok(true);
        }
        let Some(rec) = self.db.get_bot(bot_id).await? else {
            return Ok(false);
        };
        self.start_child_bot(&rec).await?;
        Ok(true)
    }

    pub async fn reload_all_child_bots(&self) -> (usize, usize) {
        let bots = self.db.get_bots().await.unwrap_or_default();
        let mut ok = 0usize;
        let mut fail = 0usize;
        for rec in bots {
            match self.start_child_bot(&rec).await {
                Ok(_) => ok += 1,
                Err(_) => fail += 1,
            }
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
        (ok, fail)
    }

    pub fn stop_all(&self) {
        self.root_cancel.cancel();
        let ids: Vec<i64> = self.child_bots.iter().map(|e| *e.key()).collect();
        for id in ids {
            self.stop_child_bot(id);
        }
    }

    /// Refresh & cache invite links for every Force-Sub channel of `bot_id` (exact `reback_fsub` parity!).
    pub async fn reback_fsub(&self, api: &TgBotApi, bot_id: i64) -> Vec<String> {
        let fsubs = self.db.get_chfsub(bot_id).await.unwrap_or_default();
        if fsubs.is_empty() {
            self.db.set_linkfsub_pairs_cache(bot_id, Vec::new());
            return Vec::new();
        }
        let mut pairs: Vec<(i64, String)> = Vec::with_capacity(fsubs.len());
        for ch_id in fsubs {
            match api.get_chat(json!(ch_id)).await {
                Ok(chat) => {
                    if let Some(inv) = chat
                        .get("invite_link")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                    {
                        pairs.push((ch_id, inv.to_string()));
                    } else if let Some(uname) = chat
                        .get("username")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                    {
                        pairs.push((ch_id, format!("https://t.me/{uname}")));
                    } else if let Ok(exported) = api.export_chat_invite_link(ch_id).await {
                        pairs.push((ch_id, exported));
                    } else {
                        let _ = self.db.remove_chfsub(bot_id, ch_id).await;
                    }
                }
                Err(_) => {
                    let _ = self.db.remove_chfsub(bot_id, ch_id).await;
                }
            }
        }
        let links: Vec<String> = pairs.iter().map(|(_, l)| l.clone()).collect();
        self.db.set_linkfsub_pairs_cache(bot_id, pairs);
        links
    }

    /// Daily expired check with 30-day grace period:
    /// - Expired < 30 days: KEEP bot session & polling alive (bot replies only `"The bot's active period has expired."`)
    ///   so `/exfsub` revives it instantly without re-creating. Notify owner & LOG_GRP once when newly expired.
    /// - Expired >= 30 days (1 month without renewal): permanently stop & remove bot session from DB.
    pub async fn run_expired_check(&self) -> usize {
        const GRACE_DAYS: i64 = 30;
        let now = Utc::now();
        let bots = self.db.get_bots().await.unwrap_or_default();
        let mut newly_expired_lines = Vec::new();
        let mut purged_lines = Vec::new();

        for rec in bots {
            let Ok(Some(exp)) = self.db.get_expired(rec.bot_id).await else {
                continue;
            };
            if now < exp {
                continue;
            }
            let expired_days = (now - exp).num_days();
            let uname = self
                .get_bot_username(rec.bot_id)
                .or(rec.username.clone())
                .map(|u| format!("@{u}"))
                .unwrap_or_else(|| format!("<code>{}</code>", rec.bot_id));

            if expired_days >= GRACE_DAYS {
                // Passed 30-day grace period without renewal -> stop & remove session from DB
                if let Ok(Some(owner_id)) = self.db.get_owner(rec.bot_id).await {
                    let notice = format!(
                        "🗑️ Bot kamu {uname} telah dikeluarkan sesinya karena sudah melewati 30 hari masa tenggang expired tanpa perpanjangan."
                    );
                    let _ = self
                        .main_api
                        .send_html(owner_id, &notice, None, None, true, None)
                        .await;
                }
                self.stop_child_bot(rec.bot_id);
                let _ = self.db.remove_bot(rec.bot_id).await;
                let _ = self.db.remove_expired(rec.bot_id).await;
                purged_lines.push(format!("{}➤ {uname} (expired {expired_days} hari)", purged_lines.len() + 1));
                info!(bot_id = rec.bot_id, expired_days, "Bot expired >=30 hari — sesi dikeluarkan permanen");
            } else {
                // Still within 30-day grace period -> keep session alive, notify owner once
                if self.db.mark_expired_notified(rec.bot_id).await.unwrap_or(false) {
                    if let Ok(Some(owner_id)) = self.db.get_owner(rec.bot_id).await {
                        let sisa_grace = (GRACE_DAYS - expired_days).max(1);
                        let notice = format!(
                            "⛔️ Bot kamu {uname} sudah expired.\n\n\
                             Bot masih tersimpan selama <b>{sisa_grace} hari</b> ke depan — cukup perpanjang via seller (<code>/exfsub</code>) untuk langsung aktif kembali tanpa buat ulang."
                        );
                        if let Some(child_api) = self.get_child_api(rec.bot_id) {
                            let _ = child_api
                                .send_html(owner_id, &notice, None, None, true, None)
                                .await;
                        }
                        let _ = self
                            .main_api
                            .send_html(owner_id, &notice, None, None, true, None)
                            .await;
                    }
                    newly_expired_lines.push(format!("{}➤ {uname}", newly_expired_lines.len() + 1));
                    info!(bot_id = rec.bot_id, "Bot masuk mode expired (masa tenggang 30 hari)");
                }
            }
        }

        if (!newly_expired_lines.is_empty() || !purged_lines.is_empty()) && self.config.log_grp != 0 {
            let mut report = String::new();
            if !newly_expired_lines.is_empty() {
                report.push_str("⛔️ <b>Daftar Bot Expired (Masa Tenggang 30 Hari)</b>\n");
                report.push_str(&newly_expired_lines.join("\n"));
                report.push_str("\n\n");
            }
            if !purged_lines.is_empty() {
                report.push_str("🗑️ <b>Daftar Bot Dihapus Permanen (&gt;= 30 Hari Tidak Diperpanjang)</b>\n");
                report.push_str(&purged_lines.join("\n"));
            }
            if let Ok(sent) = self
                .main_api
                .send_html(self.config.log_grp, report.trim(), None, None, true, None)
                .await
            {
                if let Some(mid) = sent.get("message_id").and_then(|v| v.as_i64()) {
                    let _ = self.main_api.pin_message(self.config.log_grp, mid).await;
                }
            }
        }
        newly_expired_lines.len() + purged_lines.len()
    }

    /// Check bots expiring in 1–3 days, notify owners, and pin report to `LOG_GRP`.
    pub async fn run_expiring_soon_check(&self) -> usize {
        let now = Utc::now();
        let bots = self.db.get_bots().await.unwrap_or_default();
        let mut report = String::from("📆 <b>Daftar Bot Yang Akan Expired 1-3 Hari Lagi:</b>\n\n");
        let mut count = 0usize;

        for rec in bots {
            let Ok(Some(exp)) = self.db.get_expired(rec.bot_id).await else {
                continue;
            };
            let secs = (exp - now).num_seconds();
            if secs <= 0 {
                continue;
            }
            let days_left = (secs as f64 / 86_400.0).ceil() as i64;
            if !(1..=3).contains(&days_left) {
                continue;
            }
            count += 1;
            let uname = self
                .get_bot_username(rec.bot_id)
                .or(rec.username.clone())
                .map(|u| format!("@{u}"))
                .unwrap_or_else(|| format!("<code>{}</code>", rec.bot_id));
            report.push_str(&format!("{count}➤ {uname} | Sisa {days_left} Hari\n"));

            if let Ok(Some(owner_id)) = self.db.get_owner(rec.bot_id).await {
                let notice = format!("⚠️ Bot kamu {uname} sisa {days_left} hari.");
                if let Some(child_api) = self.get_child_api(rec.bot_id) {
                    let _ = child_api
                        .send_html(owner_id, &notice, None, None, true, None)
                        .await;
                }
            }
        }

        if count > 0 && self.config.log_grp != 0 {
            if let Ok(sent) = self
                .main_api
                .send_html(self.config.log_grp, &report, None, None, true, None)
                .await
            {
                if let Some(mid) = sent.get("message_id").and_then(|v| v.as_i64()) {
                    let _ = self.main_api.pin_message(self.config.log_grp, mid).await;
                }
            }
        }
        count
    }

    pub async fn effective_webapp_url(&self) -> String {
        let normalize = |raw: &str| -> String {
            let s = raw.trim().trim_end_matches('/');
            let s = s
                .strip_suffix("/webapp")
                .or_else(|| s.strip_suffix("/seller-webapp"))
                .unwrap_or(s);
            s.trim_end_matches('/').to_string()
        };

        // In quick-tunnel mode (`AUTO_CLOUDFLARED=true` without custom HTTPS domain), prefer live tunnel URL from DB
        if self.config.auto_cloudflared && self.config.cloudflared_token.is_none() {
            if let Some(u) = self.db.get_runtime_webapp_url().await {
                let norm = normalize(&u);
                if norm.starts_with("https://") {
                    return norm;
                }
            }
        }

        let cfg = normalize(&self.config.web_app_url);
        let is_placeholder = cfg.contains("domain-anda.com") || cfg.contains("yourdomain.com");
        if cfg.starts_with("https://") && !is_placeholder {
            return cfg;
        }
        if let Some(u) = self.db.get_runtime_webapp_url().await {
            let norm = normalize(&u);
            if !norm.is_empty() {
                return norm;
            }
        }
        cfg
    }
}

async fn run_main_bot_loop(mgr: BotManager, cancel: CancellationToken) {
    let mut offset: i64 = 0;
    let _ = mgr.main_api.delete_webhook().await;
    info!("Main Bot polling loop dimulai");
    loop {
        if cancel.is_cancelled() {
            break;
        }
        let updates = tokio::select! {
            _ = cancel.cancelled() => break,
            res = mgr.main_api.get_updates(offset, 25) => res,
        };
        match updates {
            Ok(list) => {
                for upd in list {
                    if let Some(uid) = upd.get("update_id").and_then(|v| v.as_i64()) {
                        offset = offset.max(uid + 1);
                    }
                    let m = mgr.clone();
                    tokio::spawn(async move {
                        main_bot::handle_main_update(&m, &upd).await;
                    });
                }
            }
            Err(e) => {
                let s = e.to_string();
                if s.contains("409") {
                    warn!("Main Bot polling conflict (409 — cek apakah ada instance lain berjalan)");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                } else {
                    warn!(error = %s, "Main Bot getUpdates error, retry 3s");
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
            }
        }
    }
}

async fn run_child_bot_loop(
    mgr: BotManager,
    me: BotMe,
    api: TgBotApi,
    cancel: CancellationToken,
) {
    let mut offset: i64 = 0;
    let mut unauth_strikes = 0u32;
    loop {
        if cancel.is_cancelled() {
            break;
        }
        let updates = tokio::select! {
            _ = cancel.cancelled() => break,
            res = api.get_updates(offset, 25) => res,
        };
        match updates {
            Ok(list) => {
                unauth_strikes = 0;
                for upd in list {
                    if let Some(uid) = upd.get("update_id").and_then(|v| v.as_i64()) {
                        offset = offset.max(uid + 1);
                    }
                    let m = mgr.clone();
                    let me_c = me.clone();
                    let api_c = api.clone();
                    tokio::spawn(async move {
                        child_bot::handle_child_update(&m, &me_c, &api_c, &upd).await;
                    });
                }
            }
            Err(e) => {
                let s = e.to_string();
                if s.contains("401") || s.contains("Unauthorized") {
                    unauth_strikes += 1;
                    if unauth_strikes >= 3 {
                        error!(
                            bot_id = me.id,
                            username = %me.username,
                            "Child bot Unauthorized 3x (terban/token dicabut), menghentikan loop"
                        );
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(10)).await;
                } else if s.contains("409") {
                    if s.to_ascii_lowercase().contains("webhook") {
                        let _ = api.delete_webhook().await;
                    }
                    warn!(bot_id = me.id, error = %s, "Child bot polling conflict (409), retry 5s");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                } else {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
            }
        }
    }
}

async fn run_daily_expiry_scheduler(mgr: BotManager, cancel: CancellationToken) {
    loop {
        let now_wib = Utc::now().with_timezone(&Jakarta);
        let mut next = now_wib
            .date_naive()
            .and_hms_opt(5, 30, 0)
            .unwrap()
            .and_local_timezone(Jakarta)
            .single()
            .unwrap_or(now_wib + ChronoDuration::hours(24));
        if now_wib >= next {
            next += ChronoDuration::days(1);
        }
        let wait_secs = (next - now_wib).num_seconds().max(5) as u64;
        info!(next_run = %next, wait_secs, "Scheduler harian expired_cek & mau_habis dijadwalkan (05:30 WIB)");
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(wait_secs)) => {}
        }
        if cancel.is_cancelled() {
            break;
        }
        let exp_cnt = mgr.run_expired_check().await;
        let soon_cnt = mgr.run_expiring_soon_check().await;
        info!(expired = exp_cnt, expiring_soon = soon_cnt, "Scheduler harian selesai");
    }
}
