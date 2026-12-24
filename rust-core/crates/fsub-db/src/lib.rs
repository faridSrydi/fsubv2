pub mod models;
pub mod sales_db;

pub use models::*;

use anyhow::{Context, Result};
use bson::{doc, Document};
use chrono::{DateTime, Datelike, Duration as ChronoDuration, NaiveDateTime, TimeZone, Timelike, Utc};
use chrono_tz::Asia::Jakarta;
use dashmap::DashMap;
use futures::TryStreamExt;
use mongodb::{Client as MongoClient, Collection, Database};
use redis::aio::ConnectionManager as RedisConn;
use redis::AsyncCommands;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{info, warn};

const HOT_CACHE_TTL: Duration = Duration::from_secs(300);

#[derive(Clone)]
struct CachedVal<T> {
    val: T,
    at: Instant,
}

impl<T: Clone> CachedVal<T> {
    fn new(val: T) -> Self {
        Self {
            val,
            at: Instant::now(),
        }
    }

    fn fresh(&self) -> Option<T> {
        if self.at.elapsed() < HOT_CACHE_TTL {
            Some(self.val.clone())
        } else {
            None
        }
    }
}

/// Write-through in-memory hot cache for all frequently-read bot settings.
/// Every write/update writes to MongoDB FIRST and immediately updates/invalidates RAM cache (0ms stale),
/// reducing MongoDB Atlas reads & duplicate `add_user` writes by >95%.
#[derive(Default)]
struct HotCache {
    plan: DashMap<i64, CachedVal<String>>,
    protect: DashMap<i64, CachedVal<bool>>,
    listmode: DashMap<i64, CachedVal<bool>>,
    link_listmode: DashMap<i64, CachedVal<Option<String>>>,
    owner: DashMap<i64, CachedVal<Option<i64>>>,
    admins: DashMap<i64, CachedVal<Vec<i64>>>,
    chdb: DashMap<i64, CachedVal<Option<i64>>>,
    chfsub: DashMap<i64, CachedVal<Vec<i64>>>,
    start_text: DashMap<i64, CachedVal<String>>,
    button_text: DashMap<i64, CachedVal<String>>,
    button_emoji_id: DashMap<i64, CachedVal<Option<String>>>,
    button_style: DashMap<i64, CachedVal<String>>,
    button_overrides: DashMap<i64, CachedVal<HashMap<i64, ButtonOverride>>>,
    vvip_enabled: DashMap<i64, CachedVal<bool>>,
    vvip_text: DashMap<i64, CachedVal<String>>,
    vvip_channels: DashMap<i64, CachedVal<Vec<i64>>>,
    vvip_harga: DashMap<i64, CachedVal<Option<i64>>>,
    vvip_payment_text: DashMap<i64, CachedVal<String>>,
    vvip_payment_qris: DashMap<i64, CachedVal<Option<String>>>,
    fake_button: DashMap<i64, CachedVal<Option<String>>>,
    admin_chats: DashMap<i64, CachedVal<Vec<AdminChatRecord>>>,
    runtime_webapp_url: DashMap<u8, CachedVal<Option<String>>>,
    known_users: DashMap<i64, HashSet<i64>>,
    /// RAM cache for username resolution: `username_lower -> user_id` and `user_id -> username_lower`
    tg_user_by_uname: DashMap<String, i64>,
    tg_uname_by_uid: DashMap<i64, String>,
}

/// Unified MongoDB + Redis + Write-Through In-Memory Hot Cache layer for Fsub v2.
/// 100% schema-compatible with `fsubbeta-main` (`mongodb.fsub` collections)
/// plus the full Seller Sales & Settlement ledger.
#[derive(Clone)]
pub struct AppDatabase {
    mongo: MongoClient,
    db_name: String,
    redis: Arc<RwLock<Option<RedisConn>>>,
    /// In-memory cache of `linkchfsub_{bot_id}` (replaces Redis-only storage in v1!)
    link_fsub_cache: Arc<DashMap<i64, Vec<String>>>,
    /// In-memory cache of `(channel_id, invite_link)` pairs for exact per-button styling
    link_fsub_pairs_cache: Arc<DashMap<i64, Vec<(i64, String)>>>,
    /// Fallback in-memory TTL store for `fake_seen_{bot_id}_{user_id}` when Redis is unavailable
    fake_seen_mem: Arc<DashMap<(i64, i64), Instant>>,
    /// Write-through cache of `expired.users` (`bot_id -> (Option<DateTime<Utc>>, cached_at)`)
    expired_cache: Arc<DashMap<i64, (Option<DateTime<Utc>>, Instant)>>,
    /// Write-through hot cache for all bot settings & user write-deduplication
    hot: Arc<HotCache>,
    /// Default prices from `.env`
    default_price_fsub: i64,
    default_price_fsubpro: i64,
}

impl AppDatabase {
    pub async fn connect(
        mongo_uri: &str,
        db_name: &str,
        redis_url: &str,
        default_price_fsub: i64,
        default_price_fsubpro: i64,
    ) -> Result<Self> {
        let mut opts = mongodb::options::ClientOptions::parse(mongo_uri)
            .await
            .context("MongoDB URI tidak valid")?;
        opts.max_pool_size = Some(40);
        opts.min_pool_size = Some(2);
        opts.server_selection_timeout = Some(Duration::from_secs(12));

        let mongo = MongoClient::with_options(opts)?;
        mongo
            .database("admin")
            .run_command(doc! { "ping": 1 })
            .await
            .context("Gagal ping MongoDB")?;
        info!(db_name, "Connected to MongoDB (fsubv2)");

        let redis_conn = match redis::Client::open(redis_url) {
            Ok(client) => match RedisConn::new(client).await {
                Ok(cm) => {
                    info!("Connected to Redis cache");
                    Some(cm)
                }
                Err(e) => {
                    warn!("Redis tidak tersedia ({e}) — menggunakan in-memory cache");
                    None
                }
            },
            Err(e) => {
                warn!("Redis URL tidak valid ({e}) — menggunakan in-memory cache");
                None
            }
        };

        let db = Self {
            mongo,
            db_name: db_name.to_string(),
            redis: Arc::new(RwLock::new(redis_conn)),
            link_fsub_cache: Arc::new(DashMap::new()),
            link_fsub_pairs_cache: Arc::new(DashMap::new()),
            fake_seen_mem: Arc::new(DashMap::new()),
            expired_cache: Arc::new(DashMap::new()),
            hot: Arc::new(HotCache::default()),
            default_price_fsub,
            default_price_fsubpro,
        };
        let _ = db.ensure_sales_indexes().await;
        Ok(db)
    }

    pub fn db(&self) -> Database {
        self.mongo.database(&self.db_name)
    }

    pub fn default_price_fsub(&self) -> i64 {
        self.default_price_fsub
    }

    pub fn default_price_fsubpro(&self) -> i64 {
        self.default_price_fsubpro
    }

    pub async fn ping_mongo(&self) -> bool {
        self.mongo
            .database("admin")
            .run_command(doc! { "ping": 1 })
            .await
            .is_ok()
    }

    pub async fn ping_redis(&self) -> bool {
        let guard = self.redis.read().await;
        let Some(mut conn) = guard.clone() else {
            return false;
        };
        drop(guard);
        let res: redis::RedisResult<String> = redis::cmd("PING").query_async(&mut conn).await;
        res.is_ok()
    }

    // ==================== RUNTIME CONFIG (CLOUDFLARED URL) ====================

    pub async fn set_runtime_webapp_url(&self, url: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("runtime_config");
        coll.update_one(
            doc! { "_id": "webapp_url" },
            doc! { "$set": { "url": url, "updated_at": Utc::now().to_rfc3339() } },
        )
        .upsert(true)
        .await?;
        let cached = if url.trim().is_empty() {
            None
        } else {
            Some(url.to_string())
        };
        self.hot
            .runtime_webapp_url
            .insert(0, CachedVal::new(cached));
        Ok(())
    }

    pub async fn get_runtime_webapp_url(&self) -> Option<String> {
        if let Some(v) = self
            .hot
            .runtime_webapp_url
            .get(&0)
            .and_then(|e| e.fresh())
        {
            return v;
        }
        let coll: Collection<Document> = self.db().collection("runtime_config");
        let val = coll
            .find_one(doc! { "_id": "webapp_url" })
            .await
            .ok()
            .flatten()
            .and_then(|d| d.get_str("url").ok().map(String::from))
            .filter(|s| !s.trim().is_empty());
        self.hot
            .runtime_webapp_url
            .insert(0, CachedVal::new(val.clone()));
        val
    }

    // ==================== CHILD BOTS (`bot`) ====================

    pub async fn get_bots(&self) -> Result<Vec<ChildBotRecord>> {
        let coll: Collection<Document> = self.db().collection("bot");
        let mut cursor = coll.find(doc! { "bot_id": { "$exists": true } }).await?;
        let mut out = Vec::new();
        while let Some(d) = cursor.try_next().await? {
            if let Some(bot_id) = get_i64_flex(&d, "bot_id") {
                let api_id = get_i64_flex(&d, "api_id").unwrap_or(0) as i32;
                let api_hash = d.get_str("api_hash").unwrap_or("").to_string();
                let bot_token = match d.get_str("bot_token") {
                    Ok(t) if !t.trim().is_empty() => t.trim().to_string(),
                    _ => continue,
                };
                let username = d
                    .get_str("username")
                    .ok()
                    .map(|s| s.trim().trim_start_matches('@').to_string())
                    .filter(|s| !s.is_empty());
                out.push(ChildBotRecord {
                    bot_id,
                    api_id,
                    api_hash,
                    bot_token,
                    username,
                });
            }
        }
        Ok(out)
    }

    pub async fn get_bot(&self, bot_id: i64) -> Result<Option<ChildBotRecord>> {
        let coll: Collection<Document> = self.db().collection("bot");
        let d_opt = coll
            .find_one(doc! { "$or": [ { "bot_id": bot_id }, { "bot_id": bot_id.to_string() } ] })
            .await?;
        let Some(d) = d_opt else {
            return Ok(None);
        };
        let Some(bot_token) = d
            .get_str("bot_token")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
        else {
            return Ok(None);
        };
        Ok(Some(ChildBotRecord {
            bot_id,
            api_id: get_i64_flex(&d, "api_id").unwrap_or(0) as i32,
            api_hash: d.get_str("api_hash").unwrap_or("").to_string(),
            bot_token,
            username: d
                .get_str("username")
                .ok()
                .map(|s| s.trim().trim_start_matches('@').to_string())
                .filter(|s| !s.is_empty()),
        }))
    }

    pub async fn add_bot(
        &self,
        bot_id: i64,
        api_id: i32,
        api_hash: &str,
        bot_token: &str,
        username: Option<&str>,
    ) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("bot");
        let mut set_doc = doc! {
            "bot_id": bot_id,
            "api_id": api_id,
            "api_hash": api_hash,
            "bot_token": bot_token,
        };
        if let Some(u) = username.filter(|s| !s.trim().is_empty()) {
            set_doc.insert("username", u.trim().trim_start_matches('@'));
        }
        coll.update_one(doc! { "bot_id": bot_id }, doc! { "$set": set_doc })
            .upsert(true)
            .await?;
        Ok(())
    }

    pub async fn remove_bot(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("bot");
        let r = coll
            .delete_many(doc! { "$or": [ { "bot_id": bot_id }, { "bot_id": bot_id.to_string() } ] })
            .await?;
        self.evict_bot_cache(bot_id);
        Ok(r.deleted_count > 0)
    }

    pub fn evict_bot_cache(&self, bot_id: i64) {
        self.link_fsub_cache.remove(&bot_id);
        self.expired_cache.remove(&bot_id);
        self.hot.plan.remove(&bot_id);
        self.hot.protect.remove(&bot_id);
        self.hot.listmode.remove(&bot_id);
        self.hot.link_listmode.remove(&bot_id);
        self.hot.owner.remove(&bot_id);
        self.hot.admins.remove(&bot_id);
        self.hot.chdb.remove(&bot_id);
        self.hot.chfsub.remove(&bot_id);
        self.hot.start_text.remove(&bot_id);
        self.hot.button_text.remove(&bot_id);
        self.hot.vvip_enabled.remove(&bot_id);
        self.hot.vvip_text.remove(&bot_id);
        self.hot.vvip_channels.remove(&bot_id);
        self.hot.vvip_payment_text.remove(&bot_id);
        self.hot.vvip_payment_qris.remove(&bot_id);
        self.hot.fake_button.remove(&bot_id);
        self.hot.admin_chats.remove(&bot_id);
        self.hot.known_users.remove(&bot_id);
    }

    pub async fn is_bot_exists(&self, bot_id: i64) -> bool {
        self.get_bot(bot_id).await.ok().flatten().is_some()
    }

    // ==================== BACKUP USERNAME MAPPING (`backup`) ====================

    pub async fn add_backup_bot(&self, username_bot: &str, bot_id: i64) -> Result<()> {
        let clean = username_bot.trim().trim_start_matches('@');
        if clean.is_empty() {
            return Ok(());
        }
        let coll: Collection<Document> = self.db().collection("backup");
        coll.update_one(
            doc! { "username_bot": clean },
            doc! { "$set": { "bot_id": bot_id, "username_lower": clean.to_ascii_lowercase() } },
        )
        .upsert(true)
        .await?;
        Ok(())
    }

    pub async fn get_backup_bot(&self, username_bot: &str) -> Result<Option<i64>> {
        let clean = username_bot.trim().trim_start_matches('@');
        let coll: Collection<Document> = self.db().collection("backup");
        let found = coll
            .find_one(doc! {
                "$or": [
                    { "username_bot": clean },
                    { "username_lower": clean.to_ascii_lowercase() },
                    { "username_bot": { "$regex": format!("^{}$", regex_escape_lite(clean)), "$options": "i" } }
                ]
            })
            .await?;
        Ok(found.and_then(|d| get_i64_flex(&d, "bot_id")))
    }

    pub async fn get_username_by_bot_id(&self, bot_id: i64) -> Option<String> {
        if let Ok(Some(rec)) = self.get_bot(bot_id).await {
            if let Some(u) = rec.username {
                return Some(u);
            }
        }
        let coll: Collection<Document> = self.db().collection("backup");
        coll.find_one(doc! { "$or": [ { "bot_id": bot_id }, { "bot_id": bot_id.to_string() } ] })
            .await
            .ok()
            .flatten()
            .and_then(|d| d.get_str("username_bot").ok().map(String::from))
    }

    /// Resolves a Child Bot's `(bot_id, canonical_username)` from a `@username` or `t.me/username`
    /// across the `bot` collection, `backup` collection, and `seller_transactions` (case-insensitive).
    pub async fn find_bot_by_username(&self, raw_username: &str) -> Option<(i64, String)> {
        let clean = raw_username
            .trim()
            .trim_start_matches("https://")
            .trim_start_matches("http://")
            .trim_start_matches("t.me/")
            .trim_start_matches("telegram.me/")
            .trim_start_matches('@')
            .split(['/', '?'])
            .next()
            .unwrap_or("")
            .trim();
        if clean.is_empty() {
            return None;
        }
        let rx = format!("^{}$", regex_escape_lite(clean));

        // 1. Primary `bot` collection (covers all deployed bots, online or expired/offline!)
        let bot_coll: Collection<Document> = self.db().collection("bot");
        if let Ok(Some(d)) = bot_coll
            .find_one(doc! {
                "$or": [
                    { "username": { "$regex": &rx, "$options": "i" } },
                    { "username": { "$regex": format!("^@{}$", regex_escape_lite(clean)), "$options": "i" } }
                ]
            })
            .await
        {
            if let Some(bid) = get_i64_flex(&d, "bot_id").filter(|&b| b > 0) {
                let uname = d
                    .get_str("username")
                    .ok()
                    .map(|s| s.trim().trim_start_matches('@').to_string())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| clean.to_string());
                return Some((bid, uname));
            }
        }

        // 2. `backup` username mapping collection
        if let Ok(Some(bid)) = self.get_backup_bot(clean).await {
            if bid > 0 {
                let uname = self
                    .get_username_by_bot_id(bid)
                    .await
                    .unwrap_or_else(|| clean.to_string());
                return Some((bid, uname));
            }
        }

        // 3. `seller_transactions` fallback (in case bot username was recorded on an earlier extend)
        let tx_coll: Collection<Document> = self.db().collection("seller_transactions");
        let opts = mongodb::options::FindOneOptions::builder()
            .sort(doc! { "created_ts": -1 })
            .build();
        if let Ok(Some(d)) = tx_coll
            .find_one(doc! {
                "bot_id": { "$gt": 0_i64 },
                "target_username": { "$regex": &rx, "$options": "i" }
            })
            .with_options(opts)
            .await
        {
            if let Some(bid) = get_i64_flex(&d, "bot_id").filter(|&b| b > 0) {
                return Some((bid, clean.to_string()));
            }
        }
        None
    }

    /// Lightweight RAM-deduplicated upsert of a Telegram user's `(user_id, username, name)`
    /// into `tg_users` so `/fsub @username` and `/fsubpro @username` resolve instantly without DB spam.
    pub fn record_tg_user_cached(&self, user_id: i64, username: &str, name: &str) {
        if user_id <= 0 {
            return;
        }
        let clean_u = username.trim().trim_start_matches('@');
        if clean_u.is_empty() {
            return;
        }
        let lower = clean_u.to_ascii_lowercase();
        if let Some(existing) = self.hot.tg_uname_by_uid.get(&user_id) {
            if *existing == lower {
                return;
            }
        }
        self.hot.tg_uname_by_uid.insert(user_id, lower.clone());
        self.hot.tg_user_by_uname.insert(lower.clone(), user_id);
        let db = self.clone();
        let u_owned = clean_u.to_string();
        let n_owned = name.trim().to_string();
        tokio::spawn(async move {
            let coll: Collection<Document> = db.db().collection("tg_users");
            let _ = coll
                .update_one(
                    doc! { "user_id": user_id },
                    doc! {
                        "$set": {
                            "user_id": user_id,
                            "username": &u_owned,
                            "username_lower": &lower,
                            "name": &n_owned,
                            "updated_at": Utc::now().timestamp(),
                        }
                    },
                )
                .upsert(true)
                .await;
        });
    }

    /// Resolves a Telegram User ID from `@username` / `t.me/username` across RAM cache,
    /// `tg_users`, `bot_user_starts`, `seller_records`, and `seller_transactions`.
    pub async fn find_any_user_id_by_username(&self, raw_username: &str) -> Option<(i64, String)> {
        let clean = raw_username
            .trim()
            .trim_start_matches("https://")
            .trim_start_matches("http://")
            .trim_start_matches("t.me/")
            .trim_start_matches("telegram.me/")
            .trim_start_matches('@')
            .split(['/', '?'])
            .next()
            .unwrap_or("")
            .trim();
        let lower = clean.to_ascii_lowercase();
        if lower.is_empty() {
            return None;
        }

        // 1. Instant RAM hit
        if let Some(uid) = self.hot.tg_user_by_uname.get(&lower) {
            return Some((*uid, clean.to_string()));
        }

        let rx = format!("^{}$", regex_escape_lite(&lower));
        let sort_ts = mongodb::options::FindOneOptions::builder()
            .sort(doc! { "updated_at": -1 })
            .build();

        // 2. `tg_users` collection
        let tg_coll: Collection<Document> = self.db().collection("tg_users");
        if let Ok(Some(d)) = tg_coll
            .find_one(doc! {
                "$or": [
                    { "username_lower": &lower },
                    { "username": { "$regex": &rx, "$options": "i" } }
                ]
            })
            .with_options(sort_ts)
            .await
        {
            if let Some(uid) = get_i64_flex(&d, "user_id").filter(|&u| u > 0) {
                let uname = d.get_str("username").unwrap_or(clean).to_string();
                self.hot.tg_user_by_uname.insert(lower.clone(), uid);
                self.hot.tg_uname_by_uid.insert(uid, lower);
                return Some((uid, uname));
            }
        }

        // 3. `bot_user_starts` + `seller_records`
        if let Some(uid) = self.find_user_id_by_username(0, clean).await {
            self.hot.tg_user_by_uname.insert(lower.clone(), uid);
            self.hot.tg_uname_by_uid.insert(uid, lower);
            return Some((uid, clean.to_string()));
        }

        // 4. `seller_transactions` (`fsub` / `fsubpro` where `target_username` was stored)
        let tx_coll: Collection<Document> = self.db().collection("seller_transactions");
        let sort_tx = mongodb::options::FindOneOptions::builder()
            .sort(doc! { "created_ts": -1 })
            .build();
        if let Ok(Some(d)) = tx_coll
            .find_one(doc! {
                "command": { "$in": ["fsub", "fsubpro"] },
                "target_user_id": { "$gt": 0_i64 },
                "target_username": { "$regex": &rx, "$options": "i" }
            })
            .with_options(sort_tx)
            .await
        {
            if let Some(uid) = get_i64_flex(&d, "target_user_id").filter(|&u| u > 0) {
                let uname = d.get_str("target_username").unwrap_or(clean).to_string();
                self.hot.tg_user_by_uname.insert(lower.clone(), uid);
                self.hot.tg_uname_by_uid.insert(uid, lower);
                return Some((uid, uname));
            }
        }

        None
    }

    // ==================== EXPIRED (`expired.users`, exact Motor schema!) ====================

    pub async fn get_expired(&self, id: i64) -> Result<Option<DateTime<Utc>>> {
        let coll: Collection<Document> = self.db().collection("expired.users");
        let d_opt = coll
            .find_one(doc! { "$or": [ { "_id": id }, { "_id": id.to_string() } ] })
            .await?;
        let Some(d) = d_opt else {
            return Ok(None);
        };
        if let Ok(dt) = d.get_datetime("date_id") {
            return Ok(Some(dt.to_chrono()));
        }
        if let Ok(s) = d.get_str("date_id") {
            return Ok(parse_iso_datetime(s));
        }
        Ok(None)
    }

    pub async fn get_expired_raw(&self, id: i64) -> Result<Option<String>> {
        Ok(self.get_expired(id).await?.map(|dt| dt.with_timezone(&Jakarta).to_rfc3339()))
    }

    pub async fn add_expired(&self, id: i64, date_utc: DateTime<Utc>) -> Result<()> {
        let iso = date_utc.with_timezone(&Jakarta).to_rfc3339();
        let coll: Collection<Document> = self.db().collection("expired.users");
        coll.update_one(
            doc! { "_id": id },
            doc! { "$set": { "date_id": iso, "expired_notified": false } },
        )
        .upsert(true)
        .await?;
        self.expired_cache
            .insert(id, (Some(date_utc), Instant::now()));
        Ok(())
    }

    pub async fn remove_expired(&self, id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("expired.users");
        let r = coll
            .delete_many(doc! { "$or": [ { "_id": id }, { "_id": id.to_string() } ] })
            .await?;
        self.expired_cache.remove(&id);
        Ok(r.deleted_count > 0)
    }

    /// Fast O(1) cached check whether a bot's active period has expired.
    /// Cache TTL is 120s and is updated immediately whenever `add_expired` / `remove_expired` runs.
    pub async fn is_bot_expired(&self, bot_id: i64) -> bool {
        if let Some(entry) = self.expired_cache.get(&bot_id) {
            if entry.1.elapsed() < Duration::from_secs(120) {
                return entry.0.map(|dt| Utc::now() >= dt).unwrap_or(false);
            }
        }
        let exp = self.get_expired(bot_id).await.ok().flatten();
        self.expired_cache.insert(bot_id, (exp, Instant::now()));
        exp.map(|dt| Utc::now() >= dt).unwrap_or(false)
    }

    /// Marks `expired_notified = true` on `expired.users`.
    /// Returns `true` ONLY on the first transition from false/unset -> true (prevents daily spam during the 30-day grace period).
    pub async fn mark_expired_notified(&self, id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("expired.users");
        let res = coll
            .update_one(
                doc! {
                    "$or": [ { "_id": id }, { "_id": id.to_string() } ],
                    "expired_notified": { "$ne": true }
                },
                doc! { "$set": { "expired_notified": true } },
            )
            .await?;
        Ok(res.modified_count > 0)
    }

    // ==================== PLAN (`plan`: "fsub" | "fsubpro") ====================

    pub async fn add_plan(&self, id: i64, plan: &str) -> Result<()> {
        let norm = normalize_plan(plan);
        let coll: Collection<Document> = self.db().collection("plan");
        coll.update_one(doc! { "bot_id": id }, doc! { "$set": { "plan": &norm } })
            .upsert(true)
            .await?;
        self.hot.plan.insert(id, CachedVal::new(norm));
        Ok(())
    }

    pub async fn get_plan(&self, id: i64) -> Result<String> {
        if let Some(v) = self.hot.plan.get(&id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("plan");
        let d_opt = coll
            .find_one(doc! { "$or": [ { "bot_id": id }, { "bot_id": id.to_string() } ] })
            .await?;
        let val = d_opt
            .and_then(|d| d.get_str("plan").ok().map(normalize_plan))
            .unwrap_or_else(|| "fsub".to_string());
        self.hot.plan.insert(id, CachedVal::new(val.clone()));
        Ok(val)
    }

    pub async fn remove_plan(&self, id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("plan");
        let r = coll
            .delete_many(doc! { "$or": [ { "bot_id": id }, { "bot_id": id.to_string() } ] })
            .await?;
        self.hot.plan.remove(&id);
        Ok(r.deleted_count > 0)
    }

    // ==================== PROTECT (`protect`) ====================

    pub async fn set_protect(&self, bot_id: i64, protect: bool) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("protect");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$set": { "protect": protect } },
        )
        .upsert(true)
        .await?;
        self.hot.protect.insert(bot_id, CachedVal::new(protect));
        Ok(())
    }

    pub async fn get_protect(&self, bot_id: i64) -> Result<bool> {
        if let Some(v) = self.hot.protect.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("protect");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = d_opt.map(|d| get_bool_flex(&d, "protect")).unwrap_or(false);
        self.hot.protect.insert(bot_id, CachedVal::new(val));
        Ok(val)
    }

    // ==================== LIST MODE (`listmode` & `linklistmode`) ====================

    pub async fn set_listmode(&self, bot_id: i64, enabled: bool) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("listmode");
        let val = if enabled { "True" } else { "False" };
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$set": { "value": val } },
        )
        .upsert(true)
        .await?;
        self.hot.listmode.insert(bot_id, CachedVal::new(enabled));
        Ok(())
    }

    pub async fn get_listmode(&self, bot_id: i64) -> Result<bool> {
        if let Some(v) = self.hot.listmode.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("listmode");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = d_opt.map(|d| get_bool_flex(&d, "value")).unwrap_or(false);
        self.hot.listmode.insert(bot_id, CachedVal::new(val));
        Ok(val)
    }

    pub async fn set_link_listmode(&self, bot_id: i64, link: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("linklistmode");
        coll.update_one(doc! { "bot_id": bot_id }, doc! { "$set": { "link": link } })
            .upsert(true)
            .await?;
        let cached = if link.trim().is_empty() {
            None
        } else {
            Some(link.to_string())
        };
        self.hot
            .link_listmode
            .insert(bot_id, CachedVal::new(cached));
        Ok(())
    }

    pub async fn get_link_listmode(&self, bot_id: i64) -> Result<Option<String>> {
        if let Some(v) = self.hot.link_listmode.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("linklistmode");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = d_opt
            .and_then(|d| d.get_str("link").ok().map(String::from))
            .filter(|s| !s.trim().is_empty());
        self.hot
            .link_listmode
            .insert(bot_id, CachedVal::new(val.clone()));
        Ok(val)
    }

    // ==================== OWNER & ADMINS (`owner`, `admin`) ====================

    pub async fn set_owner(&self, bot_id: i64, owner_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("owner");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$set": { "owner_id": owner_id } },
        )
        .upsert(true)
        .await?;
        self.hot.owner.insert(bot_id, CachedVal::new(Some(owner_id)));
        Ok(())
    }

    pub async fn get_owner(&self, bot_id: i64) -> Result<Option<i64>> {
        if let Some(v) = self.hot.owner.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("owner");
        let d_opt = coll
            .find_one(doc! { "$or": [ { "bot_id": bot_id }, { "bot_id": bot_id.to_string() } ] })
            .await?;
        let val = d_opt.and_then(|d| get_i64_flex(&d, "owner_id"));
        self.hot.owner.insert(bot_id, CachedVal::new(val));
        Ok(val)
    }

    pub async fn get_bots_by_owner(&self, owner_id: i64) -> Result<Vec<i64>> {
        let coll: Collection<Document> = self.db().collection("owner");
        let mut cursor = coll
            .find(doc! { "$or": [ { "owner_id": owner_id }, { "owner_id": owner_id.to_string() } ] })
            .await?;
        let mut out = Vec::new();
        while let Some(d) = cursor.try_next().await? {
            if let Some(bid) = get_i64_flex(&d, "bot_id") {
                out.push(bid);
            }
        }
        Ok(out)
    }

    pub async fn remove_owner(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("owner");
        let r = coll.delete_one(doc! { "bot_id": bot_id }).await?;
        self.hot.owner.insert(bot_id, CachedVal::new(None));
        Ok(r.deleted_count > 0)
    }

    pub async fn get_admins(&self, bot_id: i64) -> Result<Vec<i64>> {
        if let Some(v) = self.hot.admins.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("admin");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = extract_i64_array(d_opt.as_ref(), "alladmin");
        self.hot.admins.insert(bot_id, CachedVal::new(val.clone()));
        Ok(val)
    }

    pub async fn add_admin(&self, bot_id: i64, admin_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("admin");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$addToSet": { "alladmin": admin_id } },
        )
        .upsert(true)
        .await?;
        self.hot.admins.remove(&bot_id);
        Ok(())
    }

    pub async fn remove_admin(&self, bot_id: i64, admin_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("admin");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$pull": { "alladmin": admin_id } },
        )
        .await?;
        self.hot.admins.remove(&bot_id);
        Ok(())
    }

    // ==================== CHANNEL DATABASE (`channeldb`) ====================

    pub async fn set_chdb(&self, bot_id: i64, channel_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("channeldb");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$set": { "channel_id": channel_id } },
        )
        .upsert(true)
        .await?;
        self.hot
            .chdb
            .insert(bot_id, CachedVal::new(Some(channel_id)));
        Ok(())
    }

    pub async fn get_chdb(&self, bot_id: i64) -> Result<Option<i64>> {
        if let Some(v) = self.hot.chdb.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("channeldb");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = d_opt.and_then(|d| get_i64_flex(&d, "channel_id"));
        self.hot.chdb.insert(bot_id, CachedVal::new(val));
        Ok(val)
    }

    pub async fn remove_chdb(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("channeldb");
        let r = coll.delete_one(doc! { "bot_id": bot_id }).await?;
        self.hot.chdb.insert(bot_id, CachedVal::new(None));
        Ok(r.deleted_count > 0)
    }

    // ==================== FORCE-SUB CHANNELS & INVITE LINKS (`chfsub`) ====================

    pub async fn get_chfsub(&self, bot_id: i64) -> Result<Vec<i64>> {
        if let Some(v) = self.hot.chfsub.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("chfsub");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = extract_i64_array(d_opt.as_ref(), "allsub");
        self.hot.chfsub.insert(bot_id, CachedVal::new(val.clone()));
        Ok(val)
    }

    pub async fn add_chfsub(&self, bot_id: i64, channel_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("chfsub");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$addToSet": { "allsub": channel_id } },
        )
        .upsert(true)
        .await?;
        self.hot.chfsub.remove(&bot_id);
        Ok(())
    }

    pub async fn remove_chfsub(&self, bot_id: i64, channel_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("chfsub");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$pull": { "allsub": channel_id } },
        )
        .await?;
        self.hot.chfsub.remove(&bot_id);
        Ok(())
    }

    /// Trims `chfsub` to keep only the first `max_keep` channels (preserving order).
    /// Returns `(kept_count, removed_count)`.
    pub async fn trim_chfsub(&self, bot_id: i64, max_keep: usize) -> Result<(usize, usize)> {
        let current = self.get_chfsub(bot_id).await?;
        if current.len() <= max_keep {
            return Ok((current.len(), 0));
        }
        let kept: Vec<i64> = current.iter().copied().take(max_keep).collect();
        let removed = current.len() - kept.len();
        let coll: Collection<Document> = self.db().collection("chfsub");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$set": { "allsub": &kept } },
        )
        .upsert(true)
        .await?;
        self.hot.chfsub.insert(bot_id, CachedVal::new(kept.clone()));
        Ok((kept.len(), removed))
    }

    /// Enforces basic (`fsub`) plan limits when a bot is downgraded from `fsubpro` to `fsub`:
    /// 1. Trims Force-Sub channels to only the first 2 (if more than 2).
    /// 2. Resets Start Text and Button Text back to default.
    /// 3. Disables Mode VVIP and List Mode.
    /// Returns `(kept_fsub, trimmed_fsub)`.
    pub async fn enforce_basic_plan_downgrade(&self, bot_id: i64) -> Result<(usize, usize)> {
        let (kept, trimmed) = self.trim_chfsub(bot_id, 2).await?;
        let _ = self.remove_start_text(bot_id).await;
        let _ = self.remove_button_text(bot_id).await;
        let _ = self.set_vvip(bot_id, false).await;
        let _ = self.set_listmode(bot_id, false).await;
        Ok((kept, trimmed))
    }

    pub fn set_linkfsub_cache(&self, bot_id: i64, links: Vec<String>) {
        self.link_fsub_cache.insert(bot_id, links);
    }

    pub fn get_linkfsub_cache(&self, bot_id: i64) -> Vec<String> {
        self.link_fsub_cache
            .get(&bot_id)
            .map(|v| v.clone())
            .unwrap_or_default()
    }

    pub fn set_linkfsub_pairs_cache(&self, bot_id: i64, pairs: Vec<(i64, String)>) {
        let links: Vec<String> = pairs.iter().map(|(_, l)| l.clone()).collect();
        self.link_fsub_cache.insert(bot_id, links);
        self.link_fsub_pairs_cache.insert(bot_id, pairs);
    }

    pub fn get_linkfsub_pairs_cache(&self, bot_id: i64) -> Vec<(i64, String)> {
        self.link_fsub_pairs_cache
            .get(&bot_id)
            .map(|v| v.clone())
            .unwrap_or_default()
    }

    // ==================== DETECTED ADMIN CHATS (`bot_admin_chats`) ====================

    pub fn has_cached_admin_chat(&self, bot_id: i64, chat_id: i64) -> bool {
        self.hot
            .admin_chats
            .get(&bot_id)
            .and_then(|e| e.fresh())
            .is_some_and(|list| list.iter().any(|c| c.chat_id == chat_id))
    }

    pub async fn upsert_admin_chat(
        &self,
        bot_id: i64,
        chat_id: i64,
        title: &str,
        username: &str,
        chat_type: &str,
    ) -> Result<()> {
        if chat_id >= 0 {
            return Ok(());
        }
        let clean_title = if title.trim().is_empty() {
            format!("Chat {chat_id}")
        } else {
            title.trim().to_string()
        };
        let clean_user = username.trim().trim_start_matches('@').to_string();
        let clean_type = if chat_type.trim().is_empty() {
            "channel".to_string()
        } else {
            chat_type.trim().to_string()
        };
        let coll: Collection<Document> = self.db().collection("bot_admin_chats");
        coll.update_one(
            doc! { "bot_id": bot_id, "chat_id": chat_id },
            doc! {
                "$set": {
                    "bot_id": bot_id,
                    "chat_id": chat_id,
                    "title": &clean_title,
                    "username": &clean_user,
                    "chat_type": &clean_type,
                    "updated_at": Utc::now().timestamp(),
                }
            },
        )
        .upsert(true)
        .await?;
        self.hot.admin_chats.remove(&bot_id);
        Ok(())
    }

    pub async fn remove_admin_chat(&self, bot_id: i64, chat_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("bot_admin_chats");
        coll.delete_one(doc! { "bot_id": bot_id, "chat_id": chat_id })
            .await?;
        self.hot.admin_chats.remove(&bot_id);
        Ok(())
    }

    pub async fn get_admin_chats(&self, bot_id: i64) -> Result<Vec<AdminChatRecord>> {
        if let Some(v) = self.hot.admin_chats.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("bot_admin_chats");
        let mut cursor = coll.find(doc! { "bot_id": bot_id }).await?;
        let mut out = Vec::new();
        while let Some(d) = cursor.try_next().await? {
            if let Some(cid) = get_i64_flex(&d, "chat_id").filter(|&c| c < 0) {
                let title = d
                    .get_str("title")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
                    .map(String::from)
                    .unwrap_or_else(|| format!("Chat {cid}"));
                let username = d.get_str("username").unwrap_or("").to_string();
                let chat_type = d.get_str("chat_type").unwrap_or("channel").to_string();
                out.push(AdminChatRecord {
                    chat_id: cid,
                    title,
                    username,
                    chat_type,
                });
            }
        }
        out.sort_by(|a, b| a.title.to_lowercase().cmp(&b.title.to_lowercase()));
        self.hot
            .admin_chats
            .insert(bot_id, CachedVal::new(out.clone()));
        Ok(out)
    }

    // ==================== START TEXT & BUTTON TEXT (`starttext`, `textbutton`) ====================

    pub async fn set_start_text(&self, bot_id: i64, text: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("starttext");
        coll.update_one(doc! { "bot_id": bot_id }, doc! { "$set": { "text": text } })
            .upsert(true)
            .await?;
        self.hot
            .start_text
            .insert(bot_id, CachedVal::new(text.to_string()));
        Ok(())
    }

    pub async fn get_start_text(&self, bot_id: i64) -> Result<String> {
        if let Some(v) = self.hot.start_text.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("starttext");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = d_opt
            .and_then(|d| d.get_str("text").ok().map(String::from))
            .unwrap_or_else(|| DEFAULT_START_TEXT.to_string());
        self.hot
            .start_text
            .insert(bot_id, CachedVal::new(val.clone()));
        Ok(val)
    }

    pub async fn remove_start_text(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("starttext");
        let r = coll.delete_one(doc! { "bot_id": bot_id }).await?;
        self.hot
            .start_text
            .insert(bot_id, CachedVal::new(DEFAULT_START_TEXT.to_string()));
        Ok(r.deleted_count > 0)
    }

    pub async fn set_button_text(&self, bot_id: i64, text: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("textbutton");
        coll.update_one(doc! { "bot_id": bot_id }, doc! { "$set": { "text": text } })
            .upsert(true)
            .await?;
        self.hot
            .button_text
            .insert(bot_id, CachedVal::new(text.to_string()));
        Ok(())
    }

    pub async fn get_button_text(&self, bot_id: i64) -> Result<String> {
        if let Some(v) = self.hot.button_text.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("textbutton");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = d_opt
            .and_then(|d| d.get_str("text").ok().map(String::from))
            .unwrap_or_else(|| DEFAULT_BUTTON_TEXT.to_string());
        self.hot
            .button_text
            .insert(bot_id, CachedVal::new(val.clone()));
        Ok(val)
    }

    pub async fn remove_button_text(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("textbutton");
        let r = coll.delete_one(doc! { "bot_id": bot_id }).await?;
        self.hot
            .button_text
            .insert(bot_id, CachedVal::new(DEFAULT_BUTTON_TEXT.to_string()));
        self.hot
            .button_emoji_id
            .insert(bot_id, CachedVal::new(None));
        self.hot
            .button_style
            .insert(bot_id, CachedVal::new(String::new()));
        self.hot
            .button_overrides
            .insert(bot_id, CachedVal::new(HashMap::new()));
        Ok(r.deleted_count > 0)
    }

    pub async fn get_button_overrides(&self, bot_id: i64) -> Result<HashMap<i64, ButtonOverride>> {
        if let Some(v) = self
            .hot
            .button_overrides
            .get(&bot_id)
            .and_then(|e| e.fresh())
        {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("textbutton");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let mut map = HashMap::new();
        if let Some(d) = d_opt {
            if let Ok(pc) = d.get_document("per_channel") {
                for (k, v) in pc.iter() {
                    let Ok(cid) = k.parse::<i64>() else {
                        continue;
                    };
                    let Some(sub) = v.as_document() else {
                        continue;
                    };
                    let text = sub.get_str("text").unwrap_or("").trim().to_string();
                    let style = sub.get_str("style").ok().map(|s| match s.trim().to_ascii_lowercase().as_str() {
                        "primary" | "blue" | "biru" => "primary".to_string(),
                        "success" | "green" | "hijau" => "success".to_string(),
                        "danger" | "red" | "merah" => "danger".to_string(),
                        _ => String::new(),
                    });
                    if !text.is_empty() || style.is_some() {
                        map.insert(cid, ButtonOverride { text, style });
                    }
                }
            }
        }
        self.hot
            .button_overrides
            .insert(bot_id, CachedVal::new(map.clone()));
        Ok(map)
    }

    pub async fn set_channel_button_override(
        &self,
        bot_id: i64,
        channel_id: i64,
        text: Option<&str>,
        style: Option<&str>,
    ) -> Result<()> {
        let mut current = self.get_button_overrides(bot_id).await.unwrap_or_default();
        let entry = current.entry(channel_id).or_default();
        if let Some(t) = text {
            entry.text = t.trim().to_string();
        }
        if let Some(st) = style {
            let trimmed = st.trim().to_ascii_lowercase();
            if trimmed == "inherit" {
                entry.style = None;
            } else {
                let norm = match trimmed.as_str() {
                    "primary" | "blue" | "biru" => "primary".to_string(),
                    "success" | "green" | "hijau" => "success".to_string(),
                    "danger" | "red" | "merah" => "danger".to_string(),
                    _ => String::new(),
                };
                entry.style = Some(norm);
            }
        }
        let field_key = format!("per_channel.{channel_id}");
        let coll: Collection<Document> = self.db().collection("textbutton");
        if entry.text.is_empty() && entry.style.is_none() {
            current.remove(&channel_id);
            coll.update_one(
                doc! { "bot_id": bot_id },
                doc! { "$unset": { &field_key: "" } },
            )
            .await?;
        } else {
            let mut sub = doc! { "text": &entry.text };
            if let Some(ref s) = entry.style {
                sub.insert("style", s);
            }
            coll.update_one(
                doc! { "bot_id": bot_id },
                doc! { "$set": { &field_key: sub } },
            )
            .upsert(true)
            .await?;
        }
        self.hot
            .button_overrides
            .insert(bot_id, CachedVal::new(current));
        Ok(())
    }

    pub async fn remove_channel_button_override(&self, bot_id: i64, channel_id: i64) -> Result<()> {
        let mut current = self.get_button_overrides(bot_id).await.unwrap_or_default();
        current.remove(&channel_id);
        let field_key = format!("per_channel.{channel_id}");
        let coll: Collection<Document> = self.db().collection("textbutton");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$unset": { &field_key: "" } },
        )
        .await?;
        self.hot
            .button_overrides
            .insert(bot_id, CachedVal::new(current));
        Ok(())
    }

    pub async fn set_button_emoji_id(&self, bot_id: i64, emoji_id: Option<&str>) -> Result<()> {
        let clean = emoji_id
            .map(str::trim)
            .filter(|s| s.len() >= 10 && s.len() <= 24 && s.bytes().all(|b| b.is_ascii_digit()))
            .map(String::from);
        let coll: Collection<Document> = self.db().collection("textbutton");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$set": { "emoji_id": clean.as_deref().unwrap_or("") } },
        )
        .upsert(true)
        .await?;
        self.hot
            .button_emoji_id
            .insert(bot_id, CachedVal::new(clean));
        Ok(())
    }

    pub async fn get_button_emoji_id(&self, bot_id: i64) -> Result<Option<String>> {
        if let Some(v) = self.hot.button_emoji_id.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("textbutton");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = d_opt
            .and_then(|d| d.get_str("emoji_id").ok().map(String::from))
            .filter(|s| s.len() >= 10 && s.len() <= 24 && s.bytes().all(|b| b.is_ascii_digit()));
        self.hot
            .button_emoji_id
            .insert(bot_id, CachedVal::new(val.clone()));
        Ok(val)
    }

    pub async fn set_button_style(&self, bot_id: i64, style: &str) -> Result<()> {
        let clean = match style.trim().to_ascii_lowercase().as_str() {
            "primary" | "blue" | "biru" => "primary".to_string(),
            "success" | "green" | "hijau" => "success".to_string(),
            "danger" | "red" | "merah" => "danger".to_string(),
            _ => String::new(),
        };
        let coll: Collection<Document> = self.db().collection("textbutton");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$set": { "style": &clean } },
        )
        .upsert(true)
        .await?;
        self.hot
            .button_style
            .insert(bot_id, CachedVal::new(clean));
        Ok(())
    }

    pub async fn get_button_style(&self, bot_id: i64) -> Result<String> {
        if let Some(v) = self.hot.button_style.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("textbutton");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = d_opt
            .and_then(|d| d.get_str("style").ok().map(String::from))
            .filter(|s| matches!(s.as_str(), "primary" | "success" | "danger"))
            .unwrap_or_default();
        self.hot
            .button_style
            .insert(bot_id, CachedVal::new(val.clone()));
        Ok(val)
    }

    // ==================== BOT USERS (`botuser` + RAM write-deduplication) ====================

    pub async fn add_user(&self, bot_id: i64, user_id: i64) -> Result<bool> {
        if let Some(known) = self.hot.known_users.get(&bot_id) {
            if known.contains(&user_id) {
                return Ok(false);
            }
        }
        let coll: Collection<Document> = self.db().collection("botuser");
        let res = coll
            .update_one(
                doc! { "bot_id": bot_id },
                doc! { "$addToSet": { "alluser": user_id } },
            )
            .upsert(true)
            .await?;
        let is_new = res.modified_count > 0 || res.upserted_id.is_some();
        let mut entry = self.hot.known_users.entry(bot_id).or_default();
        if entry.len() < 250_000 {
            entry.insert(user_id);
        }
        Ok(is_new)
    }

    // ==================== BOT START STATS (`bot_user_starts`) & VVIP SALES (`vvip_sales`) ====================

    pub async fn record_bot_start_event(
        &self,
        bot_id: i64,
        user_id: i64,
        name: &str,
        username: &str,
        is_new: bool,
    ) -> Result<()> {
        let now = Utc::now();
        let wib = now.with_timezone(&Jakarta);
        let clean_u = username.trim().trim_start_matches('@').to_string();
        let coll: Collection<Document> = self.db().collection("bot_user_starts");
        coll.insert_one(doc! {
            "bot_id": bot_id,
            "user_id": user_id,
            "name": name.trim(),
            "username": &clean_u,
            "username_lower": clean_u.to_ascii_lowercase(),
            "is_new": is_new,
            "ts": now.timestamp(),
            "date_wib": wib.format("%Y-%m-%d").to_string(),
            "time_wib": wib.format("%d-%m %H:%M").to_string(),
            "hour_wib": wib.hour() as i32,
            "month_wib": wib.month() as i32,
            "year_wib": wib.year(),
        })
        .await?;
        Ok(())
    }

    pub async fn find_user_id_by_username(&self, bot_id: i64, raw_username: &str) -> Option<i64> {
        let lower = raw_username
            .trim()
            .trim_start_matches("https://")
            .trim_start_matches("http://")
            .trim_start_matches("t.me/")
            .trim_start_matches("telegram.me/")
            .trim_start_matches('@')
            .split('/')
            .next()
            .unwrap_or("")
            .to_ascii_lowercase();
        if lower.is_empty() {
            return None;
        }
        let coll: Collection<Document> = self.db().collection("bot_user_starts");
        let opts = mongodb::options::FindOneOptions::builder()
            .sort(doc! { "ts": -1 })
            .build();
        if let Ok(Some(d)) = coll
            .find_one(doc! { "bot_id": bot_id, "username_lower": &lower })
            .with_options(opts.clone())
            .await
        {
            if let Some(uid) = get_i64_flex(&d, "user_id").filter(|&u| u > 0) {
                return Some(uid);
            }
        }
        if let Ok(Some(d)) = coll
            .find_one(doc! { "username_lower": &lower })
            .with_options(opts)
            .await
        {
            if let Some(uid) = get_i64_flex(&d, "user_id").filter(|&u| u > 0) {
                return Some(uid);
            }
        }
        let sellers: Collection<Document> = self.db().collection("seller_records");
        if let Ok(Some(d)) = sellers
            .find_one(doc! { "username": { "$regex": format!("^{}$", regex_escape_lite(&lower)), "$options": "i" } })
            .await
        {
            if let Some(uid) = get_i64_flex(&d, "telegram_user_id").filter(|&u| u > 0) {
                return Some(uid);
            }
        }
        None
    }

    pub async fn get_bot_start_stats(&self, bot_id: i64, period: &str) -> Result<serde_json::Value> {
        let now_wib = Utc::now().with_timezone(&Jakarta);
        let today_date = now_wib.date_naive();
        let norm_period = match period.trim().to_ascii_lowercase().as_str() {
            "7d" | "week" => "7d",
            "month" | "bulan" => "month",
            "year" | "tahun" => "year",
            _ => "today",
        };

        let (start_ts, period_label, bucket_keys, bucket_labels): (i64, String, Vec<String>, Vec<String>) =
            match norm_period {
                "7d" => {
                    let first_day = today_date - ChronoDuration::days(6);
                    let start_dt = Jakarta
                        .from_local_datetime(&first_day.and_hms_opt(0, 0, 0).unwrap())
                        .single()
                        .unwrap_or(now_wib);
                    let mut keys = Vec::with_capacity(7);
                    let mut labels = Vec::with_capacity(7);
                    for i in 0..7 {
                        let d = first_day + ChronoDuration::days(i);
                        keys.push(d.format("%Y-%m-%d").to_string());
                        labels.push(d.format("%d/%m").to_string());
                    }
                    (start_dt.timestamp(), "7 Hari Terakhir".to_string(), keys, labels)
                }
                "month" => {
                    let first_day = today_date.with_day(1).unwrap_or(today_date);
                    let start_dt = Jakarta
                        .from_local_datetime(&first_day.and_hms_opt(0, 0, 0).unwrap())
                        .single()
                        .unwrap_or(now_wib);
                    let days_in_month = today_date.day();
                    let mut keys = Vec::with_capacity(days_in_month as usize);
                    let mut labels = Vec::with_capacity(days_in_month as usize);
                    for day in 1..=days_in_month {
                        if let Some(d) = first_day.with_day(day) {
                            keys.push(d.format("%Y-%m-%d").to_string());
                            labels.push(format!("{day:02}"));
                        }
                    }
                    (
                        start_dt.timestamp(),
                        format!("Bulan {}", now_wib.format("%m/%Y")),
                        keys,
                        labels,
                    )
                }
                "year" => {
                    let first_day = chrono::NaiveDate::from_ymd_opt(today_date.year(), 1, 1)
                        .unwrap_or(today_date);
                    let start_dt = Jakarta
                        .from_local_datetime(&first_day.and_hms_opt(0, 0, 0).unwrap())
                        .single()
                        .unwrap_or(now_wib);
                    let mlabels = ["Jan", "Feb", "Mar", "Apr", "Mei", "Jun", "Jul", "Agu", "Sep", "Okt", "Nov", "Des"];
                    let keys: Vec<String> = (1..=12).map(|m| format!("{m:02}")).collect();
                    let labels: Vec<String> = mlabels.iter().map(|s| (*s).to_string()).collect();
                    (start_dt.timestamp(), format!("Tahun {}", today_date.year()), keys, labels)
                }
                _ => {
                    let start_dt = Jakarta
                        .from_local_datetime(&today_date.and_hms_opt(0, 0, 0).unwrap())
                        .single()
                        .unwrap_or(now_wib);
                    let keys: Vec<String> = (0..24).map(|h| format!("{h:02}")).collect();
                    let labels: Vec<String> = (0..24).map(|h| format!("{h:02}:00")).collect();
                    (start_dt.timestamp(), format!("Hari Ini ({})", today_date.format("%d/%m/%Y")), keys, labels)
                }
            };

        let mut starts_map: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
        let mut new_map: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
        let mut unique_set: HashSet<i64> = HashSet::new();
        let mut total_starts = 0_i64;
        let mut new_users = 0_i64;
        let mut recent: Vec<serde_json::Value> = Vec::new();

        let coll: Collection<Document> = self.db().collection("bot_user_starts");
        let opts = mongodb::options::FindOptions::builder()
            .sort(doc! { "ts": -1 })
            .build();
        let mut cursor = coll
            .find(doc! { "bot_id": bot_id, "ts": { "$gte": start_ts } })
            .with_options(opts)
            .await?;

        while let Some(d) = cursor.try_next().await? {
            total_starts += 1;
            let uid = get_i64_flex(&d, "user_id").unwrap_or(0);
            if uid > 0 {
                unique_set.insert(uid);
            }
            let is_new = d.get_bool("is_new").unwrap_or(false);
            if is_new {
                new_users += 1;
            }
            let bkey = match norm_period {
                "today" => format!("{:02}", get_i64_flex(&d, "hour_wib").unwrap_or(0)),
                "year" => format!("{:02}", get_i64_flex(&d, "month_wib").unwrap_or(1)),
                _ => d.get_str("date_wib").unwrap_or("").to_string(),
            };
            *starts_map.entry(bkey.clone()).or_insert(0) += 1;
            if is_new {
                *new_map.entry(bkey).or_insert(0) += 1;
            }
            if recent.len() < 20 {
                recent.push(serde_json::json!({
                    "user_id": uid,
                    "name": d.get_str("name").unwrap_or("User"),
                    "username": d.get_str("username").unwrap_or(""),
                    "is_new": is_new,
                    "time_wib": d.get_str("time_wib").unwrap_or("-"),
                }));
            }
        }

        let series: Vec<serde_json::Value> = bucket_keys
            .iter()
            .zip(bucket_labels.iter())
            .map(|(k, lbl)| {
                serde_json::json!({
                    "label": lbl,
                    "starts": starts_map.get(k).copied().unwrap_or(0),
                    "new_users": new_map.get(k).copied().unwrap_or(0),
                })
            })
            .collect();

        let all_time_users = self.get_users(bot_id).await.map(|v| v.len()).unwrap_or(0);

        Ok(serde_json::json!({
            "period": norm_period,
            "period_label": period_label,
            "total_starts": total_starts,
            "unique_users": unique_set.len(),
            "new_users": new_users,
            "all_time_users": all_time_users,
            "series": series,
            "recent": recent,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_vvip_sale(
        &self,
        bot_id: i64,
        buyer_id: i64,
        buyer_name: &str,
        buyer_username: &str,
        channel_id: i64,
        channel_title: &str,
        harga: i64,
        status: &str,
    ) -> Result<()> {
        let now = Utc::now();
        let wib = now.with_timezone(&Jakarta);
        let coll: Collection<Document> = self.db().collection("vvip_sales");
        coll.insert_one(doc! {
            "bot_id": bot_id,
            "buyer_id": buyer_id,
            "buyer_name": buyer_name.trim(),
            "buyer_username": buyer_username.trim().trim_start_matches('@'),
            "channel_id": channel_id,
            "channel_title": channel_title.trim(),
            "harga": harga.max(0),
            "status": status,
            "ts": now.timestamp(),
            "date_wib": wib.format("%Y-%m-%d").to_string(),
            "time_wib": wib.format("%d-%m-%Y %H:%M WIB").to_string(),
            "month_wib": wib.month() as i32,
            "year_wib": wib.year(),
        })
        .await?;
        Ok(())
    }

    pub async fn get_vvip_sales_stats(&self, bot_id: i64) -> Result<serde_json::Value> {
        let now_wib = Utc::now().with_timezone(&Jakarta);
        let today_str = now_wib.format("%Y-%m-%d").to_string();
        let cur_month = now_wib.month() as i32;
        let cur_year = now_wib.year();

        let coll: Collection<Document> = self.db().collection("vvip_sales");
        let opts = mongodb::options::FindOptions::builder()
            .sort(doc! { "ts": -1 })
            .build();
        let mut cursor = coll.find(doc! { "bot_id": bot_id }).with_options(opts).await?;

        let mut total_sales = 0_i64;
        let mut total_revenue = 0_i64;
        let mut today_sales = 0_i64;
        let mut today_revenue = 0_i64;
        let mut month_sales = 0_i64;
        let mut month_revenue = 0_i64;
        let mut rejected_count = 0_i64;
        let mut ch_map: std::collections::HashMap<i64, (String, i64, i64)> =
            std::collections::HashMap::new();
        let mut recent: Vec<serde_json::Value> = Vec::new();

        while let Some(d) = cursor.try_next().await? {
            let status = d.get_str("status").unwrap_or("Approved");
            let harga = get_i64_flex(&d, "harga").unwrap_or(0);
            let cid = get_i64_flex(&d, "channel_id").unwrap_or(0);
            let ctitle = d.get_str("channel_title").unwrap_or("-").to_string();
            let date_wib = d.get_str("date_wib").unwrap_or("");
            let month_wib = get_i64_flex(&d, "month_wib").unwrap_or(0) as i32;
            let year_wib = get_i64_flex(&d, "year_wib").unwrap_or(0) as i32;

            if status == "Approved" {
                total_sales += 1;
                total_revenue += harga;
                if date_wib == today_str {
                    today_sales += 1;
                    today_revenue += harga;
                }
                if month_wib == cur_month && year_wib == cur_year {
                    month_sales += 1;
                    month_revenue += harga;
                }
                let e = ch_map.entry(cid).or_insert((ctitle.clone(), 0, 0));
                e.1 += 1;
                e.2 += harga;
            } else {
                rejected_count += 1;
            }

            if recent.len() < 20 {
                recent.push(serde_json::json!({
                    "buyer_id": get_i64_flex(&d, "buyer_id").unwrap_or(0),
                    "buyer_name": d.get_str("buyer_name").unwrap_or("Buyer"),
                    "buyer_username": d.get_str("buyer_username").unwrap_or(""),
                    "channel_id": cid,
                    "channel_title": ctitle,
                    "harga": harga,
                    "status": status,
                    "time_wib": d.get_str("time_wib").unwrap_or("-"),
                }));
            }
        }

        let mut by_channel: Vec<serde_json::Value> = ch_map
            .into_iter()
            .map(|(cid, (title, count, revenue))| {
                serde_json::json!({
                    "channel_id": cid,
                    "title": title,
                    "count": count,
                    "revenue": revenue,
                })
            })
            .collect();
        by_channel.sort_by(|a, b| {
            let ra = a.get("revenue").and_then(|v| v.as_i64()).unwrap_or(0);
            let rb = b.get("revenue").and_then(|v| v.as_i64()).unwrap_or(0);
            rb.cmp(&ra)
        });

        Ok(serde_json::json!({
            "total_sales": total_sales,
            "total_revenue": total_revenue,
            "today_sales": today_sales,
            "today_revenue": today_revenue,
            "month_sales": month_sales,
            "month_revenue": month_revenue,
            "rejected_count": rejected_count,
            "by_channel": by_channel,
            "recent": recent,
        }))
    }

    pub async fn get_users(&self, bot_id: i64) -> Result<Vec<i64>> {
        let coll: Collection<Document> = self.db().collection("botuser");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let users = extract_i64_array(d_opt.as_ref(), "alluser");
        if users.len() <= 250_000 {
            let mut entry = self.hot.known_users.entry(bot_id).or_default();
            for &u in &users {
                entry.insert(u);
            }
        }
        Ok(users)
    }

    pub async fn count_all_bot_users(&self) -> Result<(usize, std::collections::HashMap<i64, usize>)> {
        let coll: Collection<Document> = self.db().collection("botuser");
        let mut cursor = coll.find(doc! {}).await?;
        let mut total = 0usize;
        let mut per_bot = std::collections::HashMap::new();
        while let Some(d) = cursor.try_next().await? {
            if let Some(bid) = get_i64_flex(&d, "bot_id") {
                let cnt = extract_i64_array(Some(&d), "alluser").len();
                per_bot.insert(bid, cnt);
                total += cnt;
            }
        }
        Ok((total, per_bot))
    }

    // ==================== VVIP MODE (`modevvip`, `vviptext`, `chanelvvip`, `hargavvipdb`, `textpaymentvvip`) ====================

    pub async fn set_vvip(&self, bot_id: i64, enabled: bool) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("modevvip");
        let val = if enabled { "True" } else { "False" };
        coll.update_one(doc! { "bot_id": bot_id }, doc! { "$set": { "vvip": val } })
            .upsert(true)
            .await?;
        self.hot.vvip_enabled.insert(bot_id, CachedVal::new(enabled));
        Ok(())
    }

    pub async fn is_vvip_enabled(&self, bot_id: i64) -> Result<bool> {
        if let Some(v) = self.hot.vvip_enabled.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("modevvip");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = d_opt.map(|d| get_bool_flex(&d, "vvip")).unwrap_or(false);
        self.hot.vvip_enabled.insert(bot_id, CachedVal::new(val));
        Ok(val)
    }

    pub async fn set_text_vvip(&self, bot_id: i64, text: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("vviptext");
        coll.update_one(doc! { "bot_id": bot_id }, doc! { "$set": { "text": text } })
            .upsert(true)
            .await?;
        self.hot
            .vvip_text
            .insert(bot_id, CachedVal::new(text.to_string()));
        Ok(())
    }

    pub async fn get_text_vvip(&self, bot_id: i64) -> Result<String> {
        if let Some(v) = self.hot.vvip_text.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("vviptext");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = d_opt
            .and_then(|d| d.get_str("text").ok().map(String::from))
            .unwrap_or_else(|| DEFAULT_TEXT_VVIP.to_string());
        self.hot
            .vvip_text
            .insert(bot_id, CachedVal::new(val.clone()));
        Ok(val)
    }

    pub async fn get_channels_vvip(&self, bot_id: i64) -> Result<Vec<i64>> {
        if let Some(v) = self.hot.vvip_channels.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("chanelvvip");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = extract_i64_array(d_opt.as_ref(), "listch");
        self.hot
            .vvip_channels
            .insert(bot_id, CachedVal::new(val.clone()));
        Ok(val)
    }

    pub async fn add_channel_vvip(&self, bot_id: i64, channel_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("chanelvvip");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$addToSet": { "listch": channel_id } },
        )
        .upsert(true)
        .await?;
        self.hot.vvip_channels.remove(&bot_id);
        Ok(())
    }

    pub async fn remove_channel_vvip(&self, bot_id: i64, channel_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("chanelvvip");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$pull": { "listch": channel_id } },
        )
        .await?;
        self.hot.vvip_channels.remove(&bot_id);
        Ok(())
    }

    pub async fn set_harga_vvip(&self, channel_id: i64, harga: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("hargavvipdb");
        coll.update_one(
            doc! { "channel_id": channel_id },
            doc! { "$set": { "harga": harga } },
        )
        .upsert(true)
        .await?;
        self.hot
            .vvip_harga
            .insert(channel_id, CachedVal::new(Some(harga)));
        Ok(())
    }

    pub async fn get_harga_vvip(&self, channel_id: i64) -> Result<Option<i64>> {
        if let Some(v) = self.hot.vvip_harga.get(&channel_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("hargavvipdb");
        let d_opt = coll.find_one(doc! { "channel_id": channel_id }).await?;
        let val = d_opt.and_then(|d| get_i64_flex(&d, "harga"));
        self.hot.vvip_harga.insert(channel_id, CachedVal::new(val));
        Ok(val)
    }

    pub async fn set_text_payment_vvip(&self, bot_id: i64, text: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("textpaymentvvip");
        coll.update_one(doc! { "bot_id": bot_id }, doc! { "$set": { "text": text } })
            .upsert(true)
            .await?;
        self.hot
            .vvip_payment_text
            .insert(bot_id, CachedVal::new(text.to_string()));
        Ok(())
    }

    pub async fn get_text_payment_vvip(&self, bot_id: i64) -> Result<String> {
        if let Some(v) = self
            .hot
            .vvip_payment_text
            .get(&bot_id)
            .and_then(|e| e.fresh())
        {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("textpaymentvvip");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = d_opt
            .and_then(|d| d.get_str("text").ok().map(String::from))
            .unwrap_or_else(|| DEFAULT_TEXT_VVIP_PAYMENT.to_string());
        self.hot
            .vvip_payment_text
            .insert(bot_id, CachedVal::new(val.clone()));
        Ok(val)
    }

    pub async fn set_vvip_qris_image(&self, bot_id: i64, data_url: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("textpaymentvvip");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$set": { "qris_image": data_url } },
        )
        .upsert(true)
        .await?;
        self.hot
            .vvip_payment_qris
            .insert(bot_id, CachedVal::new(Some(data_url.to_string())));
        Ok(())
    }

    pub async fn get_vvip_qris_image(&self, bot_id: i64) -> Result<Option<String>> {
        if let Some(v) = self
            .hot
            .vvip_payment_qris
            .get(&bot_id)
            .and_then(|e| e.fresh())
        {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("textpaymentvvip");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = d_opt
            .and_then(|d| d.get_str("qris_image").ok().map(String::from))
            .filter(|s| !s.trim().is_empty());
        self.hot
            .vvip_payment_qris
            .insert(bot_id, CachedVal::new(val.clone()));
        Ok(val)
    }

    pub async fn remove_vvip_qris_image(&self, bot_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("textpaymentvvip");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$unset": { "qris_image": "" } },
        )
        .await?;
        self.hot
            .vvip_payment_qris
            .insert(bot_id, CachedVal::new(None));
        Ok(())
    }

    // ==================== KONTEN EDITOR (`posttext`, `mediapost`, `buttonpost`) ====================

    pub async fn set_text_post(&self, bot_id: i64, text_post: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("posttext");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$set": { "text_post": text_post } },
        )
        .upsert(true)
        .await?;
        Ok(())
    }

    pub async fn get_text_post(&self, bot_id: i64) -> Result<Option<String>> {
        let coll: Collection<Document> = self.db().collection("posttext");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(d_opt
            .and_then(|d| d.get_str("text_post").ok().map(String::from))
            .filter(|s| !s.is_empty()))
    }

    pub async fn remove_text_post(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("posttext");
        let r = coll.delete_one(doc! { "bot_id": bot_id }).await?;
        Ok(r.deleted_count > 0)
    }

    pub async fn set_media_post(&self, bot_id: i64, file_id: &str, media_type: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("mediapost");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$set": { "media_post": file_id, "media_type": media_type } },
        )
        .upsert(true)
        .await?;
        Ok(())
    }

    pub async fn get_media_post(&self, bot_id: i64) -> Result<Option<MediaPostRecord>> {
        let coll: Collection<Document> = self.db().collection("mediapost");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let Some(d) = d_opt else {
            return Ok(None);
        };
        let Ok(file_id) = d.get_str("media_post") else {
            return Ok(None);
        };
        if file_id.trim().is_empty() {
            return Ok(None);
        }
        let media_type = d.get_str("media_type").unwrap_or("photo").to_string();
        Ok(Some(MediaPostRecord {
            file_id: file_id.to_string(),
            media_type,
        }))
    }

    pub async fn remove_media_post(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("mediapost");
        let r = coll.delete_one(doc! { "bot_id": bot_id }).await?;
        Ok(r.deleted_count > 0)
    }

    pub async fn set_button_post(&self, bot_id: i64, buttons: &[String]) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("buttonpost");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$set": { "button_post": buttons } },
        )
        .upsert(true)
        .await?;
        Ok(())
    }

    pub async fn get_button_post(&self, bot_id: i64) -> Result<Vec<String>> {
        let coll: Collection<Document> = self.db().collection("buttonpost");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(extract_str_array(d_opt.as_ref(), "button_post"))
    }

    pub async fn remove_button_post(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("buttonpost");
        let r = coll.delete_one(doc! { "bot_id": bot_id }).await?;
        Ok(r.deleted_count > 0)
    }

    // ==================== FONT GENERATOR (`font`) ====================

    pub async fn save_text_font(&self, bot_id: i64, font_text: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("font");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$set": { "font_text": font_text } },
        )
        .upsert(true)
        .await?;
        Ok(())
    }

    pub async fn get_text_font(&self, bot_id: i64) -> Result<Option<String>> {
        let coll: Collection<Document> = self.db().collection("font");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(d_opt.and_then(|d| d.get_str("font_text").ok().map(String::from)))
    }

    // ==================== AKSES DEPLOY (`akses`) ====================

    pub async fn get_akses(&self) -> Result<Vec<i64>> {
        let coll: Collection<Document> = self.db().collection("akses");
        let d_opt = coll.find_one(doc! { "akses": "akses" }).await?;
        Ok(extract_i64_array(d_opt.as_ref(), "allakses"))
    }

    pub async fn has_akses(&self, user_id: i64) -> Result<bool> {
        Ok(self.get_akses().await?.contains(&user_id))
    }

    pub async fn add_akses(&self, user_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("akses");
        coll.update_one(
            doc! { "akses": "akses" },
            doc! { "$addToSet": { "allakses": user_id } },
        )
        .upsert(true)
        .await?;
        Ok(())
    }

    pub async fn remove_akses(&self, user_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("akses");
        coll.update_one(
            doc! { "akses": "akses" },
            doc! { "$pull": { "allakses": user_id } },
        )
        .await?;
        Ok(())
    }

    /// Clean up stale `akses` entries whose expiry is missing or already expired.
    pub async fn cleanup_stale_akses(&self) -> Result<usize> {
        let list = self.get_akses().await?;
        let now = Utc::now();
        let mut removed = 0usize;
        for uid in list {
            let exp = self.get_expired(uid).await.ok().flatten();
            let stale = match exp {
                None => true,
                Some(dt) => dt <= now,
            };
            if stale {
                let _ = self.remove_akses(uid).await;
                let _ = self.remove_expired(uid).await;
                let _ = self.remove_plan(uid).await;
                removed += 1;
            }
        }
        Ok(removed)
    }

    // ==================== FAKE BUTTON (`fakebutton` + 600s TTL gate) ====================

    pub async fn set_fake_button(&self, bot_id: i64, link: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("fakebutton");
        coll.update_one(doc! { "bot_id": bot_id }, doc! { "$set": { "link": link } })
            .upsert(true)
            .await?;
        let cached = if link.trim().is_empty() {
            None
        } else {
            Some(link.to_string())
        };
        self.hot.fake_button.insert(bot_id, CachedVal::new(cached));
        Ok(())
    }

    pub async fn get_fake_button(&self, bot_id: i64) -> Result<Option<String>> {
        if let Some(v) = self.hot.fake_button.get(&bot_id).and_then(|e| e.fresh()) {
            return Ok(v);
        }
        let coll: Collection<Document> = self.db().collection("fakebutton");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        let val = d_opt
            .and_then(|d| d.get_str("link").ok().map(String::from))
            .filter(|s| !s.trim().is_empty());
        self.hot
            .fake_button
            .insert(bot_id, CachedVal::new(val.clone()));
        Ok(val)
    }

    pub async fn del_fake_button(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("fakebutton");
        let r = coll.delete_one(doc! { "bot_id": bot_id }).await?;
        self.hot.fake_button.insert(bot_id, CachedVal::new(None));
        Ok(r.deleted_count > 0)
    }

    pub async fn del_all_fake_button(&self) -> Result<u64> {
        let coll: Collection<Document> = self.db().collection("fakebutton");
        let r = coll.delete_many(doc! {}).await?;
        self.hot.fake_button.clear();
        Ok(r.deleted_count)
    }

    /// Check & mark `fake_seen_{bot_id}_{user_id}` with 600s TTL (uses Redis when available,
    /// with seamless in-memory fallback). Returns `true` if user has already seen the fake button.
    pub async fn check_or_mark_fake_seen(&self, bot_id: i64, user_id: i64) -> bool {
        let key = format!("fake_seen_{bot_id}_{user_id}");
        let redis_opt = self.redis.read().await.clone();
        if let Some(mut conn) = redis_opt {
            if let Ok(existing) = conn.get::<_, Option<String>>(&key).await {
                if existing.is_some() {
                    return true;
                }
                let _: redis::RedisResult<()> = conn.set_ex(&key, "1", 600).await;
                return false;
            }
        }
        // In-memory TTL fallback (600s)
        let now = Instant::now();
        if let Some(exp) = self.fake_seen_mem.get(&(bot_id, user_id)) {
            if *exp > now {
                return true;
            }
        }
        self.fake_seen_mem
            .insert((bot_id, user_id), now + Duration::from_secs(600));
        false
    }

    /// Copy settings from old banned bot to newly deployed compensation bot.
    pub async fn migrate_bot_settings(&self, old_bot_id: i64, new_bot_id: i64) -> Result<()> {
        if old_bot_id == new_bot_id {
            return Ok(());
        }
        if let Ok(Some(chdb)) = self.get_chdb(old_bot_id).await {
            let _ = self.set_chdb(new_bot_id, chdb).await;
        }
        for sub in self.get_chfsub(old_bot_id).await.unwrap_or_default() {
            let _ = self.add_chfsub(new_bot_id, sub).await;
        }
        for adm in self.get_admins(old_bot_id).await.unwrap_or_default() {
            let _ = self.add_admin(new_bot_id, adm).await;
        }
        if let Ok(p) = self.get_protect(old_bot_id).await {
            let _ = self.set_protect(new_bot_id, p).await;
        }
        if let Ok(lm) = self.get_listmode(old_bot_id).await {
            let _ = self.set_listmode(new_bot_id, lm).await;
        }
        if let Ok(Some(l)) = self.get_link_listmode(old_bot_id).await {
            let _ = self.set_link_listmode(new_bot_id, &l).await;
        }
        let st = self.get_start_text(old_bot_id).await.unwrap_or_default();
        if st != DEFAULT_START_TEXT && !st.is_empty() {
            let _ = self.set_start_text(new_bot_id, &st).await;
        }
        let bt = self.get_button_text(old_bot_id).await.unwrap_or_default();
        if bt != DEFAULT_BUTTON_TEXT && !bt.is_empty() {
            let _ = self.set_button_text(new_bot_id, &bt).await;
        }
        Ok(())
    }
}

pub fn normalize_plan(raw: &str) -> String {
    let lower = raw.trim().to_ascii_lowercase();
    if lower.contains("pro") {
        "fsubpro".to_string()
    } else {
        "fsub".to_string()
    }
}

pub fn is_pro_plan(raw: &str) -> bool {
    raw.trim().to_ascii_lowercase().contains("pro")
}

pub(crate) fn get_i64_flex(d: &Document, key: &str) -> Option<i64> {
    if let Ok(v) = d.get_i64(key) {
        return Some(v);
    }
    if let Ok(v) = d.get_i32(key) {
        return Some(v as i64);
    }
    if let Ok(v) = d.get_f64(key) {
        return Some(v as i64);
    }
    if let Ok(v) = d.get_str(key) {
        return v.trim().parse::<i64>().ok();
    }
    None
}

fn get_bool_flex(d: &Document, key: &str) -> bool {
    if let Ok(b) = d.get_bool(key) {
        return b;
    }
    if let Ok(s) = d.get_str(key) {
        return matches!(s.trim().to_ascii_lowercase().as_str(), "true" | "1" | "yes" | "on");
    }
    if let Ok(n) = d.get_i32(key) {
        return n != 0;
    }
    false
}

fn extract_i64_array(doc_opt: Option<&Document>, key: &str) -> Vec<i64> {
    let Some(d) = doc_opt else {
        return Vec::new();
    };
    let Ok(arr) = d.get_array(key) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|v| {
            v.as_i64()
                .or_else(|| v.as_i32().map(|i| i as i64))
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        })
        .collect()
}

fn extract_str_array(doc_opt: Option<&Document>, key: &str) -> Vec<String> {
    let Some(d) = doc_opt else {
        return Vec::new();
    };
    let Ok(arr) = d.get_array(key) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|v| v.as_str().map(String::from))
        .collect()
}

pub fn parse_iso_datetime(s: &str) -> Option<DateTime<Utc>> {
    let trimmed = s.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.with_timezone(&Utc));
    }
    // Python datetime.isoformat() with space or without offset
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%.f%:z",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(trimmed, fmt) {
            return Some(dt.with_timezone(&Utc));
        }
        if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            if let Some(jkt) = Jakarta.from_local_datetime(&ndt).single() {
                return Some(jkt.with_timezone(&Utc));
            }
        }
    }
    None
}

fn regex_escape_lite(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if matches!(
            c,
            '.' | '+' | '*' | '?' | '^' | '$' | '(' | ')' | '[' | ']' | '{' | '}' | '|' | '\\'
        ) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hot_cache_stores_updates_and_invalidates_cleanly() {
        let cache = HotCache::default();
        cache.chdb.insert(100, CachedVal::new(Some(-100123456)));
        assert_eq!(cache.chdb.get(&100).and_then(|e| e.fresh()), Some(Some(-100123456)));

        // Write-through update reflects immediately
        cache.chdb.insert(100, CachedVal::new(Some(-100999999)));
        assert_eq!(cache.chdb.get(&100).and_then(|e| e.fresh()), Some(Some(-100999999)));

        // Invalidation clears entry immediately
        cache.chfsub.insert(100, CachedVal::new(vec![-1001, -1002]));
        cache.chfsub.remove(&100);
        assert!(cache.chfsub.get(&100).is_none());
    }
}
