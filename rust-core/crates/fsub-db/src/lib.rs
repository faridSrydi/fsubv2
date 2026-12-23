pub mod models;
pub mod sales_db;

pub use models::*;

use anyhow::{Context, Result};
use bson::{doc, Document};
use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Asia::Jakarta;
use dashmap::DashMap;
use futures::TryStreamExt;
use mongodb::{Client as MongoClient, Collection, Database};
use redis::aio::ConnectionManager as RedisConn;
use redis::AsyncCommands;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{info, warn};

/// Unified MongoDB + Redis + In-Memory Cache layer for Fsub v2.
/// 100% schema-compatible with `fsubbeta-main` (`mongodb.fsub` collections)
/// plus the full Seller Sales & Settlement ledger.
#[derive(Clone)]
pub struct AppDatabase {
    mongo: MongoClient,
    db_name: String,
    redis: Arc<RwLock<Option<RedisConn>>>,
    /// In-memory cache of `linkchfsub_{bot_id}` (replaces Redis-only storage in v1!)
    link_fsub_cache: Arc<DashMap<i64, Vec<String>>>,
    /// Fallback in-memory TTL store for `fake_seen_{bot_id}_{user_id}` when Redis is unavailable
    fake_seen_mem: Arc<DashMap<(i64, i64), Instant>>,
    /// Short-lived in-memory cache of `expired.users` (`bot_id -> (Option<DateTime<Utc>>, cached_at)`)
    /// so every child bot update checks expiry in O(1) without hitting MongoDB, and invalidates instantly on extend!
    expired_cache: Arc<DashMap<i64, (Option<DateTime<Utc>>, Instant)>>,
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
            fake_seen_mem: Arc::new(DashMap::new()),
            expired_cache: Arc::new(DashMap::new()),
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
        Ok(())
    }

    pub async fn get_runtime_webapp_url(&self) -> Option<String> {
        let coll: Collection<Document> = self.db().collection("runtime_config");
        coll.find_one(doc! { "_id": "webapp_url" })
            .await
            .ok()
            .flatten()
            .and_then(|d| d.get_str("url").ok().map(String::from))
            .filter(|s| !s.trim().is_empty())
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
        Ok(r.deleted_count > 0)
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
    /// Cache TTL is 30s and is updated immediately whenever `add_expired` / `remove_expired` runs.
    pub async fn is_bot_expired(&self, bot_id: i64) -> bool {
        if let Some(entry) = self.expired_cache.get(&bot_id) {
            if entry.1.elapsed() < Duration::from_secs(30) {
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
        coll.update_one(doc! { "bot_id": id }, doc! { "$set": { "plan": norm } })
            .upsert(true)
            .await?;
        Ok(())
    }

    pub async fn get_plan(&self, id: i64) -> Result<String> {
        let coll: Collection<Document> = self.db().collection("plan");
        let d_opt = coll
            .find_one(doc! { "$or": [ { "bot_id": id }, { "bot_id": id.to_string() } ] })
            .await?;
        Ok(d_opt
            .and_then(|d| d.get_str("plan").ok().map(normalize_plan))
            .unwrap_or_else(|| "fsub".to_string()))
    }

    pub async fn remove_plan(&self, id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("plan");
        let r = coll
            .delete_many(doc! { "$or": [ { "bot_id": id }, { "bot_id": id.to_string() } ] })
            .await?;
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
        Ok(())
    }

    pub async fn get_protect(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("protect");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(d_opt.map(|d| get_bool_flex(&d, "protect")).unwrap_or(false))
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
        Ok(())
    }

    pub async fn get_listmode(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("listmode");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(d_opt.map(|d| get_bool_flex(&d, "value")).unwrap_or(false))
    }

    pub async fn set_link_listmode(&self, bot_id: i64, link: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("linklistmode");
        coll.update_one(doc! { "bot_id": bot_id }, doc! { "$set": { "link": link } })
            .upsert(true)
            .await?;
        Ok(())
    }

    pub async fn get_link_listmode(&self, bot_id: i64) -> Result<Option<String>> {
        let coll: Collection<Document> = self.db().collection("linklistmode");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(d_opt
            .and_then(|d| d.get_str("link").ok().map(String::from))
            .filter(|s| !s.trim().is_empty()))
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
        Ok(())
    }

    pub async fn get_owner(&self, bot_id: i64) -> Result<Option<i64>> {
        let coll: Collection<Document> = self.db().collection("owner");
        let d_opt = coll
            .find_one(doc! { "$or": [ { "bot_id": bot_id }, { "bot_id": bot_id.to_string() } ] })
            .await?;
        Ok(d_opt.and_then(|d| get_i64_flex(&d, "owner_id")))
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
        Ok(r.deleted_count > 0)
    }

    pub async fn get_admins(&self, bot_id: i64) -> Result<Vec<i64>> {
        let coll: Collection<Document> = self.db().collection("admin");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(extract_i64_array(d_opt.as_ref(), "alladmin"))
    }

    pub async fn add_admin(&self, bot_id: i64, admin_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("admin");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$addToSet": { "alladmin": admin_id } },
        )
        .upsert(true)
        .await?;
        Ok(())
    }

    pub async fn remove_admin(&self, bot_id: i64, admin_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("admin");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$pull": { "alladmin": admin_id } },
        )
        .await?;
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
        Ok(())
    }

    pub async fn get_chdb(&self, bot_id: i64) -> Result<Option<i64>> {
        let coll: Collection<Document> = self.db().collection("channeldb");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(d_opt.and_then(|d| get_i64_flex(&d, "channel_id")))
    }

    pub async fn remove_chdb(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("channeldb");
        let r = coll.delete_one(doc! { "bot_id": bot_id }).await?;
        Ok(r.deleted_count > 0)
    }

    // ==================== FORCE-SUB CHANNELS & INVITE LINKS (`chfsub`) ====================

    pub async fn get_chfsub(&self, bot_id: i64) -> Result<Vec<i64>> {
        let coll: Collection<Document> = self.db().collection("chfsub");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(extract_i64_array(d_opt.as_ref(), "allsub"))
    }

    pub async fn add_chfsub(&self, bot_id: i64, channel_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("chfsub");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$addToSet": { "allsub": channel_id } },
        )
        .upsert(true)
        .await?;
        Ok(())
    }

    pub async fn remove_chfsub(&self, bot_id: i64, channel_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("chfsub");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$pull": { "allsub": channel_id } },
        )
        .await?;
        Ok(())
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

    // ==================== START TEXT & BUTTON TEXT (`starttext`, `textbutton`) ====================

    pub async fn set_start_text(&self, bot_id: i64, text: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("starttext");
        coll.update_one(doc! { "bot_id": bot_id }, doc! { "$set": { "text": text } })
            .upsert(true)
            .await?;
        Ok(())
    }

    pub async fn get_start_text(&self, bot_id: i64) -> Result<String> {
        let coll: Collection<Document> = self.db().collection("starttext");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(d_opt
            .and_then(|d| d.get_str("text").ok().map(String::from))
            .unwrap_or_else(|| DEFAULT_START_TEXT.to_string()))
    }

    pub async fn remove_start_text(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("starttext");
        let r = coll.delete_one(doc! { "bot_id": bot_id }).await?;
        Ok(r.deleted_count > 0)
    }

    pub async fn set_button_text(&self, bot_id: i64, text: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("textbutton");
        coll.update_one(doc! { "bot_id": bot_id }, doc! { "$set": { "text": text } })
            .upsert(true)
            .await?;
        Ok(())
    }

    pub async fn get_button_text(&self, bot_id: i64) -> Result<String> {
        let coll: Collection<Document> = self.db().collection("textbutton");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(d_opt
            .and_then(|d| d.get_str("text").ok().map(String::from))
            .unwrap_or_else(|| DEFAULT_BUTTON_TEXT.to_string()))
    }

    pub async fn remove_button_text(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("textbutton");
        let r = coll.delete_one(doc! { "bot_id": bot_id }).await?;
        Ok(r.deleted_count > 0)
    }

    // ==================== BOT USERS (`botuser`) ====================

    pub async fn add_user(&self, bot_id: i64, user_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("botuser");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$addToSet": { "alluser": user_id } },
        )
        .upsert(true)
        .await?;
        Ok(())
    }

    pub async fn get_users(&self, bot_id: i64) -> Result<Vec<i64>> {
        let coll: Collection<Document> = self.db().collection("botuser");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(extract_i64_array(d_opt.as_ref(), "alluser"))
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
        Ok(())
    }

    pub async fn is_vvip_enabled(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("modevvip");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(d_opt.map(|d| get_bool_flex(&d, "vvip")).unwrap_or(false))
    }

    pub async fn set_text_vvip(&self, bot_id: i64, text: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("vviptext");
        coll.update_one(doc! { "bot_id": bot_id }, doc! { "$set": { "text": text } })
            .upsert(true)
            .await?;
        Ok(())
    }

    pub async fn get_text_vvip(&self, bot_id: i64) -> Result<String> {
        let coll: Collection<Document> = self.db().collection("vviptext");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(d_opt
            .and_then(|d| d.get_str("text").ok().map(String::from))
            .unwrap_or_else(|| DEFAULT_TEXT_VVIP.to_string()))
    }

    pub async fn get_channels_vvip(&self, bot_id: i64) -> Result<Vec<i64>> {
        let coll: Collection<Document> = self.db().collection("chanelvvip");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(extract_i64_array(d_opt.as_ref(), "listch"))
    }

    pub async fn add_channel_vvip(&self, bot_id: i64, channel_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("chanelvvip");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$addToSet": { "listch": channel_id } },
        )
        .upsert(true)
        .await?;
        Ok(())
    }

    pub async fn remove_channel_vvip(&self, bot_id: i64, channel_id: i64) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("chanelvvip");
        coll.update_one(
            doc! { "bot_id": bot_id },
            doc! { "$pull": { "listch": channel_id } },
        )
        .await?;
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
        Ok(())
    }

    pub async fn get_harga_vvip(&self, channel_id: i64) -> Result<Option<i64>> {
        let coll: Collection<Document> = self.db().collection("hargavvipdb");
        let d_opt = coll.find_one(doc! { "channel_id": channel_id }).await?;
        Ok(d_opt.and_then(|d| get_i64_flex(&d, "harga")))
    }

    pub async fn set_text_payment_vvip(&self, bot_id: i64, text: &str) -> Result<()> {
        let coll: Collection<Document> = self.db().collection("textpaymentvvip");
        coll.update_one(doc! { "bot_id": bot_id }, doc! { "$set": { "text": text } })
            .upsert(true)
            .await?;
        Ok(())
    }

    pub async fn get_text_payment_vvip(&self, bot_id: i64) -> Result<String> {
        let coll: Collection<Document> = self.db().collection("textpaymentvvip");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(d_opt
            .and_then(|d| d.get_str("text").ok().map(String::from))
            .unwrap_or_else(|| DEFAULT_TEXT_VVIP_PAYMENT.to_string()))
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
        Ok(())
    }

    pub async fn get_fake_button(&self, bot_id: i64) -> Result<Option<String>> {
        let coll: Collection<Document> = self.db().collection("fakebutton");
        let d_opt = coll.find_one(doc! { "bot_id": bot_id }).await?;
        Ok(d_opt
            .and_then(|d| d.get_str("link").ok().map(String::from))
            .filter(|s| !s.trim().is_empty()))
    }

    pub async fn del_fake_button(&self, bot_id: i64) -> Result<bool> {
        let coll: Collection<Document> = self.db().collection("fakebutton");
        let r = coll.delete_one(doc! { "bot_id": bot_id }).await?;
        Ok(r.deleted_count > 0)
    }

    pub async fn del_all_fake_button(&self) -> Result<u64> {
        let coll: Collection<Document> = self.db().collection("fakebutton");
        let r = coll.delete_many(doc! {}).await?;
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
