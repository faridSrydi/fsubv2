use anyhow::{anyhow, Context, Result};
use std::collections::HashSet;
use std::env;

/// Strongly-typed configuration for Fsub v2 (Multi-FileSharing Bot + Seller Tracking + Web Dashboard).
/// Loaded strictly from `.env` / environment variables — zero hardcoded secrets.
#[derive(Debug, Clone)]
pub struct AppConfig {
    // Telegram Main Bot & Legacy API metadata (kept for MongoDB schema parity)
    pub bot_token: String,
    pub bot_id: i64,
    pub api_id: i32,
    pub api_hash: String,
    pub bot_username: String,
    pub brand_name: String,
    pub support_username: String,
    pub tutorial_url: String,
    pub payment_qris_url: String,

    // Access Control & Groups
    pub owners: HashSet<i64>,
    pub primary_owner_id: i64,
    pub admins: HashSet<i64>,
    pub log_grp: i64,
    pub log_db: i64,
    pub start_notify_chat: Option<String>,

    // Pricing defaults (also editable dynamically from Web Dashboard)
    pub harga_fsub: i64,
    pub harga_fsub_pro: i64,

    // Storage
    pub mongo_uri: String,
    pub mongo_db_name: String,
    pub redis_url: String,

    // Web Admin Dashboard & Seller Mini App
    pub web_host: String,
    pub web_port: u16,
    pub web_username: String,
    pub web_password: String,
    pub jwt_secret_key: String,
    pub web_app_url: String,
    pub cookie_secure: bool,
    pub cloudflared_token: Option<String>,
    pub auto_cloudflared: bool,
}

impl AppConfig {
    pub fn from_env() -> Result<Self> {
        let _ = dotenvy::dotenv();

        let bot_token = required_env("BOT_TOKEN")?;
        let derived_bot_id = bot_token
            .split(':')
            .next()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let bot_id = optional_env("BOT_ID", "")
            .parse::<i64>()
            .ok()
            .filter(|&v| v > 0)
            .unwrap_or(derived_bot_id);
        if bot_id <= 0 {
            return Err(anyhow!(
                "BOT_TOKEN tidak valid atau BOT_ID tidak dapat ditentukan."
            ));
        }

        let api_id: i32 = optional_env("API_ID", "0").parse().unwrap_or(0);
        let api_hash = optional_env("API_HASH", "");
        let bot_username = optional_env("BOT_USERNAME", "fsubsmallbot")
            .trim()
            .trim_start_matches('@')
            .to_string();
        let brand_name = optional_env("BRAND_NAME", "Fsub Smallbot");
        let support_username = optional_env("SUPPORT_USERNAME", "csbsupport")
            .trim()
            .trim_start_matches('@')
            .to_string();
        let tutorial_url = optional_env("TUTORIAL_URL", "https://t.me/fsubsmall/6");
        let payment_qris_url = optional_env("PAYMENT_QRIS_URL", "");

        let owners = parse_id_set(&optional_env("OWNER", &optional_env("OWNER_ID", "")));
        if owners.is_empty() {
            return Err(anyhow!("OWNER (atau OWNER_ID) wajib diisi di .env"));
        }
        let primary_owner_id = optional_env("OWNER", &optional_env("OWNER_ID", ""))
            .split(|c: char| c.is_whitespace() || c == ',')
            .find_map(|s| s.trim().parse::<i64>().ok())
            .unwrap_or_else(|| *owners.iter().next().unwrap());

        let mut admins = parse_id_set(&optional_env("ADMINS", ""));
        for &o in &owners {
            admins.insert(o);
        }

        let log_grp: i64 = optional_env("LOG_GRP", "0").parse().unwrap_or(0);
        let log_db: i64 = optional_env("LOG_DB", "0").parse().unwrap_or(0);
        let start_notify_chat = env::var("START_NOTIFY_CHAT")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let harga_fsub: i64 = optional_env("HARGA_FSUB", "20000")
            .parse()
            .unwrap_or(20_000)
            .max(1000);
        let harga_fsub_pro: i64 = optional_env("HARGA_FSUB_PRO", "40000")
            .parse()
            .unwrap_or(40_000)
            .max(1000);

        let mongo_uri = env::var("MONGO_URI")
            .or_else(|_| env::var("MONGO_URL"))
            .map(|s| s.trim().to_string())
            .ok()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("MONGO_URI (atau MONGO_URL) wajib diisi di .env"))?;
        let mongo_db_name = optional_env("MONGO_DB_NAME", "fsub");
        let redis_url = optional_env("REDIS_URL", "redis://127.0.0.1:6379");

        let web_host = optional_env("WEB_HOST", "0.0.0.0");
        let web_port: u16 = optional_env("WEB_PORT", "8080")
            .parse()
            .context("WEB_PORT harus angka 1..65535")?;
        let web_username = optional_env("WEB_USERNAME", "admin");
        let web_password = required_env("WEB_PASSWORD")?;
        let jwt_secret_key = required_env("JWT_SECRET_KEY")?;
        if jwt_secret_key.len() < 16 {
            return Err(anyhow!("JWT_SECRET_KEY minimal 16 karakter"));
        }
        let web_app_url = optional_env("WEB_APP_URL", "http://127.0.0.1:8080");
        let cookie_secure = parse_bool(&optional_env("COOKIE_SECURE", "false"));
        let cloudflared_token = env::var("CLOUDFLARED_TOKEN")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        let auto_cloudflared = parse_bool(&optional_env("AUTO_CLOUDFLARED", "false"));

        Ok(Self {
            bot_token,
            bot_id,
            api_id,
            api_hash,
            bot_username,
            brand_name,
            support_username,
            tutorial_url,
            payment_qris_url,
            owners,
            primary_owner_id,
            admins,
            log_grp,
            log_db,
            start_notify_chat,
            harga_fsub,
            harga_fsub_pro,
            mongo_uri,
            mongo_db_name,
            redis_url,
            web_host,
            web_port,
            web_username,
            web_password,
            jwt_secret_key,
            web_app_url,
            cookie_secure,
            cloudflared_token,
            auto_cloudflared,
        })
    }

    pub fn is_owner(&self, uid: i64) -> bool {
        self.owners.contains(&uid)
    }

    pub fn is_admin(&self, uid: i64) -> bool {
        self.admins.contains(&uid) || self.owners.contains(&uid)
    }

    pub fn is_seller_group(&self, chat_id: i64) -> bool {
        self.log_grp != 0 && chat_id == self.log_grp
    }

    pub fn admin_ids_vec(&self) -> Vec<i64> {
        self.admins.iter().copied().collect()
    }
}

fn required_env(key: &str) -> Result<String> {
    env::var(key)
        .map(|v| v.trim().to_string())
        .ok()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| anyhow!("Environment variable wajib belum diisi: {key}"))
}

fn optional_env(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn parse_id_set(raw: &str) -> HashSet<i64> {
    raw.split(|c: char| c == ',' || c.is_whitespace())
        .filter_map(|s| s.trim().parse::<i64>().ok())
        .collect()
}

fn parse_bool(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}
