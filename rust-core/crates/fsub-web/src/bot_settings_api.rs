use crate::auth::{verify_telegram_webapp_init_data, TelegramWebAppUser};
use crate::{BroadcastJobStatus, WebState};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use chrono::Utc;
use chrono_tz::Asia::Jakarta;
use fsub_bot::{
    decode_data_url_image, markdown_to_telegram_html, normalize_button_style,
};
use fsub_db::is_pro_plan;
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;

const BOT_SETTINGS_HTML: &str = include_str!("../../../../templates/bot_settings.html");

pub async fn bot_settings_page() -> Html<&'static str> {
    Html(BOT_SETTINGS_HTML)
}

struct BotAuthContext {
    user: TelegramWebAppUser,
    bot_id: i64,
    is_owner: bool,
    is_pro: bool,
    plan: String,
}

/// Cryptographically verifies `Telegram.WebApp.initData` using EITHER:
/// 1. The target Child Bot's token (when opened from `/setting` inside the Child Bot), OR
/// 2. The Main Bot's token (when opened from `/webapp` inside the Main Bot).
/// Then checks that the verified user is Owner/Admin of `bot_id` (or server Admin).
async fn verify_bot_settings_auth(
    st: &WebState,
    init_data: &str,
    bot_id: i64,
) -> Result<BotAuthContext, (StatusCode, Json<Value>)> {
    if bot_id <= 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "message": "Parameter bot_id tidak valid." })),
        ));
    }

    let child_rec = st.db.get_bot(bot_id).await.ok().flatten().ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            Json(json!({ "success": false, "message": "Bot tidak ditemukan di database." })),
        )
    })?;

    let tg_user = verify_telegram_webapp_init_data(init_data, &child_rec.bot_token, 86400)
        .or_else(|_| verify_telegram_webapp_init_data(init_data, &st.config.bot_token, 86400))
        .map_err(|_| {
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "success": false,
                    "message": "Sesi Telegram WebApp tidak valid atau kedaluwarsa. Tutup dan buka ulang dari tombol /setting bot."
                })),
            )
        })?;

    let bot_owner = st.db.get_owner(bot_id).await.ok().flatten().unwrap_or(0);
    let admins = st.db.get_admins(bot_id).await.unwrap_or_default();

    let is_owner = st.config.is_owner(tg_user.id) || (bot_owner != 0 && bot_owner == tg_user.id);
    let is_authorized = is_owner || st.config.is_admin(tg_user.id) || admins.contains(&tg_user.id);
    if !is_authorized {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({
                "success": false,
                "message": "Akses ditolak: Anda bukan Owner atau Admin dari bot ini."
            })),
        ));
    }

    let plan = st
        .db
        .get_plan(bot_id)
        .await
        .unwrap_or_else(|_| "fsub".to_string());
    let is_pro = is_pro_plan(&plan);

    Ok(BotAuthContext {
        user: tg_user,
        bot_id,
        is_owner,
        is_pro,
        plan,
    })
}

fn pro_locked_err() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({
            "success": false,
            "pro_locked": true,
            "message": "Fitur ini terkunci — khusus paket Fsub Pro! Hubungi admin/seller untuk upgrade."
        })),
    )
        .into_response()
}

#[derive(Deserialize)]
pub struct BotSettingsStateReq {
    pub init_data: String,
    pub bot_id: i64,
}

pub async fn api_bot_settings_state(
    State(st): State<WebState>,
    Json(req): Json<BotSettingsStateReq>,
) -> Response {
    let ctx = match verify_bot_settings_auth(&st, &req.init_data, req.bot_id).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };
    let bid = ctx.bot_id;
    let now = Utc::now();

    let username = st
        .bot
        .get_bot_username(bid)
        .or(st.db.get_username_by_bot_id(bid).await)
        .unwrap_or_default();
    let online = st.bot.is_child_online(bid);
    let child_api = st.bot.get_child_api(bid);

    let exp_dt = st.db.get_expired(bid).await.ok().flatten();
    let (expired_at, days_left, is_expired) = match exp_dt {
        Some(dt) => {
            let secs = (dt - now).num_seconds();
            let days = (secs as f64 / 86_400.0).ceil() as i64;
            (
                dt.with_timezone(&Jakarta).format("%d-%m-%Y %H:%M WIB").to_string(),
                Some(days),
                secs <= 0,
            )
        }
        None => ("-".to_string(), None, false),
    };

    let users_count = st.db.get_users(bid).await.map(|v| v.len()).unwrap_or(0);
    let protect = st.db.get_protect(bid).await.unwrap_or(false);
    let chdb = st.db.get_chdb(bid).await.ok().flatten();

    // Load RAM-cached admin chats FIRST so we avoid sequential Telegram `getChat` roundtrips!
    let cached_admin_chats = st.db.get_admin_chats(bid).await.unwrap_or_default();
    let mut title_map: std::collections::HashMap<i64, String> = cached_admin_chats
        .iter()
        .map(|ac| (ac.chat_id, ac.title.clone()))
        .collect();

    let chdb_title = match chdb {
        Some(cid) => {
            if let Some(t) = title_map.get(&cid) {
                Some(t.clone())
            } else if let Some(api) = &child_api {
                let fetched = api
                    .get_chat(json!(cid))
                    .await
                    .ok()
                    .and_then(|c| c.get("title").and_then(|v| v.as_str()).map(String::from));
                if let Some(ref t) = fetched {
                    let _ = st.db.upsert_admin_chat(bid, cid, t, "", "channel").await;
                    title_map.insert(cid, t.clone());
                }
                fetched
            } else {
                None
            }
        }
        None => None,
    };

    let admins = st.db.get_admins(bid).await.unwrap_or_default();
    let fsub_ids = st.db.get_chfsub(bid).await.unwrap_or_default();
    let fsub_links = st.db.get_linkfsub_cache(bid);
    let button_overrides = st.db.get_button_overrides(bid).await.unwrap_or_default();
    let mut fsub_channels = Vec::with_capacity(fsub_ids.len());
    for (idx, cid) in fsub_ids.iter().copied().enumerate() {
        let title = if let Some(t) = title_map.get(&cid) {
            t.clone()
        } else if let Some(api) = &child_api {
            let fetched = api
                .get_chat(json!(cid))
                .await
                .ok()
                .and_then(|c| c.get("title").and_then(|v| v.as_str()).map(String::from))
                .unwrap_or_else(|| format!("Channel {cid}"));
            let _ = st.db.upsert_admin_chat(bid, cid, &fetched, "", "channel").await;
            title_map.insert(cid, fetched.clone());
            fetched
        } else {
            format!("Channel {cid}")
        };
        let link = fsub_links.get(idx).cloned().unwrap_or_default();
        let ov = button_overrides.get(&cid);
        fsub_channels.push(json!({
            "id": cid,
            "title": title,
            "link": link,
            "button_text": ov.map(|o| o.text.as_str()).unwrap_or(""),
            "button_style": ov.and_then(|o| o.style.as_deref()),
        }));
    }

    let start_text = st.db.get_start_text(bid).await.unwrap_or_default();
    let button_text = st.db.get_button_text(bid).await.unwrap_or_default();
    let button_emoji_id = st.db.get_button_emoji_id(bid).await.ok().flatten().unwrap_or_default();
    let button_style = st.db.get_button_style(bid).await.unwrap_or_default();
    let listmode = st.db.get_listmode(bid).await.unwrap_or(false);
    let link_listmode = st
        .db
        .get_link_listmode(bid)
        .await
        .ok()
        .flatten()
        .unwrap_or_default();

    let vvip_enabled = st.db.is_vvip_enabled(bid).await.unwrap_or(false);
    let vvip_text = st.db.get_text_vvip(bid).await.unwrap_or_default();
    let vvip_payment_text = st.db.get_text_payment_vvip(bid).await.unwrap_or_default();
    let vvip_qris_image = st.db.get_vvip_qris_image(bid).await.ok().flatten();
    let vvip_ids = st.db.get_channels_vvip(bid).await.unwrap_or_default();
    let mut vvip_channels = Vec::with_capacity(vvip_ids.len());
    for cid in vvip_ids {
        let title = if let Some(t) = title_map.get(&cid) {
            t.clone()
        } else if let Some(api) = &child_api {
            let fetched = api
                .get_chat(json!(cid))
                .await
                .ok()
                .and_then(|c| c.get("title").and_then(|v| v.as_str()).map(String::from))
                .unwrap_or_else(|| format!("VVIP {cid}"));
            let _ = st.db.upsert_admin_chat(bid, cid, &fetched, "", "channel").await;
            title_map.insert(cid, fetched.clone());
            fetched
        } else {
            format!("VVIP {cid}")
        };
        let harga = st.db.get_harga_vvip(cid).await.ok().flatten().unwrap_or(0);
        vvip_channels.push(json!({ "id": cid, "title": title, "harga": harga }));
    }

    let post_text = st.db.get_text_post(bid).await.ok().flatten().unwrap_or_default();
    let post_media = st.db.get_media_post(bid).await.ok().flatten();
    let post_buttons = st.db.get_button_post(bid).await.unwrap_or_default();

    // Build deduplicated recommendation list of channels/groups where this bot is Admin
    let mut rec_map: std::collections::BTreeMap<i64, Value> = std::collections::BTreeMap::new();
    for ac in cached_admin_chats {
        rec_map.insert(
            ac.chat_id,
            json!({
                "id": ac.chat_id,
                "title": ac.title,
                "username": ac.username,
                "chat_type": ac.chat_type
            }),
        );
    }
    if let Some(cid) = chdb {
        rec_map.entry(cid).or_insert_with(|| {
            json!({
                "id": cid,
                "title": chdb_title.clone().unwrap_or_else(|| format!("Channel {cid}")),
                "username": "",
                "chat_type": "channel"
            })
        });
    }
    for fc in &fsub_channels {
        if let Some(cid) = fc.get("id").and_then(|v| v.as_i64()) {
            let title = fc.get("title").and_then(|v| v.as_str()).unwrap_or("Channel");
            rec_map.entry(cid).or_insert_with(|| {
                json!({ "id": cid, "title": title, "username": "", "chat_type": "channel" })
            });
        }
    }
    for vc in &vvip_channels {
        if let Some(cid) = vc.get("id").and_then(|v| v.as_i64()) {
            let title = vc.get("title").and_then(|v| v.as_str()).unwrap_or("VVIP");
            rec_map.entry(cid).or_insert_with(|| {
                json!({ "id": cid, "title": title, "username": "", "chat_type": "channel" })
            });
        }
    }
    let mut admin_chats: Vec<Value> = rec_map.into_values().collect();
    admin_chats.sort_by(|a, b| {
        let ta = a.get("title").and_then(|v| v.as_str()).unwrap_or("").to_lowercase();
        let tb = b.get("title").and_then(|v| v.as_str()).unwrap_or("").to_lowercase();
        ta.cmp(&tb)
    });

    let bot_owner = st.db.get_owner(bid).await.ok().flatten();
    let seller_opt = st.db.get_seller_for_bot_or_owner(bid, bot_owner).await;
    let (upgrade_url, upgrade_seller_name) = match seller_opt {
        Some(sel) if !sel.username.trim().is_empty() => (
            format!("https://t.me/{}", sel.username.trim().trim_start_matches('@')),
            if sel.name.is_empty() {
                format!("@{}", sel.username)
            } else {
                sel.name
            },
        ),
        Some(sel) if sel.telegram_user_id > 0 => (
            format!("tg://user?id={}", sel.telegram_user_id),
            if sel.name.is_empty() {
                "Seller".to_string()
            } else {
                sel.name
            },
        ),
        _ => (
            format!("https://t.me/{}", st.config.support_username),
            format!("@{}", st.config.support_username),
        ),
    };
    let vvip_stats = st
        .db
        .get_vvip_sales_stats(bid)
        .await
        .unwrap_or_else(|_| json!({}));

    Json(json!({
        "success": true,
        "brand": st.config.brand_name,
        "support_username": st.config.support_username,
        "upgrade_url": upgrade_url,
        "upgrade_seller_name": upgrade_seller_name,
        "actor": {
            "id": ctx.user.id,
            "name": ctx.user.full_name(),
            "is_owner": ctx.is_owner
        },
        "bot": {
            "bot_id": bid,
            "username": username,
            "online": online,
            "plan": ctx.plan,
            "is_pro": ctx.is_pro,
            "max_fsub": if ctx.is_pro { 100 } else { 2 },
            "expired_at": expired_at,
            "days_left": days_left,
            "is_expired": is_expired,
            "users_count": users_count,
            "protect": protect,
            "chdb": chdb,
            "chdb_title": chdb_title,
            "admins": admins,
            "fsub_channels": fsub_channels,
            "start_text": start_text,
            "button_text": button_text,
            "button_emoji_id": button_emoji_id,
            "button_style": button_style,
            "listmode": listmode,
            "link_listmode": link_listmode,
            "vvip_enabled": vvip_enabled,
            "vvip_text": vvip_text,
            "vvip_payment_text": vvip_payment_text,
            "vvip_qris_image": vvip_qris_image,
            "vvip_channels": vvip_channels,
            "vvip_stats": vvip_stats,
            "post_text": post_text,
            "post_has_media": post_media.is_some(),
            "post_media_type": post_media.as_ref().map(|m| m.media_type.as_str()).unwrap_or(""),
            "post_buttons": post_buttons,
            "admin_chats": admin_chats
        }
    }))
    .into_response()
}

#[derive(Deserialize)]
pub struct BotSettingsUpdateReq {
    pub init_data: String,
    pub bot_id: i64,
    pub action: String,
    pub enabled: Option<bool>,
    pub channel_id: Option<i64>,
    pub channel_ids: Option<Vec<i64>>,
    pub user_id: Option<i64>,
    pub harga: Option<i64>,
    pub text: Option<String>,
    pub emoji_id: Option<String>,
    pub style: Option<String>,
}

pub async fn api_bot_settings_update(
    State(st): State<WebState>,
    Json(req): Json<BotSettingsUpdateReq>,
) -> Response {
    let ctx = match verify_bot_settings_auth(&st, &req.init_data, req.bot_id).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };
    let bid = ctx.bot_id;

    if st.db.is_bot_expired(bid).await {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "success": false,
                "message": "The bot's active period has expired. Perpanjang terlebih dahulu via /exfsub."
            })),
        )
            .into_response();
    }

    match req.action.as_str() {
        // ==================== STANDARD FEATURES (ALL PLANS) ====================
        "protect" => {
            let on = req.enabled.unwrap_or(false);
            let _ = st.db.set_protect(bid, on).await;
            ok_msg(format!(
                "Protect konten {}.",
                if on { "diaktifkan" } else { "dimatikan" }
            ))
        }

        "set_chdb" => {
            let Some(cid) = req.channel_id else {
                return err_msg("ID Channel Database tidak valid.");
            };
            if cid >= 0 {
                return err_msg("ID Channel/Grup harus diawali tanda minus (contoh: -1001234567890).");
            }
            if let Some(api) = st.bot.get_child_api(bid) {
                match api.get_chat(json!(cid)).await {
                    Ok(chat) => {
                        let t = chat.get("title").and_then(|v| v.as_str()).unwrap_or("");
                        let u = chat.get("username").and_then(|v| v.as_str()).unwrap_or("");
                        let ct = chat.get("type").and_then(|v| v.as_str()).unwrap_or("channel");
                        let _ = st.db.upsert_admin_chat(bid, cid, t, u, ct).await;
                    }
                    Err(e) => {
                        return err_msg(&format!(
                            "Bot belum menjadi admin di channel {cid} ({e}). Pastikan bot sudah dimasukkan sebagai admin terlebih dahulu."
                        ));
                    }
                }
            }
            let _ = st.db.set_chdb(bid, cid).await;
            ok_msg(format!("Channel Database berhasil diatur ke {cid}."))
        }

        "del_chdb" => {
            let _ = st.db.remove_chdb(bid).await;
            ok_msg("Channel Database telah dihapus.".to_string())
        }

        "add_fsub" => {
            let mut ids: Vec<i64> = Vec::new();
            if let Some(list) = req.channel_ids.as_ref() {
                for &cid in list {
                    if cid < 0 && !ids.contains(&cid) {
                        ids.push(cid);
                    }
                }
            }
            if let Some(cid) = req.channel_id {
                if cid < 0 && !ids.contains(&cid) {
                    ids.push(cid);
                }
            }
            if ids.is_empty() {
                return err_msg("ID Channel/Grup harus diawali tanda minus (contoh: -1001234567890).");
            }
            let cur = st.db.get_chfsub(bid).await.unwrap_or_default();
            let max_sub = if ctx.is_pro { 100 } else { 2 };
            let to_add: Vec<i64> = ids.into_iter().filter(|c| !cur.contains(c)).collect();
            if to_add.is_empty() {
                return ok_msg("Channel tersebut sudah ada di daftar Force-Sub.".to_string());
            }
            if cur.len() + to_add.len() > max_sub {
                if !ctx.is_pro {
                    return pro_locked_err();
                }
                return err_msg("Maksimal 100 channel Force-Sub.");
            }
            let child_api = st.bot.get_child_api(bid);
            let mut added = 0usize;
            let mut failed: Vec<String> = Vec::new();
            for cid in to_add {
                let already_verified = st.db.has_cached_admin_chat(bid, cid);
                if !already_verified {
                    if let Some(api) = &child_api {
                        match api.get_chat(json!(cid)).await {
                            Ok(chat) => {
                                let t = chat.get("title").and_then(|v| v.as_str()).unwrap_or("");
                                let u = chat.get("username").and_then(|v| v.as_str()).unwrap_or("");
                                let ct = chat.get("type").and_then(|v| v.as_str()).unwrap_or("channel");
                                let _ = st.db.upsert_admin_chat(bid, cid, t, u, ct).await;
                            }
                            Err(e) => {
                                failed.push(format!("{cid} ({e})"));
                                continue;
                            }
                        }
                    }
                }
                if st.db.add_chfsub(bid, cid).await.is_ok() {
                    added += 1;
                }
            }
            if added > 0 {
                if let Some(api) = child_api {
                    let bot_mgr = st.bot.clone();
                    tokio::spawn(async move {
                        let _ = bot_mgr.reback_fsub(&api, bid).await;
                    });
                }
            }
            if added == 0 && !failed.is_empty() {
                return err_msg(&format!(
                    "Bot tidak dapat mengakses channel: {}. Jadikan bot sebagai Admin dulu!",
                    failed.join(", ")
                ));
            }
            if failed.is_empty() {
                ok_msg(format!("{added} channel Force-Sub berhasil ditambahkan!"))
            } else {
                ok_msg(format!(
                    "{added} channel ditambahkan, {} gagal (bot belum admin).",
                    failed.len()
                ))
            }
        }

        "del_fsub" => {
            let Some(cid) = req.channel_id else {
                return err_msg("ID Channel tidak valid.");
            };
            let _ = st.db.remove_chfsub(bid, cid).await;
            if let Some(api) = st.bot.get_child_api(bid) {
                let bot_mgr = st.bot.clone();
                tokio::spawn(async move {
                    let _ = bot_mgr.reback_fsub(&api, bid).await;
                });
            }
            ok_msg(format!("Channel Force-Sub {cid} dihapus."))
        }

        "refresh_fsub" => {
            if let Some(api) = st.bot.get_child_api(bid) {
                let links = st.bot.reback_fsub(&api, bid).await;
                ok_msg(format!("Link Force-Sub diperbarui ({} channel aktif).", links.len()))
            } else {
                err_msg("Bot sedang offline.")
            }
        }

        "add_admin" => {
            if !ctx.is_owner {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({ "success": false, "message": "Hanya Owner bot yang bisa menambah Admin." })),
                )
                    .into_response();
            }
            let mut resolved_uid = req.user_id.filter(|&u| u > 0);
            if resolved_uid.is_none() {
                if let Some(raw) = req.text.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    if let Ok(num) = raw.parse::<i64>() {
                        if num > 0 {
                            resolved_uid = Some(num);
                        }
                    } else {
                        let clean = raw
                            .trim_start_matches("https://")
                            .trim_start_matches("http://")
                            .trim_start_matches("t.me/")
                            .trim_start_matches("telegram.me/")
                            .trim_start_matches('@')
                            .split('/')
                            .next()
                            .unwrap_or("");
                        if !clean.is_empty() {
                            if let Some(uid) = st.db.find_user_id_by_username(bid, clean).await {
                                resolved_uid = Some(uid);
                            } else if let Some(api) = st.bot.get_child_api(bid) {
                                if let Ok(chat) = api.get_chat(json!(format!("@{clean}"))).await {
                                    resolved_uid =
                                        chat.get("id").and_then(|v| v.as_i64()).filter(|&u| u > 0);
                                }
                            }
                            if resolved_uid.is_none() {
                                if let Ok(chat) =
                                    st.bot.main_api().get_chat(json!(format!("@{clean}"))).await
                                {
                                    resolved_uid =
                                        chat.get("id").and_then(|v| v.as_i64()).filter(|&u| u > 0);
                                }
                            }
                        }
                    }
                }
            }
            let Some(uid) = resolved_uid else {
                return err_msg(
                    "Akun tidak ditemukan. Pastikan user tersebut sudah pernah /start bot ini, atau masukkan User ID angka.",
                );
            };
            let cur = st.db.get_admins(bid).await.unwrap_or_default();
            if cur.len() >= 6 && !cur.contains(&uid) {
                return err_msg("Maksimal 6 admin per bot.");
            }
            let _ = st.db.add_admin(bid, uid).await;
            ok_msg(format!("Admin {uid} berhasil ditambahkan."))
        }

        "del_admin" => {
            if !ctx.is_owner {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({ "success": false, "message": "Hanya Owner bot yang bisa menghapus Admin." })),
                )
                    .into_response();
            }
            let Some(uid) = req.user_id.filter(|&u| u > 0) else {
                return err_msg("User ID admin tidak valid.");
            };
            let _ = st.db.remove_admin(bid, uid).await;
            ok_msg(format!("Admin {uid} berhasil dihapus."))
        }

        "set_start_text" => {
            let txt = req.text.as_deref().unwrap_or("").trim();
            if txt.is_empty() {
                return err_msg("Start text tidak boleh kosong.");
            }
            let _ = st.db.set_start_text(bid, txt).await;
            ok_msg("Start text berhasil diperbarui.".to_string())
        }

        "reset_start_text" => {
            let _ = st.db.remove_start_text(bid).await;
            ok_msg("Start text dikembalikan ke default.".to_string())
        }

        // ==================== PRO-ONLY FEATURES (LOCKED FOR NON-PRO!) ====================
        "listmode" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let on = req.enabled.unwrap_or(false);
            if on && st.db.get_link_listmode(bid).await.ok().flatten().is_none() {
                return err_msg("Isi Link Folder List Mode (addlist) terlebih dahulu sebelum mengaktifkan.");
            }
            let _ = st.db.set_listmode(bid, on).await;
            ok_msg(format!(
                "List Mode {}.",
                if on { "diaktifkan" } else { "dimatikan" }
            ))
        }

        "set_link_listmode" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let link = req.text.as_deref().unwrap_or("").trim();
            if !link.starts_with("https://t.me/addlist/") && !link.starts_with("http://t.me/addlist/") {
                return err_msg("Link harus berupa link folder Telegram (https://t.me/addlist/...).");
            }
            let _ = st.db.set_link_listmode(bid, link).await;
            ok_msg("Link List Mode berhasil disimpan.".to_string())
        }

        "set_button_text" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let txt = req.text.as_deref().unwrap_or("").trim();
            if txt.is_empty() {
                return err_msg("Teks button tidak boleh kosong.");
            }
            let _ = st.db.set_button_text(bid, txt).await;
            let _ = st.db.set_button_emoji_id(bid, None).await;
            if let Some(raw_style) = req.style.as_deref() {
                let norm = normalize_button_style(raw_style);
                let _ = st.db.set_button_style(bid, &norm).await;
            }
            ok_msg("Pengaturan tombol default berhasil disimpan.".to_string())
        }

        "set_channel_button" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let Some(cid) = req.channel_id.filter(|&c| c < 0) else {
                return err_msg("ID Channel tidak valid.");
            };
            let _ = st
                .db
                .set_channel_button_override(
                    bid,
                    cid,
                    req.text.as_deref(),
                    req.style.as_deref(),
                )
                .await;
            ok_msg("Pengaturan tombol channel berhasil disimpan.".to_string())
        }

        "reset_channel_button" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let Some(cid) = req.channel_id.filter(|&c| c < 0) else {
                return err_msg("ID Channel tidak valid.");
            };
            let _ = st.db.remove_channel_button_override(bid, cid).await;
            ok_msg("Tombol channel dikembalikan ke default.".to_string())
        }

        "set_button_style" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let norm = normalize_button_style(req.style.as_deref().unwrap_or(""));
            let _ = st.db.set_button_style(bid, &norm).await;
            ok_msg("Warna tombol berhasil diperbarui.".to_string())
        }

        "reset_button_text" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let _ = st.db.remove_button_text(bid).await;
            ok_msg("Semua pengaturan tombol dikembalikan ke default.".to_string())
        }

        "vvip_toggle" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let on = req.enabled.unwrap_or(false);
            let _ = st.db.set_vvip(bid, on).await;
            ok_msg(format!(
                "Mode VVIP {}.",
                if on { "diaktifkan" } else { "dimatikan" }
            ))
        }

        "set_vvip_text" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let txt = req.text.as_deref().unwrap_or("").trim();
            if txt.is_empty() {
                return err_msg("Teks awal VVIP tidak boleh kosong.");
            }
            let _ = st.db.set_text_vvip(bid, txt).await;
            ok_msg("Teks awal VVIP berhasil diperbarui.".to_string())
        }

        "set_vvip_payment" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let txt = req.text.as_deref().unwrap_or("").trim();
            if txt.is_empty() {
                return err_msg("Teks payment VVIP tidak boleh kosong.");
            }
            let _ = st.db.set_text_payment_vvip(bid, txt).await;
            ok_msg("Teks payment VVIP berhasil diperbarui.".to_string())
        }

        "set_vvip_qris" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let data_url = req.text.as_deref().unwrap_or("").trim();
            let Some((_, bytes)) = decode_data_url_image(data_url) else {
                return err_msg("Format gambar QRIS tidak valid. Gunakan PNG, JPG, atau WEBP (maks 1.5 MB).");
            };
            if bytes.len() > 1_500_000 {
                return err_msg("Ukuran gambar QRIS terlalu besar (maks 1.5 MB).");
            }
            if let Err(e) = st.db.set_vvip_qris_image(bid, data_url).await {
                return err_msg(&format!("Gagal menyimpan gambar QRIS: {e}"));
            }
            ok_msg("Gambar QRIS payment berhasil disimpan.".to_string())
        }

        "del_vvip_qris" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let _ = st.db.remove_vvip_qris_image(bid).await;
            ok_msg("Gambar QRIS payment telah dihapus.".to_string())
        }

        "add_vvip_channel" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let Some(cid) = req.channel_id.filter(|&c| c < 0) else {
                return err_msg("ID Channel VVIP harus angka negatif (-100...).");
            };
            if let Some(api) = st.bot.get_child_api(bid) {
                match api.get_chat(json!(cid)).await {
                    Ok(chat) => {
                        let t = chat.get("title").and_then(|v| v.as_str()).unwrap_or("");
                        let u = chat.get("username").and_then(|v| v.as_str()).unwrap_or("");
                        let ct = chat.get("type").and_then(|v| v.as_str()).unwrap_or("channel");
                        let _ = st.db.upsert_admin_chat(bid, cid, t, u, ct).await;
                    }
                    Err(e) => {
                        return err_msg(&format!(
                            "Bot belum menjadi admin di channel VVIP {cid} ({e})."
                        ));
                    }
                }
            }
            let _ = st.db.add_channel_vvip(bid, cid).await;
            if let Some(h) = req.harga.filter(|&v| v > 0) {
                let _ = st.db.set_harga_vvip(cid, h).await;
            }
            ok_msg(format!("Channel VVIP {cid} berhasil ditambahkan."))
        }

        "del_vvip_channel" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let Some(cid) = req.channel_id else {
                return err_msg("ID Channel VVIP tidak valid.");
            };
            let _ = st.db.remove_channel_vvip(bid, cid).await;
            ok_msg(format!("Channel VVIP {cid} dihapus."))
        }

        "set_vvip_harga" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let Some(cid) = req.channel_id else {
                return err_msg("ID Channel VVIP tidak valid.");
            };
            let Some(h) = req.harga.filter(|&v| v >= 0) else {
                return err_msg("Harga harus angka >= 0.");
            };
            let _ = st.db.set_harga_vvip(cid, h).await;
            ok_msg(format!("Harga channel VVIP {cid} diubah ke Rp {h}."))
        }

        "set_post_text" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let txt = req.text.as_deref().unwrap_or("").trim();
            if txt.is_empty() {
                return err_msg("Teks post tidak boleh kosong.");
            }
            let _ = st.db.set_text_post(bid, txt).await;
            ok_msg("Teks Konten Editor berhasil disimpan.".to_string())
        }

        "del_post_text" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let _ = st.db.remove_text_post(bid).await;
            ok_msg("Teks Konten Editor dihapus.".to_string())
        }

        "set_post_buttons" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let raw = req.text.as_deref().unwrap_or("");
            let lines: Vec<String> = raw
                .lines()
                .map(|l| l.trim().to_string())
                .filter(|l| !l.is_empty())
                .collect();
            if lines.is_empty() {
                let _ = st.db.remove_button_post(bid).await;
                return ok_msg("URL Button Konten Editor dikosongkan.".to_string());
            }
            let _ = st.db.set_button_post(bid, &lines).await;
            ok_msg(format!("{} URL Button berhasil disimpan.", lines.len()))
        }

        "del_post_buttons" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let _ = st.db.remove_button_post(bid).await;
            ok_msg("URL Button Konten Editor dihapus.".to_string())
        }

        "del_post_media" => {
            if !ctx.is_pro {
                return pro_locked_err();
            }
            let _ = st.db.remove_media_post(bid).await;
            ok_msg("Media Konten Editor dihapus.".to_string())
        }

        other => err_msg(&format!("Aksi tidak dikenal: {other}")),
    }
}

fn ok_msg(msg: String) -> Response {
    Json(json!({ "success": true, "message": msg })).into_response()
}

fn err_msg(msg: &str) -> Response {
    Json(json!({ "success": false, "message": msg })).into_response()
}

// ==================== PER-BOT WEBAPP BROADCAST ====================

#[derive(Deserialize)]
pub struct BotBroadcastReq {
    pub init_data: String,
    pub bot_id: i64,
    pub message: String,
    pub exclude_admins: Option<bool>,
}

pub async fn api_bot_settings_broadcast(
    State(st): State<WebState>,
    Json(req): Json<BotBroadcastReq>,
) -> Response {
    let ctx = match verify_bot_settings_auth(&st, &req.init_data, req.bot_id).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };
    let bid = ctx.bot_id;

    if st.db.is_bot_expired(bid).await {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "success": false,
                "message": "The bot's active period has expired. Perpanjang terlebih dahulu via /exfsub."
            })),
        )
            .into_response();
    }

    let text = req.message.trim();
    if text.is_empty() {
        return err_msg("Pesan broadcast tidak boleh kosong.");
    }

    let Some(child_api) = st.bot.get_child_api(bid) else {
        return err_msg("Bot sedang offline. Pastikan bot aktif sebelum broadcast.");
    };

    let mut targets = st.db.get_users(bid).await.unwrap_or_default();
    if req.exclude_admins.unwrap_or(false) {
        let owner = st.db.get_owner(bid).await.ok().flatten();
        let admins = st.db.get_admins(bid).await.unwrap_or_default();
        targets.retain(|uid| owner != Some(*uid) && !admins.contains(uid));
    }

    if targets.is_empty() {
        return err_msg("Belum ada pengguna di bot ini untuk dikirimi broadcast.");
    }

    let total = targets.len();
    let job_id = format!("bot_{bid}_{}", Utc::now().timestamp_millis());
    st.broadcast_jobs.insert(
        job_id.clone(),
        BroadcastJobStatus {
            job_id: job_id.clone(),
            target: format!("bot_{bid}"),
            total,
            sent: 0,
            success: 0,
            failed: 0,
            done: false,
            message: format!("Mengirim broadcast ke {total} pengguna..."),
        },
    );

    let html = markdown_to_telegram_html(text);
    let jobs = st.broadcast_jobs.clone();
    let jid = job_id.clone();

    tokio::spawn(async move {
        let mut ok_cnt = 0usize;
        let mut fail_cnt = 0usize;
        for (idx, uid) in targets.into_iter().enumerate() {
            match child_api
                .send_html(uid, &html, None, None, true, None)
                .await
            {
                Ok(_) => ok_cnt += 1,
                Err(e) => {
                    let es = e.to_string();
                    if let Some(pos) = es.find("FLOOD_WAIT_") {
                        let secs: u64 = es[pos + 11..]
                            .chars()
                            .take_while(|c| c.is_ascii_digit())
                            .collect::<String>()
                            .parse()
                            .unwrap_or(0);
                        if secs > 0 && secs <= 60 {
                            tokio::time::sleep(Duration::from_secs(secs)).await;
                        }
                    }
                    fail_cnt += 1;
                }
            }
            if let Some(mut entry) = jobs.get_mut(&jid) {
                entry.sent = idx + 1;
                entry.success = ok_cnt;
                entry.failed = fail_cnt;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        if let Some(mut entry) = jobs.get_mut(&jid) {
            entry.done = true;
            entry.message = format!(
                "Selesai! Berhasil: {ok_cnt}, Gagal: {fail_cnt} dari {total} pengguna."
            );
        }
    });

    Json(json!({
        "success": true,
        "job_id": job_id,
        "total": total
    }))
    .into_response()
}

#[derive(Deserialize)]
pub struct BotBroadcastStatusReq {
    pub init_data: String,
    pub bot_id: i64,
    pub job_id: String,
}

pub async fn api_bot_settings_broadcast_status(
    State(st): State<WebState>,
    Json(req): Json<BotBroadcastStatusReq>,
) -> Response {
    let ctx = match verify_bot_settings_auth(&st, &req.init_data, req.bot_id).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };
    let expected_prefix = format!("bot_{}_", ctx.bot_id);
    if !req.job_id.starts_with(&expected_prefix) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "success": false, "message": "Job broadcast bukan milik bot ini." })),
        )
            .into_response();
    }
    if let Some(job) = st.broadcast_jobs.get(&req.job_id) {
        Json(json!({ "success": true, "job": job.clone() })).into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({ "success": false, "message": "Job broadcast tidak ditemukan." })),
        )
            .into_response()
    }
}

// ==================== PER-BOT START & VVIP SALES STATS ====================

#[derive(Deserialize)]
pub struct BotStatsReq {
    pub init_data: String,
    pub bot_id: i64,
    pub period: Option<String>,
}

pub async fn api_bot_settings_stats(
    State(st): State<WebState>,
    Json(req): Json<BotStatsReq>,
) -> Response {
    let ctx = match verify_bot_settings_auth(&st, &req.init_data, req.bot_id).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };
    let period = req.period.as_deref().unwrap_or("today");
    let start_stats = st
        .db
        .get_bot_start_stats(ctx.bot_id, period)
        .await
        .unwrap_or_else(|_| json!({}));
    let vvip_stats = st
        .db
        .get_vvip_sales_stats(ctx.bot_id)
        .await
        .unwrap_or_else(|_| json!({}));
    Json(json!({
        "success": true,
        "start_stats": start_stats,
        "vvip_stats": vvip_stats
    }))
    .into_response()
}
