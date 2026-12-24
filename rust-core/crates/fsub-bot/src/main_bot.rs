use crate::{
    escape_html, extract_telegram_html_with_offset, markdown_to_telegram_html, user_mention_html,
    BotManager, ConvState, TgBotApi,
};
use chrono::{Duration as ChronoDuration, Utc};
use chrono_tz::Asia::Jakarta;
use fsub_db::sales_db::format_idr;
use fsub_db::ChildBotRecord;
use rand::Rng;
use serde_json::{json, Value};
use std::time::Duration;
use tracing::warn;

const EFFECT_IDS: [&str; 4] = [
    "5159385139981059251",
    "5104841245755180586",
    "5046509860389126442",
    "5107584321108051014",
];

fn start_keyboard(support_username: &str, webapp_url: &str) -> Value {
    let mut rows: Vec<Value> = Vec::new();
    if webapp_url.starts_with("https://") {
        rows.push(json!([
            {
                "text": "Deploy / Kelola Bot (WebApp)",
                "web_app": {"url": format!("{webapp_url}/webapp")},
                "icon_custom_emoji_id": "5445284980978621387",
                "style": "primary"
            }
        ]));
    }
    rows.push(json!([
        {
            "text": "Order fsub",
            "callback_data": "start_payment",
            "icon_custom_emoji_id": "5431499171045581032",
            "style": "success"
        }
    ]));
    rows.push(json!([
        {
            "text": "About",
            "callback_data": "cb_about",
            "icon_custom_emoji_id": "5879785854284599288"
        }
    ]));
    rows.push(json!([
        {
            "text": "Tutorial",
            "callback_data": "cb_tutor",
            "icon_custom_emoji_id": "5897850551156084824"
        },
        {
            "text": "Support",
            "url": format!("https://t.me/{support_username}"),
            "icon_custom_emoji_id": "6007938409857815902"
        }
    ]));
    json!({ "inline_keyboard": rows })
}

fn render_start_msg(mgr: &BotManager, mention_html: &str, bot_username: &str) -> String {
    let active = mgr.active_child_count();
    let safe_uname = escape_html(bot_username);
    format!(
        "<tg-emoji emoji-id=\"5994750571041525522\">👋</tg-emoji> Hallo {mention_html} !\n\n\
         Dengan bot ini, anda dapat melakukan pembuatan bot filesharing dengan mudah !!\n\n\
         <tg-emoji emoji-id=\"5877485980901971030\">📊</tg-emoji> <u>Statistic</u>:\n\
         <tg-emoji emoji-id=\"5931415565955503486\">🤖</tg-emoji> <b>{active}</b> Bot Active\n\n\
         <tg-emoji emoji-id=\"5843553939672274145\">⚡</tg-emoji> <i>© powered by <b><a href=\"https://t.me/{safe_uname}\">{safe_uname}</a></b></i>"
    )
}

pub async fn handle_main_update(mgr: &BotManager, upd: &Value) {
    if let Some(cb) = upd.get("callback_query") {
        handle_main_callback(mgr, cb).await;
        return;
    }
    if let Some(msg) = upd.get("message") {
        handle_main_message(mgr, msg).await;
    }
}

async fn handle_main_message(mgr: &BotManager, msg: &Value) {
    let chat_id = msg.pointer("/chat/id").and_then(|v| v.as_i64()).unwrap_or(0);
    let chat_type = msg.pointer("/chat/type").and_then(|v| v.as_str()).unwrap_or("");
    let msg_id = msg.get("message_id").and_then(|v| v.as_i64()).unwrap_or(0);
    let user_id = msg.pointer("/from/id").and_then(|v| v.as_i64()).unwrap_or(0);
    if chat_id == 0 || user_id == 0 {
        return;
    }
    let first_name = msg
        .pointer("/from/first_name")
        .and_then(|v| v.as_str())
        .unwrap_or("User");
    let last_name = msg.pointer("/from/last_name").and_then(|v| v.as_str());
    let username = msg.pointer("/from/username").and_then(|v| v.as_str()).unwrap_or("");
    let full_name = match last_name.filter(|s| !s.trim().is_empty()) {
        Some(l) => format!("{first_name} {l}"),
        None => first_name.to_string(),
    };
    // Cache user's @username (RAM-deduplicated) so `/fsub @username` & `/fsubpro @username` resolve instantly
    mgr.db().record_tg_user_cached(user_id, username, &full_name);
    if let Some(rep_from) = msg.pointer("/reply_to_message/from") {
        let rid = rep_from.get("id").and_then(|v| v.as_i64()).unwrap_or(0);
        let ru = rep_from.get("username").and_then(|v| v.as_str()).unwrap_or("");
        let rf = rep_from.get("first_name").and_then(|v| v.as_str()).unwrap_or("");
        mgr.db().record_tg_user_cached(rid, ru, rf);
    }
    let mention = user_mention_html(user_id, first_name, last_name);
    let text = msg
        .get("text")
        .or_else(|| msg.get("caption"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();

    let main_me = mgr.main_me().await;
    let api = mgr.main_api();

    // 1. Handle `/cancel` first in private chats
    if chat_type == "private" && text.to_ascii_lowercase().starts_with("/cancel") {
        if mgr.take_conv_state(main_me.id, user_id).is_some() {
            let _ = api
                .send_html(chat_id, "Proses dibatalkan, silahkan coba lagi.", None, Some(msg_id), true, None)
                .await;
        } else {
            let _ = api
                .send_html(chat_id, "Tidak ada proses aktif yang dibatalkan.", None, Some(msg_id), true, None)
                .await;
        }
        return;
    }

    // 2. Active interactive conversation states in PM (`AwaitDeployToken` / `AwaitGantiBotToken`)
    if chat_type == "private" && !text.starts_with('/') {
        if let Some(state) = mgr.take_conv_state(main_me.id, user_id) {
            match state {
                ConvState::AwaitDeployToken { api_id, api_hash } => {
                    finish_buatbot_deploy(mgr, user_id, &mention, text, api_id, &api_hash).await;
                    return;
                }
                ConvState::AwaitGantiBotToken { old_bot_id } => {
                    finish_gantibot_deploy(mgr, user_id, old_bot_id, text).await;
                    return;
                }
                _ => {}
            }
        }
    }

    if !text.starts_with('/') {
        return;
    }

    let mut parts = text.split_whitespace();
    let raw_cmd = parts.next().unwrap_or("");
    let cmd = raw_cmd
        .trim_start_matches('/')
        .split('@')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    let args: Vec<&str> = parts.collect();

    match cmd.as_str() {
        // ==================== USER PM COMMANDS ====================
        "start" if chat_type == "private" => {
            if let Some(arg0) = args.first() {
                if arg0.eq_ignore_ascii_case("mysales") {
                    cmd_mysales(
                        mgr,
                        chat_id,
                        msg_id,
                        user_id,
                        username,
                        &full_name,
                        true,
                        &main_me.username,
                    )
                    .await;
                    return;
                }
                if let Some(param) = arg0.strip_prefix("gantibot") {
                    if let Some((bid_s, sid_s)) = param.split_once('-') {
                        if let (Ok(old_bid), Ok(seller_id)) = (bid_s.parse::<i64>(), sid_s.parse::<i64>()) {
                            if user_id != seller_id && !mgr.config().is_owner(user_id) {
                                let _ = api
                                    .send_html(chat_id, "not found!", None, Some(msg_id), true, None)
                                    .await;
                                return;
                            }
                            start_gantibot_prompt(mgr, main_me.id, user_id, old_bid).await;
                            return;
                        }
                    }
                    let _ = api
                        .send_html(chat_id, "❌ Gagal parsing parameter kompensasi.", None, Some(msg_id), true, None)
                        .await;
                    return;
                }
            }
            let _ = mgr.db().add_user(main_me.id, user_id).await;
            let html = render_start_msg(mgr, &mention, &main_me.username);
            let webapp_url = mgr.effective_webapp_url().await;
            let eff = EFFECT_IDS[rand::rng().random_range(0..EFFECT_IDS.len())];
            let _ = api
                .send_html(
                    chat_id,
                    &html,
                    Some(start_keyboard(&mgr.config().support_username, &webapp_url)),
                    Some(msg_id),
                    true,
                    Some(eff),
                )
                .await;
            if let Some(ref notify_chat) = mgr.config().start_notify_chat {
                if !mgr.config().is_owner(user_id) {
                    let link = format!(
                        "<a href=\"tg://openmessage?user_id={user_id}\">{}</a>",
                        escape_html(&full_name)
                    );
                    let _ = api.send_html_to_username(notify_chat, &link).await;
                }
            }
        }

        "buatbot" if chat_type == "private" => {
            let has_access = mgr.db().has_akses(user_id).await.unwrap_or(false);
            if !has_access {
                let beli = json!({
                    "inline_keyboard": [[{"text": "Order Bot", "callback_data": "start_payment"}]]
                });
                let _ = api
                    .send_html(
                        chat_id,
                        &format!(
                            "👋🏻 Halo kak silahkan order untuk membuat <b>{}</b>",
                            escape_html(&mgr.config().brand_name)
                        ),
                        Some(beli),
                        Some(msg_id),
                        true,
                        None,
                    )
                    .await;
                return;
            }
            // Accept BOTH `/buatbot api_id api_hash` (exact v1 compat) AND plain `/buatbot`!
            let (api_id, api_hash) = if args.len() >= 2 {
                match args[0].parse::<i32>() {
                    Ok(aid) => (aid, args[1].to_string()),
                    Err(_) => {
                        let guide = json!({
                            "inline_keyboard": [[{"text": "📙 Tutorial", "url": &mgr.config().tutorial_url}]]
                        });
                        let _ = api
                            .send_html(
                                chat_id,
                                "API ID harus berupa angka. Atau ketik langsung <code>/buatbot</code>.",
                                Some(guide),
                                Some(msg_id),
                                true,
                                None,
                            )
                            .await;
                        return;
                    }
                }
            } else {
                (mgr.config().api_id, mgr.config().api_hash.clone())
            };

            mgr.set_conv_state(main_me.id, user_id, ConvState::AwaitDeployToken { api_id, api_hash });
            let webapp_url = mgr.effective_webapp_url().await;
            let kb = if webapp_url.starts_with("https://") {
                Some(json!({
                    "inline_keyboard": [[
                        {"text": "🌐 Deploy via WebApp", "web_app": {"url": format!("{webapp_url}/webapp")}}
                    ]]
                }))
            } else {
                None
            };
            let _ = api
                .send_html(
                    chat_id,
                    "Silahkan masukan <b>Bot Token</b> Anda (atau tekan tombol <b>Deploy via WebApp</b> di bawah).\nJika belum mempunyai bot token, buat terlebih dahulu di <a href=\"https://t.me/BotFather\">@BotFather</a>.\n\nKetik <code>/cancel</code> untuk membatalkan.",
                    kb,
                    Some(msg_id),
                    true,
                    None,
                )
                .await;
        }

        "paid" => {
            let kb = json!({"inline_keyboard": [[{"text": "Close", "callback_data": "tutup"}]]});
            let caption = "<b>💸 List Payment :</b>\n\n\
                <b>DANA</b>\n├⋟ <code>085174480423</code>\n└⋟ <i>A/N Muxx Farxx Surxx</i>\n\n\
                <b>OVO/GoPay/ShopeePay</b>\n├⋟ <code>089652411405</code>\n└⋟ <i>A/N Muxx Farxx Surxx</i>\n\n\
                <b>BANK BCA</b>\n├⋟ <code>8720802971</code>\n└⋟ <i>A/N Muhxx Farxx Surxx</i>\n\n\
                <b>QRIS</b>\n├⋟ <b>Note :</b> save terlebih dahulu gambar Qris diatas ini, kemudian scan qris pilih dari galeri\n└⋟ <i>A/N CilikStore</i>";
            if !mgr.config().payment_qris_url.is_empty() {
                if api
                    .send_media_by_file_id(
                        chat_id,
                        "photo",
                        &mgr.config().payment_qris_url,
                        Some(caption),
                        Some(kb.clone()),
                    )
                    .await
                    .is_ok()
                {
                    return;
                }
            }
            let _ = api
                .send_html(chat_id, caption, Some(kb), Some(msg_id), true, None)
                .await;
        }

        "status" | "profile" | "profil" => {
            cmd_user_status(mgr, chat_id, msg_id, user_id, &mention).await;
        }

        // ==================== SELLER GROUP COMMANDS ====================
        "fsub" | "fsubpro" => {
            if !mgr.config().is_seller_group(chat_id) && !mgr.config().is_owner(user_id) {
                return;
            }
            cmd_seller_grant(
                mgr,
                msg,
                chat_id,
                msg_id,
                user_id,
                username,
                &full_name,
                &cmd,
                &args,
            )
            .await;
        }

        "exfsub" => {
            if !mgr.config().is_seller_group(chat_id) && !mgr.config().is_owner(user_id) {
                return;
            }
            cmd_seller_extend(mgr, chat_id, msg_id, user_id, username, &full_name, &args).await;
        }

        "upgrade" => {
            if !mgr.config().is_seller_group(chat_id) && !mgr.config().is_owner(user_id) {
                return;
            }
            cmd_seller_upgrade(mgr, chat_id, msg_id, user_id, username, &full_name, &args).await;
        }

        "info" | "infobot" => {
            if !mgr.config().is_seller_group(chat_id) && !mgr.config().is_admin(user_id) {
                return;
            }
            cmd_seller_info(mgr, chat_id, msg_id, &args).await;
        }

        "keban" | "gantibot" => {
            if !mgr.config().is_seller_group(chat_id) && !mgr.config().is_owner(user_id) {
                return;
            }
            cmd_seller_gantibot(mgr, chat_id, msg_id, user_id, &main_me.username, &args).await;
        }

        "setowner" => {
            if !mgr.config().is_seller_group(chat_id) && !mgr.config().is_owner(user_id) {
                return;
            }
            cmd_setowner(mgr, msg, chat_id, msg_id, &args).await;
        }

        "set" => {
            if !mgr.config().is_seller_group(chat_id) && !mgr.config().is_admin(user_id) {
                return;
            }
            if args.len() < 2 {
                let _ = api
                    .send_html(chat_id, "Usage: <code>/set bot_id jumlah_hari</code>", None, Some(msg_id), true, None)
                    .await;
                return;
            }
            if let (Ok(target), Ok(days)) = (args[0].parse::<i64>(), args[1].parse::<i64>()) {
                let exp = Utc::now() + ChronoDuration::days(days);
                if mgr.db().add_expired(target, exp).await.is_ok() {
                    if exp > Utc::now() {
                        let _ = mgr.ensure_child_running(target).await;
                    }
                    let _ = api
                        .send_html(
                            chat_id,
                            &format!(
                                "✅ Berhasil set expired <code>{target}</code> → <code>{}</code>",
                                exp.with_timezone(&Jakarta).format("%d-%B-%Y")
                            ),
                            None,
                            Some(msg_id),
                            true,
                            None,
                        )
                        .await;
                }
            }
        }

        "mysales" => {
            cmd_mysales(
                mgr,
                chat_id,
                msg_id,
                user_id,
                username,
                &full_name,
                chat_type == "private",
                &main_me.username,
            )
            .await;
        }

        "setor" => {
            cmd_setor(mgr, chat_id, msg_id, user_id).await;
        }

        // ==================== OWNER / ADMIN COMMANDS ====================
        "owner" => {
            if !mgr.config().is_owner(user_id) {
                let _ = api
                    .send_html(chat_id, "⛔ Perintah ini khusus Owner.", None, Some(msg_id), true, None)
                    .await;
                return;
            }
            let (html, kb) = build_owner_panel(mgr, chat_type == "private").await;
            let _ = api
                .send_html(chat_id, &html, Some(kb), Some(msg_id), true, None)
                .await;
        }

        "cekmauhabis" => {
            if !mgr.config().is_admin(user_id) {
                return;
            }
            let _ = api
                .send_html(chat_id, "🔎 Mengecek bot yang akan expired 1–3 hari lagi...", None, Some(msg_id), true, None)
                .await;
            let n = mgr.run_expiring_soon_check().await;
            let _ = api
                .send_html(chat_id, &format!("✅ Selesai. Ditemukan <b>{n}</b> bot akan expired."), None, Some(msg_id), true, None)
                .await;
        }

        "cekexpired" => {
            if !mgr.config().is_admin(user_id) {
                return;
            }
            let n = mgr.run_expired_check().await;
            let _ = api
                .send_html(chat_id, &format!("✅ Cek expired selesai. <b>{n}</b> bot expired dibersihkan."), None, Some(msg_id), true, None)
                .await;
        }

        "restart" => {
            if !mgr.config().is_admin(user_id) {
                return;
            }
            let _ = api
                .send_html(chat_id, "🔄 Mereload semua Child Bot secara hot-reload...", None, Some(msg_id), true, None)
                .await;
            let (ok, fail) = mgr.reload_all_child_bots().await;
            let _ = api
                .send_html(
                    chat_id,
                    &format!("✅ Hot-reload selesai!\n• Aktif: <b>{ok}</b>\n• Gagal: <b>{fail}</b>"),
                    None,
                    Some(msg_id),
                    true,
                    None,
                )
                .await;
        }

        "getbot" | "listbot" => {
            if !mgr.config().is_admin(user_id) {
                return;
            }
            let bots = mgr.db().get_bots().await.unwrap_or_default();
            let mut lines = Vec::with_capacity(bots.len() + 2);
            lines.push(format!("Daftar Bot Fsub ({} total, {} online):", bots.len(), mgr.active_child_count()));
            for (idx, b) in bots.iter().enumerate() {
                let uname = mgr
                    .get_bot_username(b.bot_id)
                    .or_else(|| b.username.clone())
                    .unwrap_or_else(|| "-".to_string());
                let st = if mgr.is_child_online(b.bot_id) { "ON" } else { "OFF" };
                lines.push(format!("{}. {} | @{} | [{}]", idx + 1, b.bot_id, uname, st));
            }
            let out = lines.join("\n");
            if out.len() > 3900 {
                let _ = api
                    .send_document_bytes(chat_id, "getbot.txt", out.into_bytes(), Some("Daftar Bot Fsub"))
                    .await;
            } else {
                let _ = api
                    .send_html(chat_id, &format!("<pre>{}</pre>", escape_html(&out)), None, Some(msg_id), true, None)
                    .await;
            }
        }

        "abis" => {
            if !mgr.config().is_owner(user_id) {
                return;
            }
            if args.len() < 2 {
                let _ = api
                    .send_html(chat_id, "Usage:\n<code>/abis bot_id now</code> atau <code>/abis bot_id 30</code>", None, Some(msg_id), true, None)
                    .await;
                return;
            }
            let Ok(bid) = args[0].parse::<i64>() else {
                return;
            };
            let target_time = if args[1].eq_ignore_ascii_case("now") {
                Utc::now()
            } else if let Ok(days) = args[1].parse::<i64>() {
                Utc::now() + ChronoDuration::days(days)
            } else {
                return;
            };
            let _ = mgr.db().add_expired(bid, target_time).await;
            if target_time > Utc::now() {
                let _ = mgr.ensure_child_running(bid).await;
            }
            let _ = api
                .send_html(
                    chat_id,
                    &format!("✅ <code>{bid}</code> → <code>{}</code>", target_time.with_timezone(&Jakarta).to_rfc3339()),
                    None,
                    Some(msg_id),
                    true,
                    None,
                )
                .await;
        }

        "pindah" => {
            if !mgr.config().is_owner(user_id) {
                return;
            }
            if args.len() < 9 {
                let _ = api
                    .send_html(
                        chat_id,
                        "Usage:\n<code>/pindah bot_id api_id api_hash bot_token owner_id chdb exp_days username plan</code>",
                        None,
                        Some(msg_id),
                        true,
                        None,
                    )
                    .await;
                return;
            }
            let (Ok(bid), Ok(aid), Ok(owner_id), Ok(chdb), Ok(exp_days)) = (
                args[0].parse::<i64>(),
                args[1].parse::<i32>(),
                args[4].parse::<i64>(),
                args[5].parse::<i64>(),
                args[6].parse::<i64>(),
            ) else {
                let _ = api
                    .send_html(chat_id, "❌ Parameter angka tidak valid.", None, Some(msg_id), true, None)
                    .await;
                return;
            };
            let api_hash = args[2];
            let bot_token = args[3];
            let uname = args[7].trim_start_matches('@');
            let plan = args[8];
            let exp = Utc::now() + ChronoDuration::days(exp_days);

            let _ = mgr.db().add_bot(bid, aid, api_hash, bot_token, Some(uname)).await;
            let _ = mgr.db().set_owner(bid, owner_id).await;
            let _ = mgr.db().set_chdb(bid, chdb).await;
            let _ = mgr.db().add_expired(bid, exp).await;
            let _ = mgr.db().add_backup_bot(uname, bid).await;
            let _ = mgr.db().add_plan(bid, plan).await;
            if !fsub_db::is_pro_plan(plan) {
                let _ = mgr.db().enforce_basic_plan_downgrade(bid).await;
            }

            let rec = ChildBotRecord {
                bot_id: bid,
                api_id: aid,
                api_hash: api_hash.to_string(),
                bot_token: bot_token.to_string(),
                username: Some(uname.to_string()),
            };
            let hot = match mgr.start_child_bot(&rec).await {
                Ok(me) => format!("🟢 Hot-started @{}", escape_html(&me.username)),
                Err(e) => format!("⚠️ Tersimpan, gagal start: {}", escape_html(&e.to_string())),
            };
            let _ = api
                .send_html(
                    chat_id,
                    &format!(
                        "✅ <b>Berhasil memproses pindah bot:</b>\n\
                         • Bot ID: <code>{bid}</code> (@{})\n\
                         • Owner: <code>{owner_id}</code>\n\
                         • CHDB: <code>{chdb}</code>\n\
                         • Plan: <b>{}</b> ({exp_days} hari)\n\
                         • Status: {hot}",
                        escape_html(uname),
                        escape_html(plan)
                    ),
                    None,
                    Some(msg_id),
                    true,
                    None,
                )
                .await;
        }

        "br" if chat_type == "private" => {
            if !mgr.config().is_owner(user_id) {
                return;
            }
            let reply_msg = msg.get("reply_to_message");
            let raw_full = msg.get("text").and_then(|v| v.as_str()).unwrap_or("");
            let bc_html = if let Some(sp_idx) = raw_full.find(|c: char| c.is_whitespace()) {
                let prefix_u16 = raw_full[..sp_idx].encode_utf16().count();
                let extracted = extract_telegram_html_with_offset(msg, prefix_u16);
                markdown_to_telegram_html(&extracted)
            } else {
                String::new()
            };
            if reply_msg.is_none() && bc_html.is_empty() {
                let _ = api
                    .send_html(chat_id, "Berikan teks atau reply ke pesan untuk broadcast.", None, Some(msg_id), true, None)
                    .await;
                return;
            }
            let wait_msg = api
                .send_html(chat_id, "📢 <code>Memulai broadcast...</code>", None, Some(msg_id), true, None)
                .await
                .ok();
            let users = mgr.db().get_users(main_me.id).await.unwrap_or_default();
            let total = users.len();
            let mut ok = 0usize;
            let mut fail = 0usize;
            for uid in users {
                let res = if let Some(rep) = reply_msg {
                    let from_mid = rep.get("message_id").and_then(|v| v.as_i64()).unwrap_or(0);
                    api.copy_message(uid, chat_id, from_mid, false, None, None)
                        .await
                        .map(|_| ())
                } else {
                    api.send_html(uid, &bc_html, None, None, true, None)
                        .await
                        .map(|_| ())
                };
                match res {
                    Ok(_) => ok += 1,
                    Err(e) => {
                        let s = e.to_string();
                        if let Some(secs) = parse_flood_secs(&s) {
                            if secs <= 60 {
                                tokio::time::sleep(Duration::from_secs(secs)).await;
                            }
                        }
                        fail += 1;
                    }
                }
                tokio::time::sleep(Duration::from_millis(45)).await;
            }
            let done_html = format!(
                "<b>📢 Broadcast Selesai</b>\n\n• Berhasil: <code>{ok}</code>\n• Gagal: <code>{fail}</code>\n• Total Pengguna: <code>{total}</code>"
            );
            if let Some(wm) = wait_msg.and_then(|v| v.get("message_id").and_then(|m| m.as_i64())) {
                let _ = api.edit_html(chat_id, wm, &done_html, None, true).await;
            } else {
                let _ = api.send_html(chat_id, &done_html, None, None, true, None).await;
            }
        }

        // ==================== FAKE BUTTON COMMANDS (OWNER ONLY) ====================
        "fake" => {
            if !mgr.config().is_owner(user_id) {
                let _ = api
                    .send_html(chat_id, "❌ Perintah ini hanya dapat digunakan oleh Owner Utama.", None, Some(msg_id), true, None)
                    .await;
                return;
            }
            if args.is_empty() || args.len() > 2 {
                let _ = api
                    .send_html(
                        chat_id,
                        "⚠️ Format salah!\n\n<b>Gunakan:</b>\n<code>/fake &lt;link&gt;</code>\n<code>/fake &lt;id_bot&gt; &lt;link&gt;</code>",
                        None,
                        Some(msg_id),
                        true,
                        None,
                    )
                    .await;
                return;
            }
            let (target_bot_id, link) = if args.len() == 1 {
                (main_me.id, args[0])
            } else {
                match args[0].parse::<i64>() {
                    Ok(bid) => (bid, args[1]),
                    Err(_) => {
                        let _ = api
                            .send_html(chat_id, "❌ <code>id_bot</code> harus berupa angka!", None, Some(msg_id), true, None)
                            .await;
                        return;
                    }
                }
            };
            let _ = mgr.db().set_fake_button(target_bot_id, link).await;
            let _ = api
                .send_html(
                    chat_id,
                    &format!(
                        "✅ <b>Berhasil menambahkan Fake Button!</b>\n\n🤖 <b>Bot ID:</b> <code>{target_bot_id}</code>\n🔗 <b>Link:</b> {}",
                        escape_html(link)
                    ),
                    None,
                    Some(msg_id),
                    true,
                    None,
                )
                .await;
        }

        "cancelfake" | "cancellfake" => {
            if !mgr.config().is_owner(user_id) {
                let _ = api
                    .send_html(chat_id, "❌ Perintah ini hanya dapat digunakan oleh Owner Utama.", None, Some(msg_id), true, None)
                    .await;
                return;
            }
            let Some(bid) = args.first().and_then(|s| s.parse::<i64>().ok()) else {
                let _ = api
                    .send_html(chat_id, "⚠️ Gunakan: <code>/cancelfake &lt;id_bot&gt;</code>", None, Some(msg_id), true, None)
                    .await;
                return;
            };
            let ok = mgr.db().del_fake_button(bid).await.unwrap_or(false);
            let txt = if ok {
                format!("✅ <b>Berhasil menghapus Fake Button</b> untuk Bot ID <code>{bid}</code>.")
            } else {
                format!("❌ Fake Button tidak ditemukan untuk Bot ID <code>{bid}</code>.")
            };
            let _ = api.send_html(chat_id, &txt, None, Some(msg_id), true, None).await;
        }

        "cancelallfake" => {
            if !mgr.config().is_owner(user_id) {
                let _ = api
                    .send_html(chat_id, "❌ Perintah ini hanya dapat digunakan oleh Owner Utama.", None, Some(msg_id), true, None)
                    .await;
                return;
            }
            let n = mgr.db().del_all_fake_button().await.unwrap_or(0);
            let _ = api
                .send_html(
                    chat_id,
                    &format!("✅ <b>Berhasil menghapus seluruh Fake Button</b> ({n} bot dibersihkan)!"),
                    None,
                    Some(msg_id),
                    true,
                    None,
                )
                .await;
        }

        _ => {}
    }
}

// ==================== DEPLOY & COMPENSATION FLOWS ====================

async fn finish_buatbot_deploy(
    mgr: &BotManager,
    user_id: i64,
    mention: &str,
    raw_token: &str,
    api_id: i32,
    api_hash: &str,
) {
    let api = mgr.main_api();
    let token = raw_token.trim();
    if !token.contains(':') {
        let _ = api
            .send_html(user_id, "❌ Format Bot Token tidak valid. Ketik <code>/buatbot</code> untuk mengulang.", None, None, true, None)
            .await;
        return;
    }

    let checking = api
        .send_html(user_id, "<i>🔎 Checking Bot...</i>", None, None, true, None)
        .await
        .ok();

    let test_api = TgBotApi::new(mgr.http().clone(), token.to_string());
    let bot_me = match test_api.get_me().await {
        Ok(m) => m,
        Err(e) => {
            let _ = api
                .send_html(
                    user_id,
                    &format!("<b>❌ ERROR:</b>\n<code>{}</code>", escape_html(&e.to_string())),
                    None,
                    None,
                    true,
                    None,
                )
                .await;
            return;
        }
    };

    if let Some(mid) = checking.and_then(|v| v.get("message_id").and_then(|m| m.as_i64())) {
        let _ = api.delete_message(user_id, mid).await;
    }
    let _ = api
        .send_html(user_id, "<blockquote><b>✅ Bot Ditemukan</b></blockquote>", None, None, true, None)
        .await;

    let plan = mgr.db().get_plan(user_id).await.unwrap_or_else(|_| "fsub".to_string());
    let exp = mgr
        .db()
        .get_expired(user_id)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| Utc::now() + ChronoDuration::days(30));

    let _ = mgr
        .db()
        .add_bot(bot_me.id, api_id, api_hash, token, Some(&bot_me.username))
        .await;
    let _ = mgr.db().add_plan(bot_me.id, &plan).await;
    let _ = mgr.db().add_expired(bot_me.id, exp).await;
    let _ = mgr.db().add_backup_bot(&bot_me.username, bot_me.id).await;
    let _ = mgr.db().set_owner(bot_me.id, user_id).await;
    let _ = mgr
        .db()
        .attach_bot_id_to_latest_grant_tx(user_id, bot_me.id)
        .await;
    let _ = mgr.db().remove_akses(user_id).await;
    let _ = mgr.db().remove_expired(user_id).await;
    let _ = mgr.db().remove_plan(user_id).await;

    // Hot-start immediately in-process (zero VPS restart!)
    let rec = ChildBotRecord {
        bot_id: bot_me.id,
        api_id,
        api_hash: api_hash.to_string(),
        bot_token: token.to_string(),
        username: Some(bot_me.username.clone()),
    };
    if let Err(e) = mgr.start_child_bot(&rec).await {
        warn!(bot_id = bot_me.id, error = %e, "Hot-start child bot gagal");
    }

    let exp_str = exp.with_timezone(&Jakarta).format("%d-%B-%Y").to_string();
    let safe_uname = escape_html(&bot_me.username);
    let safe_fname = escape_html(&bot_me.first_name);

    // Notify & pin in LOG_GRP
    if mgr.config().log_grp != 0 {
        let log_msg = format!(
            "<b>🚀 Bot sudah Aktif</b>\n\n\
             <blockquote><b>🤖 Bot:</b>\n\
             Nama Bot: <a href=\"https://t.me/{safe_uname}\">{safe_fname}</a>\n\
             Username: @{safe_uname}\n\
             Id Bot: <code>{}</code>\n\
             Plan: <b>{}</b>\n\
             Expired: <code>{exp_str}</code></blockquote>\n\n\
             <blockquote><b>👤 User:</b>\n\
             Nama User: {mention}\n\
             Id User: <code>{user_id}</code></blockquote>",
            bot_me.id,
            escape_html(&plan)
        );
        if let Ok(sent) = api
            .send_html(mgr.config().log_grp, &log_msg, None, None, true, None)
            .await
        {
            if let Some(mid) = sent.get("message_id").and_then(|v| v.as_i64()) {
                let _ = api.pin_message(mgr.config().log_grp, mid).await;
            }
        }
    }

    let _ = api
        .send_html(
            user_id,
            &format!(
                "<b>✨ Bot Filesharing kamu sudah aktif sekarang!</b>\n\n\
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
}

async fn start_gantibot_prompt(mgr: &BotManager, main_bot_id: i64, user_id: i64, old_bot_id: i64) {
    let api = mgr.main_api();
    let plan = mgr.db().get_plan(old_bot_id).await.unwrap_or_else(|_| "fsub".to_string());
    let owner = mgr.db().get_owner(old_bot_id).await.ok().flatten();
    let exp_opt = mgr.db().get_expired(old_bot_id).await.ok().flatten();
    let now = Utc::now();

    let (status, exp_info, sisa) = match exp_opt {
        Some(dt) if dt > now => {
            let days = (dt - now).num_days();
            (
                "✅ Belum Expired",
                dt.with_timezone(&Jakarta).format("%d-%B-%Y").to_string(),
                format!("{days} hari lagi"),
            )
        }
        Some(dt) => (
            "❌ Sudah Expired",
            dt.with_timezone(&Jakarta).format("%d-%B-%Y").to_string(),
            "-".to_string(),
        ),
        None => ("❌ Sudah Expired", "-".to_string(), "-".to_string()),
    };

    mgr.set_conv_state(main_bot_id, user_id, ConvState::AwaitGantiBotToken { old_bot_id });
    let _ = api
        .send_html(
            user_id,
            &format!(
                "<b>🔖 Kompensasi bot terbanned</b>\n\n\
                 <blockquote><b>Data bot lama:</b>\n\
                 🆔 ID: <code>{old_bot_id}</code>\n\
                 👑 Owner: <code>{}</code>\n\
                 📦 Plan: <b>{}</b>\n\
                 📅 Expired: <code>{exp_info}</code>\n\
                 📆 Sisa Masa Aktif: <code>{sisa}</code>\n\
                 ⏳ Status: {status}</blockquote>\n\n\
                 <i>Semua data dari bot lama seperti ID owner, plan, expired, dan pengaturan akan dipindahkan otomatis ke bot baru.\n\
                 Silahkan kirim token bot baru.</i>\n\n\
                 <code>/cancel</code> - untuk membatalkan",
                owner.map(|v| v.to_string()).unwrap_or_else(|| "-".into()),
                escape_html(&plan)
            ),
            None,
            None,
            true,
            None,
        )
        .await;
}

async fn finish_gantibot_deploy(mgr: &BotManager, user_id: i64, old_bot_id: i64, raw_token: &str) {
    let api = mgr.main_api();
    let token = raw_token.trim();
    let checking = api
        .send_html(user_id, "<i>🔎 Checking Bot...</i>", None, None, true, None)
        .await
        .ok();

    let test_api = TgBotApi::new(mgr.http().clone(), token.to_string());
    let new_me = match test_api.get_me().await {
        Ok(m) => m,
        Err(e) => {
            let _ = api
                .send_html(user_id, &format!("<b>❌ ERROR:</b>\n<code>{}</code>", escape_html(&e.to_string())), None, None, true, None)
                .await;
            return;
        }
    };

    if let Some(mid) = checking.and_then(|v| v.get("message_id").and_then(|m| m.as_i64())) {
        let _ = api.delete_message(user_id, mid).await;
    }

    let plan = mgr.db().get_plan(old_bot_id).await.unwrap_or_else(|_| "fsub".into());
    let owner = mgr.db().get_owner(old_bot_id).await.ok().flatten().unwrap_or(user_id);
    let exp = mgr
        .db()
        .get_expired(old_bot_id)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| Utc::now() + ChronoDuration::days(30));

    let _ = mgr
        .db()
        .add_bot(
            new_me.id,
            mgr.config().api_id,
            &mgr.config().api_hash,
            token,
            Some(&new_me.username),
        )
        .await;
    let _ = mgr.db().add_plan(new_me.id, &plan).await;
    let _ = mgr.db().add_expired(new_me.id, exp).await;
    let _ = mgr.db().set_owner(new_me.id, owner).await;
    let _ = mgr.db().add_backup_bot(&new_me.username, new_me.id).await;
    let _ = mgr.db().migrate_bot_settings(old_bot_id, new_me.id).await;

    // Hot-stop old bot & remove from DB, then hot-start new bot!
    mgr.stop_child_bot(old_bot_id);
    let _ = mgr.db().remove_bot(old_bot_id).await;

    let rec = ChildBotRecord {
        bot_id: new_me.id,
        api_id: mgr.config().api_id,
        api_hash: mgr.config().api_hash.clone(),
        bot_token: token.to_string(),
        username: Some(new_me.username.clone()),
    };
    let _ = mgr.start_child_bot(&rec).await;

    let exp_str = exp.with_timezone(&Jakarta).format("%d-%B-%Y").to_string();
    let safe_uname = escape_html(&new_me.username);
    let safe_fname = escape_html(&new_me.first_name);

    if mgr.config().log_grp != 0 {
        let log_msg = format!(
            "<b>🚀 Kompensasi bot</b>\n\n\
             <blockquote><b>🤖 Bot Baru:</b>\n\
             Nama: <a href=\"https://t.me/{safe_uname}\">{safe_fname}</a>\n\
             Username: @{safe_uname}\n\
             ID: <code>{}</code>\n\
             Expired: <code>{exp_str}</code></blockquote>\n\n\
             <blockquote><b>👤 Owner:</b>\n\
             ID: <code>{owner}</code>\n\
             Bot Lama: <code>{old_bot_id}</code></blockquote>",
            new_me.id
        );
        if let Ok(sent) = api
            .send_html(mgr.config().log_grp, &log_msg, None, None, true, None)
            .await
        {
            if let Some(mid) = sent.get("message_id").and_then(|v| v.as_i64()) {
                let _ = api.pin_message(mgr.config().log_grp, mid).await;
            }
        }
    }

    let _ = api
        .send_html(
            user_id,
            &format!(
                "<b>✨ Kompensasi bot berhasil &amp; langsung aktif!</b>\n\n\
                 <blockquote>🤖 Bot: @{safe_uname}\n\
                 📦 Plan: <b>{}</b>\n\
                 📅 Expired: <code>{exp_str}</code></blockquote>\n\n\
                 <i>Silakan ketik</i> /start <i>pada bot anda</i> @{safe_uname}",
                escape_html(&plan)
            ),
            None,
            None,
            true,
            None,
        )
        .await;
}

// ==================== SELLER COMMANDS + SALES TRACKING ====================

fn clean_tg_username(raw: &str) -> String {
    raw.trim()
        .trim_start_matches("https://")
        .trim_start_matches("http://")
        .trim_start_matches("t.me/")
        .trim_start_matches("telegram.me/")
        .trim_start_matches('@')
        .split(['/', '?'])
        .next()
        .unwrap_or("")
        .trim()
        .to_string()
}

/// Resolves a Telegram **User** target (`user_id`, `username`) for `/fsub`, `/fsubpro`, `/setowner`.
/// Supports numeric ID, `@username` / `t.me/username` (via `tg_users`, `bot_user_starts`, `seller_records`,
/// `seller_transactions`, `getChat`), inline `text_mention` entity, and reply-to-message!
async fn resolve_user_target(mgr: &BotManager, msg: &Value, raw: &str) -> Option<(i64, String)> {
    let trimmed = raw.trim();
    if let Ok(id) = trimmed.parse::<i64>() {
        if id > 0 {
            return Some((id, String::new()));
        }
    }

    // 1. Check inline `text_mention` entity (Telegram attaches exact `user.id` directly!)
    if let Some(entities) = msg.get("entities").and_then(|v| v.as_array()) {
        for ent in entities {
            if ent.get("type").and_then(|v| v.as_str()) == Some("text_mention") {
                if let Some(uid) = ent.pointer("/user/id").and_then(|v| v.as_i64()).filter(|&u| u > 0) {
                    let uname = ent
                        .pointer("/user/username")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let fname = ent
                        .pointer("/user/first_name")
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    mgr.db().record_tg_user_cached(uid, &uname, fname);
                    return Some((uid, uname));
                }
            }
        }
    }

    // 2. Clean `@username` / `t.me/username` lookup across RAM + MongoDB collections
    let clean = clean_tg_username(trimmed);
    if !clean.is_empty() {
        if let Some((uid, uname)) = mgr.db().find_any_user_id_by_username(&clean).await {
            return Some((uid, uname));
        }
        // Fallback: try Bot API `getChat` (works if Telegram resolves the handle)
        if let Ok(chat) = mgr.main_api().get_chat(json!(format!("@{clean}"))).await {
            if let Some(id) = chat.get("id").and_then(|v| v.as_i64()).filter(|&u| u > 0) {
                let u = chat
                    .get("username")
                    .and_then(|v| v.as_str())
                    .unwrap_or(&clean)
                    .to_string();
                let fname = chat.get("first_name").and_then(|v| v.as_str()).unwrap_or("");
                mgr.db().record_tg_user_cached(id, &u, fname);
                return Some((id, u));
            }
        }
    }
    None
}

/// Resolves a **Child Bot** target (`bot_id`, `bot_username`) for `/exfsub`, `/upgrade`, `/info`, `/keban`, `/setowner`.
/// Supports numeric `bot_id`, `@botusername`, `botusername`, or `https://t.me/botusername` (online OR expired/offline!).
async fn resolve_bot_target(mgr: &BotManager, raw: &str) -> Option<(i64, String)> {
    let trimmed = raw.trim();
    if let Ok(id) = trimmed.parse::<i64>() {
        if id > 0 {
            let uname = mgr
                .get_bot_username(id)
                .or(mgr.db().get_username_by_bot_id(id).await)
                .unwrap_or_default();
            return Some((id, uname));
        }
    }
    let clean = clean_tg_username(trimmed);
    if clean.is_empty() {
        return None;
    }

    // 1. Check running child bots in RAM (case-insensitive)
    for rb in mgr.list_running_bots() {
        if rb.username.eq_ignore_ascii_case(&clean) {
            return Some((rb.bot_id, rb.username));
        }
    }
    // 2. Check all cached bot usernames in RAM (includes expired/offline bots loaded at startup)
    if let Some((bid, uname)) = mgr.find_bot_id_by_username_mem(&clean) {
        return Some((bid, uname));
    }
    // 3. Check MongoDB `bot`, `backup`, and `seller_transactions` collections (case-insensitive)
    if let Some((bid, uname)) = mgr.db().find_bot_by_username(&clean).await {
        return Some((bid, uname));
    }
    // 4. Fallback `getChat`
    if let Ok(chat) = mgr.main_api().get_chat(json!(format!("@{clean}"))).await {
        if let Some(id) = chat.get("id").and_then(|v| v.as_i64()).filter(|&u| u > 0) {
            let u = chat
                .get("username")
                .and_then(|v| v.as_str())
                .unwrap_or(&clean)
                .to_string();
            return Some((id, u));
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
async fn cmd_seller_grant(
    mgr: &BotManager,
    msg: &Value,
    chat_id: i64,
    msg_id: i64,
    seller_id: i64,
    seller_username: &str,
    seller_name: &str,
    plan_cmd: &str,
    args: &[&str],
) {
    let api = mgr.main_api();
    let main_me = mgr.main_me().await;
    if args.is_empty() {
        let _ = api
            .send_html(
                chat_id,
                &format!(
                    "Berikan user_id/username dan durasi (1 - 12 Bulan).\n\n\
                     Contoh:\n<code>/{plan_cmd} 123456789 1</code>\n<code>/{plan_cmd} @username 1</code>\n\
                     Atau reply pesan user: <code>/{plan_cmd} 1</code>"
                ),
                None,
                Some(msg_id),
                true,
                None,
            )
            .await;
        return;
    }

    // Support BOTH `/fsub <user_id/@username> <bulan>` AND replying to a user's message with `/fsub <bulan>`!
    let (target_uid, target_uname, months) = if args.len() == 1 {
        let Ok(m) = args[0].parse::<i64>() else {
            let _ = api
                .send_html(
                    chat_id,
                    &format!("Berikan plan 1 - 12 Bulan\n\nContoh:\n<code>/{plan_cmd} 123456789 1</code>\n<code>/{plan_cmd} @username 1</code>"),
                    None,
                    Some(msg_id),
                    true,
                    None,
                )
                .await;
            return;
        };
        let Some(rep_uid) = msg.pointer("/reply_to_message/from/id").and_then(|v| v.as_i64()).filter(|&u| u > 0) else {
            let _ = api
                .send_html(
                    chat_id,
                    &format!("Berikan plan 1 - 12 Bulan\n\nContoh:\n<code>/{plan_cmd} 123456789 1</code>\n<code>/{plan_cmd} @username 1</code>"),
                    None,
                    Some(msg_id),
                    true,
                    None,
                )
                .await;
            return;
        };
        let rep_uname = msg
            .pointer("/reply_to_message/from/username")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        (rep_uid, rep_uname, m)
    } else {
        let Ok(m) = args[1].parse::<i64>() else {
            let _ = api
                .send_html(chat_id, "❌ Durasi plan harus angka 1 sampai 12 bulan.", None, Some(msg_id), true, None)
                .await;
            return;
        };
        let Some((uid, uname)) = resolve_user_target(mgr, msg, args[0]).await else {
            let clean = clean_tg_username(args[0]);
            let hint = if !clean.is_empty() && clean.parse::<i64>().is_err() {
                format!(
                    "❌ Username <code>@{clean}</code> belum terdeteksi di bot.\n\
                     Minta buyer <b>/start @{}</b> terlebih dahulu, atau gunakan <code>user_id</code> angka.",
                    escape_html(&main_me.username)
                )
            } else {
                "❌ Target tidak ditemukan. Gunakan <code>user_id</code> angka atau <code>@username</code>.".to_string()
            };
            let _ = api
                .send_html(chat_id, &hint, None, Some(msg_id), true, None)
                .await;
            return;
        };
        (uid, uname, m)
    };

    if !(1..=12).contains(&months) {
        let _ = api
            .send_html(chat_id, "❌ Plan duration must be between 1 and 12 months.", None, Some(msg_id), true, None)
            .await;
        return;
    }

    let prev_exp = mgr.db().get_expired(target_uid).await.ok().flatten();
    let had_akses = mgr.db().has_akses(target_uid).await.unwrap_or(false);
    let exp = Utc::now() + ChronoDuration::days(months * 30);

    let _ = mgr.db().add_akses(target_uid).await;
    let _ = mgr.db().add_expired(target_uid, exp).await;
    let _ = mgr.db().add_plan(target_uid, plan_cmd).await;

    // Record in Seller Sales Ledger (`seller_transactions` + `seller_records` + `seller_activities`)
    let tx_res = mgr
        .db()
        .record_sale_transaction(
            seller_id,
            seller_username,
            seller_name,
            target_uid,
            None,
            &target_uname,
            "",
            plan_cmd,
            plan_cmd,
            months,
            prev_exp.map(|d| d.timestamp()),
            had_akses,
            &format!("/{plan_cmd} {target_uid} {months}"),
        )
        .await;

    let exp_fmt = exp.with_timezone(&Jakarta).format("%d-%B-%Y").to_string();
    let (tx_line, kb) = match &tx_res {
        Ok(tx) => (
            format!(
                "\n🧾 <b>ID Transaksi:</b> <code>{}</code> ({})",
                tx.transaction_id,
                format_idr(tx.price)
            ),
            json!({
                "inline_keyboard": [
                    [{"text": "👤 User", "url": format!("tg://user?id={target_uid}")}],
                    [{"text": "✏️ Koreksi / Batal", "callback_data": format!("txadj_menu {}", tx.transaction_id)}]
                ]
            }),
        ),
        Err(_) => (
            String::new(),
            json!({"inline_keyboard": [[{"text": "👤 User", "url": format!("tg://user?id={target_uid}")}]]}),
        ),
    };

    let _ = api
        .send_html(
            chat_id,
            &format!(
                "✅ <b>Done!</b>\n\n\
                 User id: <code>{target_uid}</code>\n\
                 Plan: <b>{plan_cmd}</b> <code>{months} bulan</code>\n\
                 Expired: <code>{exp_fmt}</code>{tx_line}\n\n\
                 Buat di @{}",
                escape_html(&main_me.username)
            ),
            Some(kb),
            Some(msg_id),
            true,
            None,
        )
        .await;

    // Best-effort DM notification to buyer with 1-click WebApp Deploy button
    let webapp_url = mgr.effective_webapp_url().await;
    let buyer_kb = if webapp_url.starts_with("https://") {
        Some(json!({
            "inline_keyboard": [[
                {"text": "🚀 Deploy Bot Sekarang (WebApp)", "web_app": {"url": format!("{webapp_url}/webapp")}}
            ]]
        }))
    } else {
        None
    };
    let _ = api
        .send_html(
            target_uid,
            &format!(
                "🎉 <b>Akses Pembuatan Bot Aktif!</b>\n\n\
                 📦 Paket: <b>{plan_cmd}</b> (<code>{months} bulan</code>)\n\
                 📅 Expired: <code>{exp_fmt}</code>\n\n\
                 Silakan klik tombol <b>Deploy Bot Sekarang (WebApp)</b> di bawah atau ketik <code>/buatbot</code>."
            ),
            buyer_kb,
            None,
            true,
            None,
        )
        .await;

    // Log transaction to LOG_DB
    if mgr.config().log_db != 0 {
        let total_price = tx_res
            .as_ref()
            .map(|t| t.price)
            .unwrap_or_else(|_| {
                let p = if plan_cmd == "fsubpro" {
                    mgr.config().harga_fsub_pro
                } else {
                    mgr.config().harga_fsub
                };
                p * months
            });
        let today = Utc::now().with_timezone(&Jakarta).format("%d-%B-%Y");
        let _ = api
            .send_html(
                mgr.config().log_db,
                &format!(
                    "<b>Data pembelian {plan_cmd}</b>:\n\n\
                     • Plan: <i>{plan_cmd}</i>\n\
                     • Buyer: <code>{target_uid}</code>\n\
                     • Seller: <code>{seller_id}</code> ({})\n\
                     • Tanggal beli: {today}\n\
                     • Expired: {exp_fmt}\n\n\
                     <b>Total harga</b>: {}",
                    escape_html(seller_name),
                    format_idr(total_price)
                ),
                None,
                None,
                true,
                None,
            )
            .await;
    }
}

async fn cmd_seller_extend(
    mgr: &BotManager,
    chat_id: i64,
    msg_id: i64,
    seller_id: i64,
    seller_username: &str,
    seller_name: &str,
    args: &[&str],
) {
    let api = mgr.main_api();
    if args.len() < 2 {
        let _ = api
            .send_html(
                chat_id,
                "Gunakan format:\n<code>/exfsub &lt;bot_id/username&gt; &lt;jumlah_bulan&gt;</code>\n\nContoh:\n<code>/exfsub @jonobot 1</code> atau <code>/exfsub 123456789 2</code>",
                None,
                Some(msg_id),
                true,
                None,
            )
            .await;
        return;
    }
    let Ok(bulan) = args[1].parse::<i64>() else {
        let _ = api
            .send_html(chat_id, "❌ Jumlah bulan harus berupa angka.", None, Some(msg_id), true, None)
            .await;
        return;
    };
    if !(1..=24).contains(&bulan) {
        let _ = api
            .send_html(chat_id, "❌ Jumlah bulan harus 1 sampai 24.", None, Some(msg_id), true, None)
            .await;
        return;
    }
    let Some((bot_id, uname)) = resolve_bot_target(mgr, args[0]).await else {
        let _ = api
            .send_html(
                chat_id,
                "❌ Bot tidak ditemukan di database.\nPastikan username bot benar (contoh: <code>/exfsub @namabot 1</code>) atau gunakan <code>bot_id</code>.",
                None,
                Some(msg_id),
                true,
                None,
            )
            .await;
        return;
    };

    let bot_exists = mgr.db().is_bot_exists(bot_id).await;
    let explast_opt = mgr.db().get_expired(bot_id).await.ok().flatten();
    if !bot_exists && explast_opt.is_none() {
        let _ = api
            .send_html(
                chat_id,
                "Bot ini sudah dihapus permanen (>30 hari expired), silahkan buat ulang /fsub atau /fsubpro",
                None,
                Some(msg_id),
                true,
                None,
            )
            .await;
        return;
    }

    let now = Utc::now();
    let explast = explast_opt.unwrap_or(now);
    let was_expired = explast <= now;
    let plan = mgr.db().get_plan(bot_id).await.unwrap_or_else(|_| "fsub".into());
    let base = explast.max(now);
    let expnow = base + ChronoDuration::days(bulan * 30);
    let _ = mgr.db().add_expired(bot_id, expnow).await;

    // Auto-revive expired/offline child bot immediately (no need to recreate!)
    let revived_note = if bot_exists {
        match mgr.ensure_child_running(bot_id).await {
            Ok(true) if was_expired => "\n• <u>Status Bot:</u> 🟢 <b>Auto aktif kembali</b>",
            Ok(true) => "\n• <u>Status Bot:</u> 🟢 <b>Aktif</b>",
            Ok(false) => "",
            Err(_) => "\n• <u>Status Bot:</u> ⚠️ <i>Masa aktif diperpanjang, cek token bot</i>",
        }
    } else {
        ""
    };

    let buyer_owner_id = mgr.db().get_owner(bot_id).await.ok().flatten().unwrap_or(0);
    let tx_res = mgr
        .db()
        .record_sale_transaction(
            seller_id,
            seller_username,
            seller_name,
            buyer_owner_id,
            Some(bot_id),
            &uname,
            "",
            &plan,
            "exfsub",
            bulan,
            Some(explast.timestamp()),
            false,
            &format!("/exfsub {bot_id} {bulan}"),
        )
        .await;

    let total_harga = tx_res.as_ref().map(|t| t.price).unwrap_or(0);
    let uname_disp = if uname.is_empty() {
        "-".to_string()
    } else {
        format!("@{}", escape_html(&uname))
    };
    let plan_disp = if plan == "fsubpro" {
        "<b><i>Fsub Pro</i></b>"
    } else {
        "<b><i>Fsub</i></b>"
    };
    let exp_old_s = explast.with_timezone(&Jakarta).format("%d-%B-%Y");
    let exp_new_s = expnow.with_timezone(&Jakarta).format("%d-%B-%Y");

    let kb = tx_res.as_ref().ok().map(|tx| {
        json!({
            "inline_keyboard": [[
                {"text": "✏️ Koreksi / Batal", "callback_data": format!("txadj_menu {}", tx.transaction_id)}
            ]]
        })
    });

    let _ = api
        .send_html(
            chat_id,
            &format!(
                "<b>✅ Done</b>\n\n\
                 • <u>Id Bot:</u> <code>{bot_id}</code>\n\
                 • <u>Username Bot:</u> {uname_disp}\n\
                 • <u>Plan:</u> {plan_disp}\n\
                 • <u>Masa aktif ditambah:</u> <code>{bulan} Bulan</code>\n\
                 • <u>Masa aktif awal:</u> <code>{exp_old_s}</code>\n\
                 • <u>Masa aktif sekarang:</u> <code>{exp_new_s}</code>{revived_note}\n\n\
                 <b>Total harga: {}</b>",
                format_idr(total_harga)
            ),
            kb,
            Some(msg_id),
            true,
            None,
        )
        .await;

    // Notify bot owner via child bot & main bot
    if let Ok(Some(owner_id)) = mgr.db().get_owner(bot_id).await {
        let owner_msg = format!(
            "✨ <b>Langganan bot kamu telah diperpanjang!</b>\n\n\
             • <u>Bot:</u> {uname_disp}\n\
             • <u>Paket:</u> {plan_disp}\n\
             • <u>Durasi tambahan:</u> <code>{bulan} Bulan</code>\n\
             • <u>Expired sampai:</u> <code>{exp_new_s}</code>\n\n\
             Terima kasih telah memperpanjang layanan 😊"
        );
        if let Some(child_api) = mgr.get_child_api(bot_id) {
            let _ = child_api
                .send_html(owner_id, &owner_msg, None, None, true, None)
                .await;
        }
        let _ = api
            .send_html(owner_id, &owner_msg, None, None, true, None)
            .await;
    }
}

async fn cmd_seller_upgrade(
    mgr: &BotManager,
    chat_id: i64,
    msg_id: i64,
    seller_id: i64,
    seller_username: &str,
    seller_name: &str,
    args: &[&str],
) {
    let api = mgr.main_api();
    let Some(raw) = args.first() else {
        let _ = api
            .send_html(chat_id, "Berikan bot_id atau username bot.\nContoh: <code>/upgrade 123456</code> atau <code>/upgrade @username</code>", None, Some(msg_id), true, None)
            .await;
        return;
    };
    let Some((bot_id, uname)) = resolve_bot_target(mgr, raw).await else {
        let _ = api
            .send_html(chat_id, "❌ Bot tidak ditemukan.", None, Some(msg_id), true, None)
            .await;
        return;
    };
    let cur = mgr.db().get_plan(bot_id).await.unwrap_or_else(|_| "fsub".into());
    if cur == "fsub" {
        let _ = mgr.db().add_plan(bot_id, "fsubpro").await;
        if let Ok(seller) = mgr.db().ensure_seller(seller_id, seller_username, seller_name).await {
            let _ = mgr
                .db()
                .record_seller_activity(
                    &seller,
                    "upgrade",
                    bot_id,
                    &uname,
                    "",
                    "fsubpro",
                    0,
                    "Success",
                    "Upgrade fsub -> fsubpro",
                )
                .await;
        }
        let _ = api
            .send_html(chat_id, &format!("✅ Bot <code>{bot_id}</code> berhasil di-upgrade ke <b>Fsub Pro</b>"), None, Some(msg_id), true, None)
            .await;
    } else {
        let _ = api
            .send_html(chat_id, &format!("✅ Bot <code>{bot_id}</code> sudah menggunakan plan <b>Fsub Pro</b>"), None, Some(msg_id), true, None)
            .await;
    }
}

async fn cmd_seller_info(mgr: &BotManager, chat_id: i64, msg_id: i64, args: &[&str]) {
    let api = mgr.main_api();
    let Some(raw) = args.first() else {
        let _ = api
            .send_html(chat_id, "Berikan user_id atau username bot.", None, Some(msg_id), true, None)
            .await;
        return;
    };
    let Some((bot_id, uname)) = resolve_bot_target(mgr, raw).await else {
        let _ = api
            .send_html(chat_id, "❌ Bot tidak ditemukan.", None, Some(msg_id), true, None)
            .await;
        return;
    };
    let plan = mgr.db().get_plan(bot_id).await.unwrap_or_else(|_| "fsub".into());
    let owner = mgr.db().get_owner(bot_id).await.ok().flatten();
    let exp_opt = mgr.db().get_expired(bot_id).await.ok().flatten();
    let now = Utc::now();
    let (status, exp_info, sisa) = match exp_opt {
        Some(dt) if dt > now => {
            let days = ((dt - now).num_seconds() as f64 / 86_400.0).ceil() as i64;
            (
                "✅ Belum Expired",
                dt.with_timezone(&Jakarta).format("%d-%B-%Y").to_string(),
                format!("{days} hari lagi"),
            )
        }
        Some(dt) => (
            "❌ Sudah Expired",
            dt.with_timezone(&Jakarta).format("%d-%B-%Y").to_string(),
            "-".to_string(),
        ),
        None => ("❌ Sudah Expired", "-".to_string(), "-".to_string()),
    };
    let uname_disp = if uname.is_empty() {
        "-".to_string()
    } else {
        format!("@{}", escape_html(&uname))
    };
    let online_str = if mgr.is_child_online(bot_id) { "🟢 Online" } else { "⚪ Offline" };
    let _ = api
        .send_html(
            chat_id,
            &format!(
                "<b>ℹ️ Info Bot</b>\n\n\
                 <blockquote>🆔 ID: <code>{bot_id}</code>\n\
                 👤 Username: {uname_disp}\n\
                 👑 Owner: <code>{}</code>\n\
                 📦 Plan: <code>{}</code>\n\
                 📅 Expired: {exp_info}\n\
                 📆 Sisa Masa Aktif: {sisa}\n\
                 🔌 Runtime: {online_str}\n\
                 ⏳ Status: {status}</blockquote>",
                owner.map(|v| v.to_string()).unwrap_or_else(|| "-".into()),
                escape_html(&plan)
            ),
            None,
            Some(msg_id),
            true,
            None,
        )
        .await;
}

async fn cmd_seller_gantibot(
    mgr: &BotManager,
    chat_id: i64,
    msg_id: i64,
    seller_id: i64,
    main_username: &str,
    args: &[&str],
) {
    let api = mgr.main_api();
    let Some(raw) = args.first() else {
        let _ = api
            .send_html(chat_id, "Berikan user_id atau username bot.", None, Some(msg_id), true, None)
            .await;
        return;
    };
    let Some((bot_id, _)) = resolve_bot_target(mgr, raw).await else {
        let _ = api
            .send_html(chat_id, "bot tidak ada di database", None, Some(msg_id), true, None)
            .await;
        return;
    };
    let Ok(Some(exp)) = mgr.db().get_expired(bot_id).await else {
        let _ = api
            .send_html(chat_id, "expired bot tersebut sudah tidak aktif, tidak ada kompensasi", None, Some(msg_id), true, None)
            .await;
        return;
    };
    let now = Utc::now();
    let is_exp = exp <= now;
    let status = if is_exp { "❌ Sudah Expired" } else { "✅ Belum Expired" };
    let exp_info = exp.with_timezone(&Jakarta).format("%d-%B-%Y").to_string();
    let sisa = if !is_exp {
        format!("{} hari lagi", (exp - now).num_days().max(0))
    } else {
        "0 hari".to_string()
    };
    let plan = mgr.db().get_plan(bot_id).await.unwrap_or_else(|_| "fsub".into());
    let owner = mgr.db().get_owner(bot_id).await.ok().flatten();

    let kb = json!({
        "inline_keyboard": [[{
            "text": "Ganti bot",
            "url": format!("https://t.me/{main_username}?start=gantibot{bot_id}-{seller_id}")
        }]]
    });
    let _ = api
        .send_html(
            chat_id,
            &format!(
                "<b>🔖 Kompensasi bot terbanned</b>\n\n\
                 <blockquote><b>ℹ️ Info Bot terbanned</b>\n\
                 🆔 ID: <code>{bot_id}</code>\n\
                 👑 Owner: <code>{}</code>\n\
                 📦 Plan: <code>{}</code>\n\
                 📅 Expired: {exp_info}\n\
                 📆 Sisa Masa Aktif: {sisa}\n\
                 ⏳ Status: {status}</blockquote>\n\n\
                 <i>Silahkan tekan tombol dibawah ini lalu kirim bot token yang baru.</i>",
                owner.map(|v| v.to_string()).unwrap_or_else(|| "-".into()),
                escape_html(&plan)
            ),
            Some(kb),
            Some(msg_id),
            true,
            None,
        )
        .await;
}

async fn cmd_setowner(mgr: &BotManager, msg: &Value, chat_id: i64, msg_id: i64, args: &[&str]) {
    let api = mgr.main_api();
    if args.len() < 2 {
        let _ = api
            .send_html(chat_id, "<code>/setowner bot_id/@bot owner_id/@user</code>", None, Some(msg_id), true, None)
            .await;
        return;
    }
    let Some((bot_id, _)) = resolve_bot_target(mgr, args[0]).await else {
        let _ = api
            .send_html(chat_id, "❌ Bot tidak ditemukan.", None, Some(msg_id), true, None)
            .await;
        return;
    };
    let Some((owner_id, _)) = resolve_user_target(mgr, msg, args[1]).await else {
        let _ = api
            .send_html(chat_id, "❌ Owner ID tidak valid.", None, Some(msg_id), true, None)
            .await;
        return;
    };
    let _ = mgr.db().set_owner(bot_id, owner_id).await;
    let _ = api
        .send_html(
            chat_id,
            &format!("✅ <b>Owner Berhasil Diupdate</b>\n\n• Id Bot: <code>{bot_id}</code>\n• Id Owner: <code>{owner_id}</code>"),
            None,
            Some(msg_id),
            true,
            None,
        )
        .await;
}

#[allow(clippy::too_many_arguments)]
async fn cmd_mysales(
    mgr: &BotManager,
    chat_id: i64,
    msg_id: i64,
    seller_id: i64,
    seller_username: &str,
    seller_name: &str,
    is_private: bool,
    main_bot_username: &str,
) {
    let api = mgr.main_api();
    if let Err(e) = mgr
        .db()
        .ensure_seller(seller_id, seller_username, seller_name)
        .await
    {
        warn!(seller_id, error = %e, "ensure_seller gagal pada /mysales");
    }
    let det = match mgr.db().get_seller_detail_by_tg_id(seller_id).await {
        Ok(Some(d)) => d,
        Ok(None) => {
            let _ = api
                .send_html(
                    chat_id,
                    "ℹ️ Belum ada catatan penjualan untuk akun kamu.",
                    None,
                    Some(msg_id),
                    true,
                    None,
                )
                .await;
            return;
        }
        Err(e) => {
            warn!(seller_id, error = %e, "get_seller_detail_by_tg_id gagal pada /mysales");
            let _ = api
                .send_html(
                    chat_id,
                    &format!("⚠️ Gagal memuat data penjualan: <code>{}</code>", escape_html(&e.to_string())),
                    None,
                    Some(msg_id),
                    true,
                    None,
                )
                .await;
            return;
        }
    };
    let pending_line = match &det.pending_settlement {
        Some(stl) => format!(
            "\n⏳ <b>Setoran Pending:</b> <code>{}</code> ({})",
            stl.settlement_id,
            format_idr(stl.amount)
        ),
        None => String::new(),
    };
    let web_url = mgr.effective_webapp_url().await;
    let mut rows = Vec::new();
    if is_private && web_url.starts_with("https://") {
        // Telegram only allows `web_app` inline buttons in private chats
        rows.push(vec![json!({
            "text": "📊 Buka Dashboard Seller",
            "web_app": { "url": format!("{web_url}/seller-webapp") }
        })]);
    } else if !is_private && !main_bot_username.is_empty() {
        // In groups, deep-link to PM `/start mysales` which opens the WebApp button
        rows.push(vec![json!({
            "text": "📊 Buka Dashboard Seller (PM Bot)",
            "url": format!("https://t.me/{main_bot_username}?start=mysales")
        })]);
    }
    let kb = if rows.is_empty() {
        None
    } else {
        Some(json!({ "inline_keyboard": rows }))
    };

    if let Err(e) = api
        .send_html(
            chat_id,
            &format!(
                "📊 <b>Laporan Penjualan Seller ({})</b>\n\n\
                 • <b>Total Transaksi:</b> <code>{}</code> (Fsub: {} | Pro: {})\n\
                 • <b>Omzet Hari Ini:</b> <code>{}</code>\n\
                 • <b>Omzet Bulan Ini:</b> <code>{}</code> ({} trx)\n\
                 • <b>Total Omzet:</b> <code>{}</code>\n\
                 • <b>Sudah Disetor:</b> <code>{}</code>\n\
                 • <b>Tagihan Belum Setor:</b> <b><code>{}</code></b> ({} trx){pending_line}\n\n\
                 💡 Ketik <code>/setor</code> untuk mengajukan setoran ke Owner.",
                escape_html(&det.seller.seller_id),
                det.success_count,
                det.fsub_sold,
                det.fsubpro_sold,
                format_idr(det.today_revenue),
                format_idr(det.month_revenue),
                det.month_transactions,
                format_idr(det.total_revenue),
                format_idr(det.seller.paid_amount),
                format_idr(det.unpaid_amount),
                det.unpaid_tx_count,
            ),
            kb,
            Some(msg_id),
            true,
            None,
        )
        .await
    {
        warn!(chat_id, seller_id, error = %e, "Gagal mengirim balasan /mysales");
    }
}

async fn cmd_setor(mgr: &BotManager, chat_id: i64, msg_id: i64, seller_id: i64) {
    let api = mgr.main_api();
    match mgr.db().create_settlement_request(seller_id).await {
        Ok(stl) => {
            let _ = api
                .send_html(
                    chat_id,
                    &format!(
                        "✅ <b>Permintaan Setoran Terkirim!</b>\n\n\
                         • <b>ID:</b> <code>{}</code>\n\
                         • <b>Periode:</b> <code>{}</code> s/d <code>{}</code>\n\
                         • <b>Jumlah Transaksi:</b> <code>{}</code>\n\
                         • <b>Total Setoran:</b> <b><code>{}</code></b>\n\n\
                         Menunggu konfirmasi Owner.",
                        stl.settlement_id,
                        stl.period_start,
                        stl.period_end,
                        stl.tx_count,
                        format_idr(stl.amount)
                    ),
                    None,
                    Some(msg_id),
                    true,
                    None,
                )
                .await;

            // Notify primary Owner with inline Approve / Reject buttons
            let kb = json!({
                "inline_keyboard": [[
                    {"text": "✅ Konfirmasi Lunas", "callback_data": format!("stl_ok {}", stl.settlement_id)},
                    {"text": "❌ Tolak", "callback_data": format!("stl_no {}", stl.settlement_id)}
                ]]
            });
            let _ = api
                .send_html(
                    mgr.config().primary_owner_id,
                    &format!(
                        "💸 <b>Permintaan Setoran Seller Baru</b>\n\n\
                         • <b>ID:</b> <code>{}</code>\n\
                         • <b>Seller:</b> {} (<code>{}</code>)\n\
                         • <b>Periode:</b> <code>{}</code> – <code>{}</code>\n\
                         • <b>Transaksi:</b> <code>{}</code>\n\
                         • <b>Nominal:</b> <b><code>{}</code></b>",
                        stl.settlement_id,
                        escape_html(&stl.seller_name),
                        stl.seller_id,
                        stl.period_start,
                        stl.period_end,
                        stl.tx_count,
                        format_idr(stl.amount)
                    ),
                    Some(kb),
                    None,
                    true,
                    None,
                )
                .await;
        }
        Err(e) => {
            let _ = api
                .send_html(chat_id, &format!("⚠️ {}", escape_html(&e.to_string())), None, Some(msg_id), true, None)
                .await;
        }
    }
}

async fn cmd_user_status(mgr: &BotManager, chat_id: i64, msg_id: i64, user_id: i64, mention: &str) {
    let api = mgr.main_api();
    let bot_ids = mgr.db().get_bots_by_owner(user_id).await.unwrap_or_default();
    let has_akses = mgr.db().has_akses(user_id).await.unwrap_or(false);
    let mut lines = vec![format!("👤 <b>Status Akun {mention}</b>\n🆔 ID: <code>{user_id}</code>\n")];

    if has_akses {
        let plan = mgr.db().get_plan(user_id).await.unwrap_or_else(|_| "fsub".into());
        let exp = mgr
            .db()
            .get_expired(user_id)
            .await
            .ok()
            .flatten()
            .map(|d| d.with_timezone(&Jakarta).format("%d-%B-%Y").to_string())
            .unwrap_or_else(|| "-".into());
        lines.push(format!(
            "🎟️ <b>Slot Akses Siap Deploy:</b> Plan <b>{plan}</b> (Exp: <code>{exp}</code>)\nKetik <code>/buatbot</code> untuk mengaktifkan bot!"
        ));
    }

    if bot_ids.is_empty() && !has_akses {
        lines.push("ℹ️ Kamu belum memiliki bot FileSharing aktif.".to_string());
    } else if !bot_ids.is_empty() {
        lines.push(format!("🤖 <b>Bot Aktif ({}):</b>", bot_ids.len()));
        for bid in bot_ids {
            let uname = mgr
                .get_bot_username(bid)
                .or(mgr.db().get_username_by_bot_id(bid).await)
                .map(|u| format!("@{u}"))
                .unwrap_or_else(|| format!("<code>{bid}</code>"));
            let plan = mgr.db().get_plan(bid).await.unwrap_or_else(|_| "fsub".into());
            let exp = mgr
                .db()
                .get_expired(bid)
                .await
                .ok()
                .flatten()
                .map(|d| d.with_timezone(&Jakarta).format("%d-%B-%Y").to_string())
                .unwrap_or_else(|| "-".into());
            let st = if mgr.is_child_online(bid) { "🟢" } else { "⚪" };
            lines.push(format!("• {st} {uname} — <b>{plan}</b> (Exp: <code>{exp}</code>)"));
        }
    }

    let _ = api
        .send_html(chat_id, &lines.join("\n"), None, Some(msg_id), true, None)
        .await;
}

// ==================== CALLBACK HANDLERS ====================

async fn handle_main_callback(mgr: &BotManager, cb: &Value) {
    let cb_id = cb.get("id").and_then(|v| v.as_str()).unwrap_or("");
    let data = cb.get("data").and_then(|v| v.as_str()).unwrap_or("");
    let actor_id = cb.pointer("/from/id").and_then(|v| v.as_i64()).unwrap_or(0);
    let actor_uname = cb.pointer("/from/username").and_then(|v| v.as_str()).unwrap_or("");
    let actor_fname = cb.pointer("/from/first_name").and_then(|v| v.as_str()).unwrap_or("");
    mgr.db().record_tg_user_cached(actor_id, actor_uname, actor_fname);
    let actor_fname = cb
        .pointer("/from/first_name")
        .and_then(|v| v.as_str())
        .unwrap_or("User");
    let actor_lname = cb.pointer("/from/last_name").and_then(|v| v.as_str());
    let chat_id = cb
        .pointer("/message/chat/id")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let msg_id = cb
        .pointer("/message/message_id")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let api = mgr.main_api();
    let main_me = mgr.main_me().await;

    if data == "tutup" || data == "owner_panel_close" {
        api.answer_callback(cb_id, "", false).await;
        let _ = api.delete_message(chat_id, msg_id).await;
        return;
    }

    if data == "owner_panel_refresh" {
        if !mgr.config().is_owner(actor_id) {
            api.answer_callback(cb_id, "Khusus Owner.", true).await;
            return;
        }
        api.answer_callback(cb_id, "Memperbarui statistik...", false).await;
        let is_priv = cb
            .pointer("/message/chat/type")
            .and_then(|v| v.as_str())
            .map(|t| t == "private")
            .unwrap_or(false);
        let (html, kb) = build_owner_panel(mgr, is_priv).await;
        let _ = api.edit_html(chat_id, msg_id, &html, Some(kb), true).await;
        return;
    }

    if data == "cb_tutor" {
        api.answer_callback(cb_id, "", false).await;
        let kb = json!({
            "inline_keyboard": [
                [
                    {"text": "Tutorial", "url": &mgr.config().tutorial_url},
                    {"text": "Support", "url": format!("https://t.me/{}", mgr.config().support_username)}
                ],
                [{"text": "Kembali", "callback_data": "back_start"}]
            ]
        });
        let _ = api
            .edit_html(
                chat_id,
                msg_id,
                &format!(
                    "Berikut ini adalah Tutorial cara pembuatan dan penggunaan <b>{}.</b>",
                    escape_html(&mgr.config().brand_name)
                ),
                Some(kb),
                true,
            )
            .await;
        return;
    }

    if data == "back_start" {
        api.answer_callback(cb_id, "", false).await;
        let mention = user_mention_html(actor_id, actor_fname, actor_lname);
        let html = render_start_msg(mgr, &mention, &main_me.username);
        let webapp_url = mgr.effective_webapp_url().await;
        let _ = api
            .edit_html(
                chat_id,
                msg_id,
                &html,
                Some(start_keyboard(&mgr.config().support_username, &webapp_url)),
                true,
            )
            .await;
        return;
    }

    if data == "start_payment" {
        api.answer_callback(cb_id, "", false).await;
        let brand = escape_html(&mgr.config().brand_name);
        let prices = mgr.db().get_plan_prices().await;
        let msg = format!(
            "🐣 <b><u>{brand}</u></b>\n\n\
             🤖 <b>{brand}</b> adalah Bot Filesharing Deployer yang berguna untuk mempermudah anda dalam membuat dan mengkonfigurasi bot FileSharing.\n\n\
             💎 <b>Plan?</b>\n\
             <b>{brand}</b> memiliki dua plan yaitu:\n\
             1. <b>Fsub</b> ({}/bln) > maksimal 2 button/fsub.\n\
             2. <b>Fsub Pro</b> ({}/bln) > button/fsub Unlimited + List Mode + Custom Button + Mode VVIP + Konten Editor.\n\n\
             ❓ <b>Tutorial</b>\n\
             Jika anda tidak mengerti cara pembuatannya bisa dilihat 👉 <a href=\"{}\">disini</a>\n\n\
             ↪️ <b>Kebijakan pengembalian</b>\n\
             Setelah melakukan pembayaran, dan jika Anda belum mendapatkan produk dari pesanan yang Anda buat, Anda memiliki <b>2 hari</b> hak penggantian/pengembalian.\n\n\
             🙋‍♂️ <b>Bantuan</b>\n\
             • Hubungi Customer Service pada button start bot\n\
             • Bertanya ke grup support @{}\n\n\
             👉🏻 Tekan <b>tombol hijau</b> untuk melanjutkan pembayaran, jika tidak, batalkan.",
            format_idr(prices.fsub),
            format_idr(prices.fsubpro),
            escape_html(&mgr.config().tutorial_url),
            escape_html(&mgr.config().support_username)
        );
        let kb = json!({
            "inline_keyboard": [
                [{"text": "✅ Setuju & Lanjutkan", "callback_data": "start_buy_admin_random"}],
                [{"text": "❌ Batalkan", "callback_data": "back_start"}]
            ]
        });
        let _ = api.edit_html(chat_id, msg_id, &msg, Some(kb), true).await;
        return;
    }

    if data == "start_buy_admin_random" {
        api.answer_callback(cb_id, "", false).await;
        let admins = mgr.config().admin_ids_vec();
        let chosen = if admins.is_empty() {
            mgr.config().primary_owner_id
        } else {
            admins[rand::rng().random_range(0..admins.len())]
        };
        let kb = json!({
            "inline_keyboard": [
                [{"text": "👮‍♂️ Admin", "url": format!("tg://user?id={chosen}")}],
                [{"text": "Kembali", "callback_data": "start_payment"}]
            ]
        });
        let _ = api
            .edit_html(
                chat_id,
                msg_id,
                &format!(
                    "👨🏻‍💻 Silahkan hubungi admin dibawah ini untuk order <b>{}</b>.",
                    escape_html(&mgr.config().brand_name)
                ),
                Some(kb),
                true,
            )
            .await;
        return;
    }

    if data == "cb_about" {
        api.answer_callback(cb_id, "", false).await;
        let brand = escape_html(&mgr.config().brand_name);
        let text = format!(
            "🤖 Tentang <b>{brand}.</b>\n\n\
             <i>{brand} adalah bot File Sharing!!</i>\n\n\
             <b>Apa itu File Sharing??</b>\n\n\
             <i>File Sharing adalah bot untuk mengelola Grup/Channel anda, yang dapat merubah konten menjadi link join, yang berfungsi untuk menambah member pada Channel/Grup anda.</i>\n\n\
             Dengan <b>{brand}</b>, Anda dapat melakukan:\n\
             • Membuat bot File Sharing dengan mudah &amp; instan.\n\
             • Tanpa memikirkan server karena menggunakan server Rust super ringan.\n\
             • Mengatur button/fsub, list admin, protect, broadcast, batch, genlink.\n\
             • Custom Start Text, Custom Button Text, List Mode, Mode VVIP, Konten Editor, Font Generator (40 font).\n\n\
             <i>...Dan masih banyak lagi!</i>"
        );
        let kb = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": "back_start"}]]});
        let _ = api.edit_html(chat_id, msg_id, &text, Some(kb), true).await;
        return;
    }

    // ==================== SELLER CORRECTION / CANCEL (`txadj_*`) ====================
    if let Some(tx_id) = data.strip_prefix("txadj_menu ") {
        let Ok(Some(tx)) = mgr.db().get_transaction(tx_id).await else {
            api.answer_callback(cb_id, "Transaksi tidak ditemukan.", true).await;
            return;
        };
        if actor_id != tx.seller_telegram_id && !mgr.config().is_owner(actor_id) {
            api.answer_callback(
                cb_id,
                "⛔ Hanya seller yang membuat transaksi ini yang bisa koreksi/batal.",
                true,
            )
            .await;
            return;
        }
        if tx.status != "Success" {
            api.answer_callback(cb_id, "Transaksi ini sudah dibatalkan/tidak aktif.", true)
                .await;
            return;
        }
        api.answer_callback(cb_id, "", false).await;
        let mut rows = vec![
            vec![
                json!({"text": "1 bln", "callback_data": format!("txadj_months {tx_id} 1")}),
                json!({"text": "2 bln", "callback_data": format!("txadj_months {tx_id} 2")}),
                json!({"text": "3 bln", "callback_data": format!("txadj_months {tx_id} 3")}),
                json!({"text": "6 bln", "callback_data": format!("txadj_months {tx_id} 6")}),
                json!({"text": "12 bln", "callback_data": format!("txadj_months {tx_id} 12")}),
            ],
            vec![json!({"text": "🗑️ Batalkan Transaksi", "callback_data": format!("txadj_cancel {tx_id}")})],
            vec![json!({"text": "🔙 Tutup Menu Koreksi", "callback_data": format!("txadj_back {tx_id}")})],
        ];
        rows.retain(|r| !r.is_empty());
        let _ = api
            .edit_reply_markup(chat_id, msg_id, json!({ "inline_keyboard": rows }))
            .await;
        return;
    }

    if let Some(tx_id) = data.strip_prefix("txadj_back ") {
        let Ok(Some(tx)) = mgr.db().get_transaction(tx_id).await else {
            api.answer_callback(cb_id, "", false).await;
            return;
        };
        if actor_id != tx.seller_telegram_id && !mgr.config().is_owner(actor_id) {
            api.answer_callback(cb_id, "⛔ Bukan transaksi kamu.", true).await;
            return;
        }
        api.answer_callback(cb_id, "", false).await;
        let kb = json!({
            "inline_keyboard": [
                [{"text": "👤 User", "url": format!("tg://user?id={}", tx.target_user_id)}],
                [{"text": "✏️ Koreksi / Batal", "callback_data": format!("txadj_menu {tx_id}")}]
            ]
        });
        let _ = api.edit_reply_markup(chat_id, msg_id, kb).await;
        return;
    }

    if let Some(tx_id) = data.strip_prefix("txadj_cancel ") {
        let Ok(Some(tx)) = mgr.db().get_transaction(tx_id).await else {
            api.answer_callback(cb_id, "Transaksi tidak ditemukan.", true).await;
            return;
        };
        if actor_id != tx.seller_telegram_id && !mgr.config().is_owner(actor_id) {
            api.answer_callback(cb_id, "⛔ Hanya seller pembuat transaksi yang bisa membatalkan.", true)
                .await;
            return;
        }
        if tx.status != "Success" {
            api.answer_callback(cb_id, "Transaksi sudah dibatalkan sebelumnya.", true)
                .await;
            return;
        }

        // If buyer has NOT deployed the bot yet (still has pending akses on /fsub or /fsubpro), auto-undo instantly!
        let still_undeployed = (tx.command == "fsub" || tx.command == "fsubpro")
            && mgr.db().has_akses(tx.target_user_id).await.unwrap_or(false);

        if still_undeployed || mgr.config().is_owner(actor_id) {
            let _ = mgr.db().set_transaction_status(&tx.transaction_id, "Cancelled").await;
            if let Some(prev_ts) = tx.prev_date_end_ts {
                if let Some(dt) = chrono::DateTime::from_timestamp(prev_ts, 0) {
                    let _ = mgr.db().add_expired(tx.target_user_id, dt).await;
                }
            } else {
                let _ = mgr.db().remove_expired(tx.target_user_id).await;
            }
            if !tx.had_akses_before && (tx.command == "fsub" || tx.command == "fsubpro") {
                let _ = mgr.db().remove_akses(tx.target_user_id).await;
            }
            let _ = mgr
                .db()
                .create_adjustment(&tx, "cancel", 0, "Dibatalkan seller (belum deploy)", "AutoUndone", chat_id, msg_id)
                .await;
            api.answer_callback(cb_id, "✅ Transaksi dibatalkan otomatis & akses dicabut!", true)
                .await;
            let _ = api
                .edit_html(
                    chat_id,
                    msg_id,
                    &format!(
                        "🚫 <b>Transaksi Dibatalkan</b>\n\n• ID: <code>{}</code>\n• Target: <code>{}</code>\n• Status: <b>Auto-Undo (Tagihan Rp 0)</b>",
                        tx.transaction_id, tx.target_user_id
                    ),
                    None,
                    true,
                )
                .await;
        } else {
            // Bot already deployed / extended -> create Pending Adjustment for Owner approval!
            if let Ok(adj) = mgr
                .db()
                .create_adjustment(&tx, "cancel", 0, "Permintaan batal seller (bot sudah aktif)", "Pending", chat_id, msg_id)
                .await
            {
                api.answer_callback(
                    cb_id,
                    "📨 Bot sudah aktif — permintaan pembatalan dikirim ke Owner untuk disetujui.",
                    true,
                )
                .await;
                let kb = json!({
                    "inline_keyboard": [[
                        {"text": "✅ Setujui Batal", "callback_data": format!("adj_ok {}", adj.adjustment_id)},
                        {"text": "❌ Tolak", "callback_data": format!("adj_no {}", adj.adjustment_id)}
                    ]]
                });
                let _ = api
                    .send_html(
                        mgr.config().primary_owner_id,
                        &format!(
                            "📝 <b>Permintaan Pembatalan Transaksi ({})</b>\n\n\
                             • Transaksi: <code>{}</code>\n\
                             • Seller: {} (<code>{}</code>)\n\
                             • Target: <code>{}</code> ({} — {} bln, {})",
                            adj.adjustment_id,
                            tx.transaction_id,
                            escape_html(&tx.seller_name),
                            tx.seller_id,
                            tx.target_user_id,
                            tx.plan,
                            tx.months,
                            format_idr(tx.price)
                        ),
                        Some(kb),
                        None,
                        true,
                        None,
                    )
                    .await;
            }
        }
        return;
    }

    if let Some(rest) = data.strip_prefix("txadj_months ") {
        let mut sp = rest.split_whitespace();
        let (Some(tx_id), Some(m_str)) = (sp.next(), sp.next()) else {
            return;
        };
        let Ok(new_m) = m_str.parse::<i64>() else {
            return;
        };
        let Ok(Some(tx)) = mgr.db().get_transaction(tx_id).await else {
            api.answer_callback(cb_id, "Transaksi tidak ditemukan.", true).await;
            return;
        };
        if actor_id != tx.seller_telegram_id && !mgr.config().is_owner(actor_id) {
            api.answer_callback(cb_id, "⛔ Hanya seller pembuat transaksi yang bisa mengoreksi.", true)
                .await;
            return;
        }
        if new_m == tx.months {
            api.answer_callback(cb_id, "Durasi sudah sama.", true).await;
            return;
        }
        let still_undeployed = (tx.command == "fsub" || tx.command == "fsubpro")
            && mgr.db().has_akses(tx.target_user_id).await.unwrap_or(false);

        // Auto-apply immediately if undeployed OR increasing months OR Owner
        if still_undeployed || new_m > tx.months || mgr.config().is_owner(actor_id) {
            if let Ok(updated) = mgr.db().edit_transaction_months(&tx.transaction_id, new_m).await {
                let st_lbl = if new_m > tx.months { "AutoUpgraded" } else { "AutoUndone" };
                let _ = mgr
                    .db()
                    .create_adjustment(&tx, "change_months", new_m, "Koreksi durasi bulan", st_lbl, chat_id, msg_id)
                    .await;
                api.answer_callback(cb_id, &format!("✅ Durasi diubah ke {new_m} bulan!"), true)
                    .await;
                let kb = json!({
                    "inline_keyboard": [
                        [{"text": "👤 User", "url": format!("tg://user?id={}", updated.target_user_id)}],
                        [{"text": "✏️ Koreksi / Batal", "callback_data": format!("txadj_menu {}", updated.transaction_id)}]
                    ]
                });
                let _ = api
                    .edit_html(
                        chat_id,
                        msg_id,
                        &format!(
                            "✅ <b>Transaksi Dikoreksi!</b>\n\n\
                             • ID: <code>{}</code>\n\
                             • Target: <code>{}</code>\n\
                             • Plan: <b>{}</b> <code>{} bulan</code>\n\
                             • Total Baru: <b>{}</b>",
                            updated.transaction_id,
                            updated.target_user_id,
                            updated.plan,
                            updated.months,
                            format_idr(updated.price)
                        ),
                        Some(kb),
                        true,
                    )
                    .await;
            }
        } else if let Ok(adj) = mgr
            .db()
            .create_adjustment(&tx, "change_months", new_m, "Pengurangan durasi (bot sudah aktif)", "Pending", chat_id, msg_id)
            .await
        {
            api.answer_callback(
                cb_id,
                "📨 Pengurangan bulan pada bot aktif memerlukan persetujuan Owner (sudah dikirim).",
                true,
            )
            .await;
            let kb = json!({
                "inline_keyboard": [[
                    {"text": "✅ Setujui Koreksi", "callback_data": format!("adj_ok {}", adj.adjustment_id)},
                    {"text": "❌ Tolak", "callback_data": format!("adj_no {}", adj.adjustment_id)}
                ]]
            });
            let _ = api
                .send_html(
                    mgr.config().primary_owner_id,
                    &format!(
                        "📝 <b>Permintaan Koreksi Durasi ({})</b>\n\n\
                         • Transaksi: <code>{}</code>\n\
                         • Seller: {}\n\
                         • Target: <code>{}</code>\n\
                         • Ubah: <code>{} bln</code> → <code>{new_m} bln</code>",
                        adj.adjustment_id,
                        tx.transaction_id,
                        escape_html(&tx.seller_name),
                        tx.target_user_id,
                        tx.months
                    ),
                    Some(kb),
                    None,
                    true,
                    None,
                )
                .await;
        }
        return;
    }

    // ==================== OWNER APPROVAL CALLBACKS (`adj_ok/no`, `stl_ok/no`) ====================
    if let Some(adj_id) = data.strip_prefix("adj_ok ").or_else(|| data.strip_prefix("adj_no ")) {
        if !mgr.config().is_owner(actor_id) {
            api.answer_callback(cb_id, "⛔ Hanya Owner.", true).await;
            return;
        }
        let approve = data.starts_with("adj_ok ");
        match mgr.db().resolve_adjustment(adj_id, approve).await {
            Ok(adj) => {
                api.answer_callback(cb_id, "✅ Diproses!", false).await;
                let _ = api
                    .edit_html(
                        chat_id,
                        msg_id,
                        &format!(
                            "{} <b>Adjustment {} — {}</b>\nTransaksi: <code>{}</code>",
                            if approve { "✅" } else { "❌" },
                            adj.adjustment_id,
                            adj.status,
                            adj.transaction_id
                        ),
                        None,
                        true,
                    )
                    .await;
            }
            Err(e) => {
                api.answer_callback(cb_id, &e.to_string(), true).await;
            }
        }
        return;
    }

    if let Some(stl_id) = data
        .strip_prefix("stl_ok ")
        .or_else(|| data.strip_prefix("stl_ok_"))
        .or_else(|| data.strip_prefix("stl_no "))
        .or_else(|| data.strip_prefix("stl_no_"))
    {
        if !mgr.config().is_owner(actor_id) {
            api.answer_callback(cb_id, "⛔ Hanya Owner.", true).await;
            return;
        }
        let approve = data.starts_with("stl_ok");
        match mgr.db().resolve_settlement(stl_id, approve).await {
            Ok(stl) => {
                api.answer_callback(cb_id, "✅ Diproses!", false).await;
                let _ = api
                    .edit_html(
                        chat_id,
                        msg_id,
                        &format!(
                            "{} <b>Setoran {} — {}</b>\nSeller: {} ({})",
                            if approve { "✅" } else { "❌" },
                            stl.settlement_id,
                            stl.status,
                            escape_html(&stl.seller_name),
                            format_idr(stl.amount)
                        ),
                        None,
                        true,
                    )
                    .await;
                let _ = api
                    .send_html(
                        stl.seller_telegram_id,
                        &format!(
                            "{} Setoran kamu <code>{}</code> ({}) telah <b>{}</b> oleh Owner.",
                            if approve { "✅" } else { "❌" },
                            stl.settlement_id,
                            format_idr(stl.amount),
                            stl.status
                        ),
                        None,
                        None,
                        true,
                        None,
                    )
                    .await;
            }
            Err(e) => {
                api.answer_callback(cb_id, &e.to_string(), true).await;
            }
        }
    }
}

fn parse_flood_secs(s: &str) -> Option<u64> {
    let idx = s.find("FLOOD_WAIT_")?;
    let digits: String = s[idx + 11..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits.parse().ok()
}

// ==================== OWNER CONTROL PANEL (`/owner`) ====================

#[derive(Default)]
struct OwnerHostStats {
    os_name: String,
    cpu_cores: usize,
    cpu_pct: f64,
    load_avg: String,
    ram_total_gb: f64,
    ram_used_gb: f64,
    ram_pct: f64,
    swap_total_gb: f64,
    swap_used_gb: f64,
    proc_rss_mb: f64,
    disk_total_gb: f64,
    disk_used_gb: f64,
    disk_avail_gb: f64,
    disk_pct: f64,
    host_uptime_secs: u64,
}

fn collect_owner_host_stats() -> OwnerHostStats {
    let cpu_cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let mut s = OwnerHostStats {
        os_name: format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
        cpu_cores,
        load_avg: "-".to_string(),
        ..Default::default()
    };

    if let Ok(os_rel) = std::fs::read_to_string("/etc/os-release") {
        for line in os_rel.lines() {
            if let Some(pretty) = line.strip_prefix("PRETTY_NAME=") {
                s.os_name = pretty.trim_matches('"').to_string();
                break;
            }
        }
    }

    if let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo") {
        let mut total_kb = 0.0_f64;
        let mut avail_kb = 0.0_f64;
        let mut swap_total_kb = 0.0_f64;
        let mut swap_free_kb = 0.0_f64;
        for line in meminfo.lines() {
            let first_num = |rest: &str| -> f64 {
                rest.split_whitespace()
                    .next()
                    .and_then(|v| v.parse::<f64>().ok())
                    .unwrap_or(0.0)
            };
            if let Some(r) = line.strip_prefix("MemTotal:") {
                total_kb = first_num(r);
            } else if let Some(r) = line.strip_prefix("MemAvailable:") {
                avail_kb = first_num(r);
            } else if let Some(r) = line.strip_prefix("SwapTotal:") {
                swap_total_kb = first_num(r);
            } else if let Some(r) = line.strip_prefix("SwapFree:") {
                swap_free_kb = first_num(r);
            }
        }
        s.ram_total_gb = total_kb / (1024.0 * 1024.0);
        s.ram_used_gb = (total_kb - avail_kb).max(0.0) / (1024.0 * 1024.0);
        s.ram_pct = if total_kb > 0.0 {
            ((total_kb - avail_kb).max(0.0) / total_kb) * 100.0
        } else {
            0.0
        };
        s.swap_total_gb = swap_total_kb / (1024.0 * 1024.0);
        s.swap_used_gb = (swap_total_kb - swap_free_kb).max(0.0) / (1024.0 * 1024.0);
    }

    if let Ok(loadavg) = std::fs::read_to_string("/proc/loadavg") {
        let cols: Vec<&str> = loadavg.split_whitespace().collect();
        if cols.len() >= 3 {
            s.load_avg = format!("{} / {} / {}", cols[0], cols[1], cols[2]);
            let load1 = cols[0].parse::<f64>().unwrap_or(0.0);
            s.cpu_pct = ((load1 / (cpu_cores as f64).max(1.0)) * 100.0).clamp(0.0, 100.0);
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
                    s.proc_rss_mb = kb / 1024.0;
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
            s.host_uptime_secs = secs.max(0.0) as u64;
        }
    }

    #[cfg(target_os = "linux")]
    if let Ok(out) = std::process::Command::new("df").args(["-k", "/"]).output() {
        if out.status.success() {
            let stdout = String::from_utf8_lossy(&out.stdout);
            if let Some(line) = stdout.lines().nth(1) {
                let cols: Vec<&str> = line.split_whitespace().collect();
                if cols.len() >= 5 {
                    let tot = cols[1].parse::<f64>().unwrap_or(0.0);
                    let used = cols[2].parse::<f64>().unwrap_or(0.0);
                    let avail = cols[3].parse::<f64>().unwrap_or(0.0);
                    s.disk_total_gb = tot / (1024.0 * 1024.0);
                    s.disk_used_gb = used / (1024.0 * 1024.0);
                    s.disk_avail_gb = avail / (1024.0 * 1024.0);
                    s.disk_pct = cols[4].trim_end_matches('%').parse::<f64>().unwrap_or(0.0);
                }
            }
        }
    }

    s
}

fn format_human_uptime(secs: u64) -> String {
    let d = secs / 86_400;
    let h = (secs % 86_400) / 3_600;
    let m = (secs % 3_600) / 60;
    let s = secs % 60;
    if d > 0 {
        format!("{d}h {h}j {m}m")
    } else if h > 0 {
        format!("{h}j {m}m {s}d")
    } else {
        format!("{m}m {s}d")
    }
}

async fn build_owner_panel(mgr: &BotManager, is_private: bool) -> (String, Value) {
    let stats = collect_owner_host_stats();
    let bots = mgr.db().get_bots().await.unwrap_or_default();
    let total_bots = bots.len();
    let online_bots = mgr.active_child_count();

    let mut plan_fsub = 0usize;
    let mut plan_pro = 0usize;
    let mut expired_grace = 0usize;
    let now = Utc::now();
    for b in &bots {
        let p = mgr
            .db()
            .get_plan(b.bot_id)
            .await
            .unwrap_or_else(|_| "fsub".to_string());
        if fsub_db::is_pro_plan(&p) {
            plan_pro += 1;
        } else {
            plan_fsub += 1;
        }
        if let Ok(Some(exp)) = mgr.db().get_expired(b.bot_id).await {
            if now >= exp {
                expired_grace += 1;
            }
        }
    }

    let akses_count = mgr.db().get_akses().await.map(|v| v.len()).unwrap_or(0);
    let (total_end_users, _) = mgr.db().count_all_bot_users().await.unwrap_or_default();
    let mongo_ok = mgr.db().ping_mongo().await;
    let redis_ok = mgr.db().ping_redis().await;
    let bot_uptime = format_human_uptime(mgr.uptime_secs());
    let host_uptime = if stats.host_uptime_secs > 0 {
        format_human_uptime(stats.host_uptime_secs)
    } else {
        "-".to_string()
    };

    let base_url = mgr.effective_webapp_url().await;
    let admin_url = format!("{base_url}/");
    let safe_base = escape_html(&base_url);
    let safe_os = escape_html(&stats.os_name);

    let swap_line = if stats.swap_total_gb > 0.01 {
        format!(
            "• <b>Swap:</b> <code>{:.2} / {:.2} GB</code>\n",
            stats.swap_used_gb, stats.swap_total_gb
        )
    } else {
        "• <b>Swap:</b> <code>Tidak aktif</code>\n".to_string()
    };

    let html = format!(
        "👑 <b>Owner Control Panel — {}</b>\n\n\
         <b>🤖 Bot FileSharing &amp; Pengguna</b>\n\
         • <b>Bot Online:</b> <code>{online_bots} / {total_bots}</code> (Expired grace: <code>{expired_grace}</code>)\n\
         • <b>Paket Fsub / Pro:</b> <code>{plan_fsub}</code> / <code>{plan_pro}</code>\n\
         • <b>Akses Belum Deploy:</b> <code>{akses_count}</code>\n\
         • <b>Total End-Users:</b> <code>{total_end_users}</code>\n\n\
         <b>🖥️ Resource Server</b>\n\
         • <b>OS:</b> <code>{safe_os}</code> (<code>{} vCPU</code>)\n\
         • <b>CPU Load:</b> <code>{:.1}%</code> (<code>{}</code>)\n\
         • <b>RAM VPS:</b> <code>{:.2} / {:.2} GB</code> (<code>{:.1}%</code>)\n\
         • <b>RAM Proses Fsub v2:</b> <code>{:.1} MB</code>\n\
         {swap_line}\
         • <b>Disk (/):</b> <code>{:.2} / {:.2} GB</code> (<code>{:.1}%</code> | Sisa: <code>{:.2} GB</code>)\n\n\
         <b>🔌 Layanan &amp; Uptime</b>\n\
         • <b>MongoDB:</b> <code>{}</code> | <b>Redis:</b> <code>{}</code>\n\
         • <b>Uptime Bot:</b> <code>{bot_uptime}</code>\n\
         • <b>Uptime VPS:</b> <code>{host_uptime}</code>\n\n\
         <b>🌐 Portal &amp; WebApp</b>\n\
         • Admin: <code>{safe_base}/</code>\n\
         • Deploy: <code>{safe_base}/webapp</code>",
        escape_html(&mgr.config().brand_name),
        stats.cpu_cores,
        stats.cpu_pct,
        escape_html(&stats.load_avg),
        stats.ram_used_gb,
        stats.ram_total_gb,
        stats.ram_pct,
        stats.proc_rss_mb,
        stats.disk_used_gb,
        stats.disk_total_gb,
        stats.disk_pct,
        stats.disk_avail_gb,
        if mongo_ok { "Online ✅" } else { "Offline ❌" },
        if redis_ok { "Online ✅" } else { "RAM Fallback ⚡" },
    );

    let admin_btn = if is_private && admin_url.starts_with("https://") {
        json!({"text": "🛠️ Admin Portal", "web_app": {"url": admin_url}})
    } else {
        json!({"text": "🛠️ Admin Portal", "url": admin_url})
    };

    let mut rows: Vec<Vec<Value>> = vec![vec![
        json!({"text": "🔄 Refresh", "callback_data": "owner_panel_refresh"}),
    ]];
    if base_url.starts_with("http://") || base_url.starts_with("https://") {
        rows.push(vec![
            json!({"text": "❌ Close", "callback_data": "owner_panel_close"}),
            admin_btn,
        ]);
    } else {
        rows.push(vec![
            json!({"text": "❌ Close", "callback_data": "owner_panel_close"}),
        ]);
    }

    (html, json!({ "inline_keyboard": rows }))
}
