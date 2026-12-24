use crate::fonts::{gens_font, FONT_PAGE_0, FONT_PAGE_1};
use crate::{
    apply_button_decor, build_post_keyboard, decode_payload, encode_payload, escape_html,
    extract_telegram_html, extract_telegram_html_with_offset, format_user_template,
    markdown_to_telegram_html, normalize_button_style, parse_button_text_and_emoji,
    parse_post_button_specs, user_mention_html, ActiveFsubPrompt, BotManager, BotMe, ConvState,
    TgBotApi,
};
use chrono_tz::Asia::Jakarta;
use fsub_db::is_pro_plan;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::time::{Duration, Instant};

const SETTING_MENU_HTML: &str = "<b>Pengaturan Bot</b>\n\n\
    <b>Perintah Lainnya:</b>\n\
    • /broadcast — Kirim pesan ke semua user\n\
    • /batch — Buat tautan untuk beberapa file\n\
    • /genlink — Buat tautan untuk satu file\n\
    • /id — Cek ID User, Grup, atau Channel\n\
    • /info — Informasi paket &amp; masa aktif\n\n\
    Pilih menu di bawah untuk mengatur bot.";

const MARKDOWN_GUIDE_HTML: &str = "<b>Format Teks</b>\n\
    • <code>**tebal**</code> — <b>tebal</b>\n\
    • <code>__miring__</code> — <i>miring</i>\n\
    • <code>`code`</code> — <code>monospace</code>\n\
    • <code>~~coret~~</code> — <s>coret</s>\n\
    • <code>--garis bawah--</code> — <u>garis bawah</u>\n\
    • <code>||spoiler||</code> — <tg-spoiler>spoiler</tg-spoiler>\n\n\
    <b>Variabel User:</b> <code>{mention}</code>, <code>{name}</code>, <code>{id}</code>, <code>{username}</code>\n\
    <b>Tautan:</b> <code>[Teks](https://...)</code>";

fn setting_keyboard(bot_id: i64, webapp_url: &str) -> Value {
    let mut rows: Vec<Value> = Vec::new();
    if webapp_url.starts_with("https://") {
        rows.push(json!([
            {
                "text": "Setting Bot via Web",
                "web_app": { "url": format!("{webapp_url}/bot-settings?bot_id={bot_id}") },
                "icon_custom_emoji_id": "5877260593903177342",
                "style": "primary"
            }
        ]));
    }
    rows.push(json!([
        {"text": "Admin", "callback_data": "cb_setting_admin"},
        {"text": "Protect", "callback_data": "cb_setting_protect"}
    ]));
    rows.push(json!([
        {"text": "Ch database", "callback_data": "cb_setting_chdb"},
        {"text": "Ch fsub", "callback_data": "cb_setting_fsub"}
    ]));
    rows.push(json!([
        {"text": "Start text", "callback_data": "cb_setting_starttext"},
        {"text": "Button text", "callback_data": "cb_setting_buttontext"}
    ]));
    rows.push(json!([
        {"text": "Mode vvip", "callback_data": "cb_setting_modevvip"},
        {"text": "Konten editor", "callback_data": "cb_setting_post"}
    ]));
    rows.push(json!([
        {"text": "Statistik bot", "callback_data": "cb_setting_statistik"},
        {"text": "Status bot", "callback_data": "cb_setting_status"}
    ]));
    rows.push(json!([
        {"text": "Font generator", "callback_data": "cb_setting_font"}
    ]));
    rows.push(json!([
        {"text": "Tutup", "callback_data": "tutup"}
    ]));
    json!({ "inline_keyboard": rows })
}

async fn is_bot_admin_or_owner(mgr: &BotManager, bot_id: i64, user_id: i64) -> bool {
    if mgr.config().is_admin(user_id) {
        return true;
    }
    if let Ok(Some(owner)) = mgr.db().get_owner(bot_id).await {
        if owner == user_id {
            return true;
        }
    }
    mgr.db()
        .get_admins(bot_id)
        .await
        .map(|a| a.contains(&user_id))
        .unwrap_or(false)
}

async fn is_bot_owner_only(mgr: &BotManager, bot_id: i64, user_id: i64) -> bool {
    if mgr.config().is_owner(user_id) {
        return true;
    }
    mgr.db()
        .get_owner(bot_id)
        .await
        .ok()
        .flatten()
        .map(|o| o == user_id)
        .unwrap_or(false)
}

/// Checks Force-Subscribe + Fake Button 600s gate across all configured channels concurrently.
/// Returns `(all_subscribed, joined_channel_ids)` so every channel the user already joined is
/// immediately marked with `✓` on its button.
async fn check_user_subscription(
    mgr: &BotManager,
    api: &TgBotApi,
    bot_id: i64,
    user_id: i64,
) -> (bool, HashSet<i64>) {
    let fsubs = mgr.db().get_chfsub(bot_id).await.unwrap_or_default();
    if is_bot_admin_or_owner(mgr, bot_id, user_id).await {
        return (true, fsubs.into_iter().collect());
    }

    let mut fake_gate_passed = true;
    if let Ok(Some(_fake_link)) = mgr.db().get_fake_button(bot_id).await {
        let seen = mgr.db().check_or_mark_fake_seen(bot_id, user_id).await;
        if !seen {
            fake_gate_passed = false;
        }
    }

    if fsubs.is_empty() {
        return (fake_gate_passed, HashSet::new());
    }

    let mut joined = HashSet::with_capacity(fsubs.len());
    let mut all_channels_ok = true;
    let mut checks = tokio::task::JoinSet::new();

    for ch_id in fsubs {
        let api_c = api.clone();
        checks.spawn(async move {
            let res = api_c.get_chat_member(ch_id, user_id).await;
            (ch_id, res)
        });
    }

    while let Some(res) = checks.join_next().await {
        if let Ok((ch_id, member_res)) = res {
            match member_res {
                Ok(status) => {
                    if matches!(status.as_str(), "creator" | "administrator" | "member") {
                        joined.insert(ch_id);
                    } else {
                        all_channels_ok = false;
                    }
                }
                Err(e) => {
                    let s = e.to_string().to_ascii_lowercase();
                    if s.contains("user not found") || s.contains("participant") {
                        all_channels_ok = false;
                    } else {
                        // ChatAdminRequired / ChannelPrivate -> ignore this channel cleanly (exact v1 behavior)
                        continue;
                    }
                }
            }
        }
    }

    (fake_gate_passed && all_channels_ok, joined)
}

async fn build_fsub_buttons(
    mgr: &BotManager,
    me: &BotMe,
    user_id: i64,
    retry_payload: Option<&str>,
    joined_channels: &HashSet<i64>,
) -> Value {
    let mut rows: Vec<Vec<Value>> = Vec::new();
    let raw_btn_text = mgr
        .db()
        .get_button_text(me.id)
        .await
        .unwrap_or_else(|_| "Join dulu".into());
    let (default_label, parsed_default_emoji) = parse_button_text_and_emoji(&raw_btn_text);
    let legacy_emoji = mgr.db().get_button_emoji_id(me.id).await.ok().flatten();
    let default_emoji = parsed_default_emoji.or(legacy_emoji);
    let default_style = mgr.db().get_button_style(me.id).await.unwrap_or_default();
    let overrides = mgr.db().get_button_overrides(me.id).await.unwrap_or_default();

    let default_style_opt = (!default_style.is_empty()).then_some(default_style.as_str());
    let make_default_btn = |url: String| -> Value {
        apply_button_decor(
            json!({"text": default_label, "url": url}),
            default_style_opt,
            default_emoji.as_deref(),
        )
    };
    let is_priv = is_bot_admin_or_owner(mgr, me.id, user_id).await;

    // 1. Fake button FIRST for normal users (exact button.py behavior!)
    if !is_priv {
        if let Ok(Some(fake_link)) = mgr.db().get_fake_button(me.id).await {
            rows.push(vec![make_default_btn(fake_link)]);
        }
    }

    // 2. List Mode single addlist button OR 2-column invite link grid with per-channel custom text/emoji/color
    let list_mode = mgr.db().get_listmode(me.id).await.unwrap_or(false);
    if list_mode {
        if let Ok(Some(url)) = mgr.db().get_link_listmode(me.id).await {
            rows.push(vec![make_default_btn(url)]);
        }
    } else {
        let pairs = mgr.db().get_linkfsub_pairs_cache(me.id);
        let mut temp = Vec::new();
        if !pairs.is_empty() {
            for (idx, (ch_id, link)) in pairs.into_iter().enumerate() {
                let (mut lbl, emo_opt, st_val) = if let Some(ov) = overrides.get(&ch_id) {
                    let (l, e) = if !ov.text.trim().is_empty() {
                        parse_button_text_and_emoji(&ov.text)
                    } else {
                        (default_label.clone(), default_emoji.clone())
                    };
                    let st = ov.style.clone().unwrap_or_else(|| default_style.clone());
                    (l, e, st)
                } else {
                    (default_label.clone(), default_emoji.clone(), default_style.clone())
                };
                if joined_channels.contains(&ch_id) && !lbl.trim_end().ends_with('✓') {
                    lbl = format!("{} ✓", lbl.trim_end());
                }
                let st_opt = (!st_val.is_empty()).then_some(st_val.as_str());
                temp.push(apply_button_decor(
                    json!({"text": lbl, "url": link}),
                    st_opt,
                    emo_opt.as_deref(),
                ));
                if (idx + 1) % 2 == 0 {
                    rows.push(std::mem::take(&mut temp));
                }
            }
        } else {
            let links = mgr.db().get_linkfsub_cache(me.id);
            for (idx, link) in links.into_iter().enumerate() {
                temp.push(make_default_btn(link));
                if (idx + 1) % 2 == 0 {
                    rows.push(std::mem::take(&mut temp));
                }
            }
        }
        if !temp.is_empty() {
            rows.push(temp);
        }
    }

    // 3. Bottom button: "Coba Lagi" (force_button) or "Tutup" (button_pas_pertama)
    if let Some(payload) = retry_payload {
        rows.push(vec![apply_button_decor(
            json!({
                "text": "Coba Lagi",
                "url": format!("https://t.me/{}?start={payload}", me.username)
            }),
            default_style_opt,
            None,
        )]);
    } else {
        rows.push(vec![json!({"text": "Tutup", "callback_data": "tutup"})]);
    }

    json!({ "inline_keyboard": rows })
}

const EXPIRED_REPLY_TEXT: &str = "The bot's active period has expired.";

pub async fn handle_child_update(mgr: &BotManager, me: &BotMe, api: &TgBotApi, upd: &Value) {
    // Always track when this bot is promoted to / demoted from Admin in any channel or group
    if let Some(mcm) = upd.get("my_chat_member") {
        handle_my_chat_member(mgr, me, mcm).await;
        return;
    }

    // Expired grace mode (< 30 days): bot stays alive in DB & polling so it can auto-revive on `/exfsub`,
    // while replying ONLY with the expired notice when interacted with.
    if mgr.db().is_bot_expired(me.id).await {
        if let Some(cb) = upd.get("callback_query") {
            let cb_id = cb.get("id").and_then(|v| v.as_str()).unwrap_or("");
            api.answer_callback(cb_id, EXPIRED_REPLY_TEXT, true).await;
            if let Some(msg) = cb.get("message") {
                let chat_id = msg.pointer("/chat/id").and_then(|v| v.as_i64()).unwrap_or(0);
                let chat_type = msg.pointer("/chat/type").and_then(|v| v.as_str()).unwrap_or("");
                if chat_id != 0 && chat_type == "private" {
                    let _ = api
                        .send_html(chat_id, EXPIRED_REPLY_TEXT, None, None, true, None)
                        .await;
                }
            }
            return;
        }
        if let Some(msg) = upd.get("message") {
            let chat_id = msg.pointer("/chat/id").and_then(|v| v.as_i64()).unwrap_or(0);
            let chat_type = msg.pointer("/chat/type").and_then(|v| v.as_str()).unwrap_or("");
            let msg_id = msg.get("message_id").and_then(|v| v.as_i64()).unwrap_or(0);
            let text = msg.get("text").and_then(|v| v.as_str()).unwrap_or("");
            if chat_id != 0 && (chat_type == "private" || text.starts_with('/')) {
                let _ = api
                    .send_html(chat_id, EXPIRED_REPLY_TEXT, None, Some(msg_id), true, None)
                    .await;
            }
            return;
        }
        // Ignore channel_post while expired so we don't spam the DB channel
        return;
    }

    if let Some(cm) = upd.get("chat_member") {
        handle_chat_member(mgr, me, api, cm).await;
        return;
    }
    if let Some(cb) = upd.get("callback_query") {
        handle_child_callback(mgr, me, api, cb).await;
        return;
    }
    if let Some(post) = upd.get("channel_post") {
        handle_channel_post(mgr, me, api, post).await;
        return;
    }
    if let Some(msg) = upd.get("message") {
        handle_child_message(mgr, me, api, msg).await;
    }
}

async fn handle_my_chat_member(mgr: &BotManager, me: &BotMe, mcm: &Value) {
    let chat_id = mcm.pointer("/chat/id").and_then(|v| v.as_i64()).unwrap_or(0);
    if chat_id >= 0 {
        return;
    }
    let chat_type = mcm
        .pointer("/chat/type")
        .and_then(|v| v.as_str())
        .unwrap_or("channel");
    let title = mcm
        .pointer("/chat/title")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let username = mcm
        .pointer("/chat/username")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let status = mcm
        .pointer("/new_chat_member/status")
        .and_then(|v| v.as_str())
        .unwrap_or("");

    if status == "administrator" || status == "creator" {
        let _ = mgr
            .db()
            .upsert_admin_chat(me.id, chat_id, title, username, chat_type)
            .await;
    } else if matches!(status, "left" | "kicked" | "member" | "restricted") {
        let _ = mgr.db().remove_admin_chat(me.id, chat_id).await;
    }
}

/// Real-time Force-Subscribe checkmark updater:
/// Whenever a user joins/leaves one of this bot's Force-Sub channels, if they currently have an
/// active Fsub prompt message in RAM (<= 15 min), immediately live-edit the inline keyboard to
/// append `✓` to the right side of the joined channel's button!
async fn handle_chat_member(mgr: &BotManager, me: &BotMe, api: &TgBotApi, cm: &Value) {
    let chat_id = cm.pointer("/chat/id").and_then(|v| v.as_i64()).unwrap_or(0);
    let user_id = cm
        .pointer("/new_chat_member/user/id")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    if chat_id >= 0 || user_id <= 0 {
        return;
    }

    // O(1) RAM check: ignore channels that are not configured as this bot's Force-Sub channels
    let pairs = mgr.db().get_linkfsub_pairs_cache(me.id);
    if !pairs.iter().any(|(cid, _)| *cid == chat_id) {
        return;
    }

    let new_status = cm
        .pointer("/new_chat_member/status")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let is_joined = matches!(new_status, "creator" | "administrator" | "member");

    let Some(prompt) = mgr.update_fsub_prompt_channel(me.id, user_id, chat_id, is_joined) else {
        return;
    };

    let kb = build_fsub_buttons(
        mgr,
        me,
        user_id,
        prompt.retry_payload.as_deref(),
        &prompt.joined_channels,
    )
    .await;
    let _ = api
        .edit_reply_markup(prompt.chat_id, prompt.message_id, kb)
        .await;
}

/// Exact `post_channel` parity: auto-adds `🔁 Share Link` button to every new post in `chdb`.
async fn handle_channel_post(mgr: &BotManager, me: &BotMe, api: &TgBotApi, post: &Value) {
    let chat_id = post.pointer("/chat/id").and_then(|v| v.as_i64()).unwrap_or(0);
    let msg_id = post.get("message_id").and_then(|v| v.as_i64()).unwrap_or(0);
    if chat_id == 0 || msg_id == 0 {
        return;
    }
    // Opportunistically record channels where the bot receives channel_post (means bot is admin!)
    if chat_id < 0 && !mgr.db().has_cached_admin_chat(me.id, chat_id) {
        let title = post.pointer("/chat/title").and_then(|v| v.as_str()).unwrap_or("");
        let username = post.pointer("/chat/username").and_then(|v| v.as_str()).unwrap_or("");
        let chat_type = post.pointer("/chat/type").and_then(|v| v.as_str()).unwrap_or("channel");
        let _ = mgr
            .db()
            .upsert_admin_chat(me.id, chat_id, title, username, chat_type)
            .await;
    }
    let Ok(Some(chdb)) = mgr.db().get_chdb(me.id).await else {
        return;
    };
    if chat_id != chdb {
        return;
    }
    let encoded = encode_payload(&format!("get-{}", msg_id * chdb.abs()));
    let link = format!("https://t.me/{}?start={encoded}", me.username);
    let kb = json!({
        "inline_keyboard": [[{
            "text": "🔁 Share Link",
            "url": format!("https://t.me/share/url?url={link}")
        }]]
    });
    let _ = api.edit_reply_markup(chat_id, msg_id, kb).await;
}

async fn handle_child_message(mgr: &BotManager, me: &BotMe, api: &TgBotApi, msg: &Value) {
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
    let username = msg.pointer("/from/username").and_then(|v| v.as_str());
    if let Some(u) = username {
        mgr.db().record_tg_user_cached(user_id, u, first_name);
    }
    let text = msg
        .get("text")
        .or_else(|| msg.get("caption"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();

    // 1. Handle `/cancel` in private chat
    if chat_type == "private" && text.to_ascii_lowercase().starts_with("/cancel") {
        mgr.clear_conv_state(me.id, user_id);
        let _ = api
            .send_html(
                chat_id,
                "Proses dibatalkan.",
                Some(json!({"remove_keyboard": true})),
                Some(msg_id),
                true,
                None,
            )
            .await;
        return;
    }

    // 2. Check active interactive conversation state (replaces `pyromod` `client.ask` / `client.listen`)
    if chat_type == "private" {
        if let Some(state) = mgr.peek_conv_state(me.id, user_id) {
            // Allow `/id` shared user/chat response or non-command input
            if !text.starts_with('/') {
                mgr.clear_conv_state(me.id, user_id);
                handle_conv_input(mgr, me, api, msg, state, user_id, first_name, last_name, username).await;
                return;
            }
        }
    }

    // 3. Command dispatch
    if text.starts_with('/') {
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
            "start" if chat_type == "private" => {
                handle_child_start(mgr, me, api, chat_id, msg_id, user_id, first_name, username, args.first().copied()).await;
                return;
            }
            "setting" | "menu" if chat_type == "private" => {
                if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
                    return;
                }
                let webapp_url = mgr.effective_webapp_url().await;
                let _ = api
                    .send_html(chat_id, SETTING_MENU_HTML, Some(setting_keyboard(me.id, &webapp_url)), Some(msg_id), true, None)
                    .await;
                return;
            }
            "batch" if chat_type == "private" => {
                if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
                    return;
                }
                if mgr.db().get_chdb(me.id).await.ok().flatten().is_none() {
                    let _ = api
                        .send_html(chat_id, "Channel Database belum diatur. Gunakan /setting untuk mengaturnya.", None, Some(msg_id), true, None)
                        .await;
                    return;
                }
                mgr.set_conv_state(me.id, user_id, ConvState::AwaitBatchFirst);
                let _ = api
                    .send_html(
                        chat_id,
                        "<b>Silahkan Teruskan Pesan/File Pertama dari Channel Database (Forward with Quote)</b>\n\n<b>atau Kirim Link Postingan dari Channel Database</b>\n\n<code>/cancel</code> untuk batal.",
                        None,
                        Some(msg_id),
                        true,
                        None,
                    )
                    .await;
                return;
            }
            "genlink" if chat_type == "private" => {
                if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
                    return;
                }
                if mgr.db().get_chdb(me.id).await.ok().flatten().is_none() {
                    let _ = api
                        .send_html(chat_id, "Channel Database belum diatur. Gunakan /setting untuk mengaturnya.", None, Some(msg_id), true, None)
                        .await;
                    return;
                }
                mgr.set_conv_state(me.id, user_id, ConvState::AwaitGenlinkMsg);
                let _ = api
                    .send_html(
                        chat_id,
                        "<b>Silahkan Teruskan Pesan dari Channel Database (Forward with Quote)</b>\n\n<b>atau Kirim Link Postingan dari Channel Database</b>\n\n<code>/cancel</code> untuk batal.",
                        None,
                        Some(msg_id),
                        true,
                        None,
                    )
                    .await;
                return;
            }
            "users" if chat_type == "private" => {
                if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
                    return;
                }
                let users = mgr.db().get_users(me.id).await.unwrap_or_default();
                let _ = api
                    .send_html(chat_id, &format!("👤 <b>{}</b> user", users.len()), None, Some(msg_id), true, None)
                    .await;
                return;
            }
            "info" | "infobot" if chat_type == "private" => {
                if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
                    return;
                }
                let plan = mgr.db().get_plan(me.id).await.unwrap_or_else(|_| "fsub".into());
                let exp = mgr
                    .db()
                    .get_expired(me.id)
                    .await
                    .ok()
                    .flatten()
                    .map(|d| d.with_timezone(&Jakarta).format("%A, %d-%B-%Y").to_string())
                    .unwrap_or_else(|| "none".into());
                let _ = api
                    .send_html(
                        chat_id,
                        &format!(
                            "<b>Name:</b> {}\n<b>Id Bot:</b> <code>{}</code>\n<b>Plan:</b> {}\n<b>Expired:</b> <code>{exp}</code>",
                            escape_html(&me.first_name),
                            me.id,
                            escape_html(&plan)
                        ),
                        None,
                        Some(msg_id),
                        true,
                        None,
                    )
                    .await;
                return;
            }
            "ping" => {
                let t0 = Instant::now();
                let _ = api.get_me().await;
                let ms = t0.elapsed().as_millis();
                let _ = api
                    .send_html(chat_id, &format!("🏓 <b>Pong!</b> <code>{ms}ms</code>"), None, Some(msg_id), true, None)
                    .await;
                return;
            }
            "id" if chat_type == "private" => {
                handle_cmd_id(mgr, me, api, chat_id, msg_id, user_id, &args).await;
                return;
            }
            "broadcast" | "br" if chat_type == "private" => {
                let allowed = if cmd == "br" {
                    mgr.config().is_owner(user_id)
                } else {
                    is_bot_admin_or_owner(mgr, me.id, user_id).await
                };
                if !allowed {
                    return;
                }
                let exclude_admins = cmd == "br";
                handle_child_broadcast(mgr, me, api, msg, chat_id, msg_id, text, exclude_admins).await;
                return;
            }
            "join" | "joinvvip" if chat_type == "private" => {
                handle_join_vvip(mgr, me, api, chat_id, msg_id, user_id, first_name, username, None).await;
                return;
            }
            "edit" | "editkonten" if chat_type == "private" => {
                if !is_bot_owner_only(mgr, me.id, user_id).await {
                    return;
                }
                let plan = mgr.db().get_plan(me.id).await.unwrap_or_else(|_| "fsub".into());
                if !is_pro_plan(&plan) {
                    let _ = api
                        .send_html(
                            chat_id,
                            "Fitur ini khusus paket <b>Fsub Pro</b>. Hubungi seller untuk upgrade.",
                            None,
                            Some(msg_id),
                            true,
                            None,
                        )
                        .await;
                    return;
                }
                let (html, kb) = render_post_editor(mgr, me.id, false).await;
                let _ = api.send_html(chat_id, &html, Some(kb), Some(msg_id), true, None).await;
                return;
            }
            "addadmin" => {
                if !is_bot_owner_only(mgr, me.id, user_id).await {
                    return;
                }
                let Some(raw) = args.first() else {
                    let _ = api.send_html(chat_id, "Berikan user_id/username.", None, Some(msg_id), true, None).await;
                    return;
                };
                let Some(uid) = resolve_chat_or_user_id(api, raw).await else {
                    let _ = api.send_html(chat_id, "❌ ID/Username tidak valid.", None, Some(msg_id), true, None).await;
                    return;
                };
                let list = mgr.db().get_admins(me.id).await.unwrap_or_default();
                if list.contains(&uid) {
                    let _ = api.send_html(chat_id, &format!("User <code>{uid}</code> sudah ada di daftar admin."), None, Some(msg_id), true, None).await;
                    return;
                }
                let _ = mgr.db().add_admin(me.id, uid).await;
                let _ = api.send_html(chat_id, &format!("✅ User <code>{uid}</code> berhasil ditambahkan ke daftar admin."), None, Some(msg_id), true, None).await;
                return;
            }
            "deladmin" => {
                if !is_bot_owner_only(mgr, me.id, user_id).await {
                    return;
                }
                let Some(raw) = args.first() else {
                    let _ = api.send_html(chat_id, "Berikan user_id/username.", None, Some(msg_id), true, None).await;
                    return;
                };
                let Some(uid) = resolve_chat_or_user_id(api, raw).await else {
                    let _ = api.send_html(chat_id, "❌ ID/Username tidak valid.", None, Some(msg_id), true, None).await;
                    return;
                };
                let _ = mgr.db().remove_admin(me.id, uid).await;
                let _ = api.send_html(chat_id, &format!("🗑️ User <code>{uid}</code> berhasil dihapus dari daftar admin."), None, Some(msg_id), true, None).await;
                return;
            }
            "listadmin" => {
                if !is_bot_owner_only(mgr, me.id, user_id).await {
                    return;
                }
                let list = mgr.db().get_admins(me.id).await.unwrap_or_default();
                if list.is_empty() {
                    let _ = api.send_html(chat_id, "Belum ada admin yang terdaftar.", None, Some(msg_id), true, None).await;
                    return;
                }
                let mut out = String::from("🧑‍💻 <b>Daftar Admin</b>\n\n");
                for (i, aid) in list.iter().enumerate() {
                    let name = fetch_chat_title_or_name(api, *aid).await;
                    out.push_str(&format!(
                        "{} › <a href=\"tg://user?id={aid}\">{}</a> | <code>{aid}</code>\n",
                        i + 1,
                        escape_html(&name)
                    ));
                }
                let _ = api.send_html(chat_id, &out, None, Some(msg_id), true, None).await;
                return;
            }
            "addbutton" => {
                if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
                    return;
                }
                let Some(raw) = args.first() else {
                    let _ = api.send_html(chat_id, "Gunakan format <code>/addbutton -100xxxx</code>", None, Some(msg_id), true, None).await;
                    return;
                };
                if !raw.starts_with("-100") {
                    let _ = api.send_html(chat_id, "ID Channel tidak valid! Harus diawali <code>-100</code>.", None, Some(msg_id), true, None).await;
                    return;
                }
                let Ok(cid) = raw.parse::<i64>() else {
                    return;
                };
                let plan = mgr.db().get_plan(me.id).await.unwrap_or_else(|_| "fsub".into());
                let max_sub = if is_pro_plan(&plan) { 100 } else { 2 };
                let cur = mgr.db().get_chfsub(me.id).await.unwrap_or_default();
                if cur.len() >= max_sub {
                    let _ = api.send_html(chat_id, "⭐ Upgrade bot mu ke <b>Fsub Pro</b> untuk menambahkan lebih dari 2 channel.", None, Some(msg_id), true, None).await;
                    return;
                }
                if cur.contains(&cid) {
                    let _ = api.send_html(chat_id, &format!("<code>{cid}</code> sudah terdaftar di Fsub."), None, Some(msg_id), true, None).await;
                    return;
                }
                if api.export_chat_invite_link(cid).await.is_ok() || api.get_chat(json!(cid)).await.is_ok() {
                    let _ = mgr.db().add_chfsub(me.id, cid).await;
                    let _ = mgr.reback_fsub(api, me.id).await;
                    let _ = api.send_html(chat_id, &format!("✅ <code>{cid}</code> berhasil ditambahkan ke Fsub."), None, Some(msg_id), true, None).await;
                } else {
                    let _ = api.send_html(chat_id, &format!("❌ Saya bukan admin di <code>{cid}</code>."), None, Some(msg_id), true, None).await;
                }
                return;
            }
            "delbutton" => {
                if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
                    return;
                }
                let Some(cid) = args.first().and_then(|s| s.parse::<i64>().ok()) else {
                    let _ = api.send_html(chat_id, "Gunakan format <code>/delbutton -100xxxx</code>", None, Some(msg_id), true, None).await;
                    return;
                };
                let _ = mgr.db().remove_chfsub(me.id, cid).await;
                let _ = mgr.reback_fsub(api, me.id).await;
                let _ = api.send_html(chat_id, &format!("🗑️ <code>{cid}</code> berhasil dihapus dari Fsub."), None, Some(msg_id), true, None).await;
                return;
            }
            "listbutton" => {
                if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
                    return;
                }
                let list = mgr.db().get_chfsub(me.id).await.unwrap_or_default();
                if list.is_empty() {
                    let _ = api.send_html(chat_id, "List Fsub kosong.", None, Some(msg_id), true, None).await;
                    return;
                }
                let mut out = String::from("<b>List Fsub / Button</b>\n\n");
                for (i, cid) in list.iter().enumerate() {
                    let title = fetch_chat_title_or_name(api, *cid).await;
                    out.push_str(&format!("{} › {} | <code>{cid}</code>\n", i + 1, escape_html(&title)));
                }
                let _ = api.send_html(chat_id, &out, None, Some(msg_id), true, None).await;
                return;
            }
            "setdb" if chat_type == "private" => {
                if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
                    return;
                }
                let Some(raw) = args.first() else {
                    let _ = api.send_html(chat_id, "Berikan chat_id channel database!\nContoh: <code>/setdb -100123456789</code>", None, Some(msg_id), true, None).await;
                    return;
                };
                if !raw.starts_with("-100") {
                    let _ = api.send_html(chat_id, "Chat ID tidak valid! Harus diawali <code>-100</code>.", None, Some(msg_id), true, None).await;
                    return;
                }
                let Ok(cid) = raw.parse::<i64>() else {
                    return;
                };
                if api.export_chat_invite_link(cid).await.is_ok() || api.get_chat(json!(cid)).await.is_ok() {
                    let _ = mgr.db().set_chdb(me.id, cid).await;
                    let _ = api.send_html(chat_id, &format!("✅ Channel database berhasil diset ke <code>{cid}</code>"), None, Some(msg_id), true, None).await;
                } else {
                    let _ = api.send_html(chat_id, &format!("❌ Saya bukan admin di <code>{cid}</code>."), None, Some(msg_id), true, None).await;
                }
                return;
            }
            "fake" => {
                if !mgr.config().is_owner(user_id) {
                    return;
                }
                if let Some(link) = args.first() {
                    let (bid, target_link) = if args.len() >= 2 {
                        (args[0].parse::<i64>().unwrap_or(me.id), args[1])
                    } else {
                        (me.id, *link)
                    };
                    let _ = mgr.db().set_fake_button(bid, target_link).await;
                    let _ = api
                        .send_html(
                            chat_id,
                            &format!("✅ <b>Fake Button diset!</b>\n🤖 Bot ID: <code>{bid}</code>\n🔗 Link: {}", escape_html(target_link)),
                            None,
                            Some(msg_id),
                            true,
                            None,
                        )
                        .await;
                }
                return;
            }
            "cancelfake" | "cancellfake" => {
                if !mgr.config().is_owner(user_id) {
                    return;
                }
                let bid = args.first().and_then(|s| s.parse::<i64>().ok()).unwrap_or(me.id);
                let _ = mgr.db().del_fake_button(bid).await;
                let _ = api.send_html(chat_id, &format!("✅ Fake Button dihapus untuk Bot ID <code>{bid}</code>."), None, Some(msg_id), true, None).await;
                return;
            }
            "markdownhelp" => {
                let _ = api.send_html(chat_id, MARKDOWN_GUIDE_HTML, None, Some(msg_id), true, None).await;
                return;
            }
            _ => return,
        }
    }

    // 4. Auto-upload private message by Owner/Admin to `chdb` (`up_bokep` exact parity!)
    if chat_type == "private" && is_bot_admin_or_owner(mgr, me.id, user_id).await {
        let Ok(Some(chdb)) = mgr.db().get_chdb(me.id).await else {
            let _ = api
                .send_html(chat_id, "Channel Database belum diatur. Gunakan /setting untuk mengaturnya.", None, Some(msg_id), true, None)
                .await;
            return;
        };
        let wait = api
            .send_html(chat_id, "Tunggu sebentar...", None, Some(msg_id), true, None)
            .await
            .ok();
        match api.copy_message(chdb, chat_id, msg_id, false, None, None).await {
            Ok(copied_id) if copied_id > 0 => {
                let encoded = encode_payload(&format!("get-{}", copied_id * chdb.abs()));
                let link = format!("https://t.me/{}?start={encoded}", me.username);
                let kb = json!({
                    "inline_keyboard": [[{
                        "text": "🔁 Share Link",
                        "url": format!("https://t.me/share/url?url={link}")
                    }]]
                });
                let html = format!("<b>Link Sharing File Berhasil Di Buat :</b>\n\n{link}");
                if let Some(wm) = wait.and_then(|v| v.get("message_id").and_then(|m| m.as_i64())) {
                    let _ = api.edit_html(chat_id, wm, &html, Some(kb.clone()), true).await;
                } else {
                    let _ = api.send_html(chat_id, &html, Some(kb.clone()), Some(msg_id), true, None).await;
                }
                let _ = api.edit_reply_markup(chdb, copied_id, kb).await;
            }
            Err(e) => {
                let err_html = format!("❌ Gagal menyalin ke Channel Database: <code>{}</code>", escape_html(&e.to_string()));
                if let Some(wm) = wait.and_then(|v| v.get("message_id").and_then(|m| m.as_i64())) {
                    let _ = api.edit_html(chat_id, wm, &err_html, None, true).await;
                } else {
                    let _ = api.send_html(chat_id, &err_html, None, Some(msg_id), true, None).await;
                }
            }
            _ => {}
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_child_start(
    mgr: &BotManager,
    me: &BotMe,
    api: &TgBotApi,
    chat_id: i64,
    msg_id: i64,
    user_id: i64,
    first_name: &str,
    username: Option<&str>,
    payload: Option<&str>,
) {
    let is_new = mgr.db().add_user(me.id, user_id).await.unwrap_or(false);
    {
        let db = mgr.db().clone();
        let bid = me.id;
        let fname = first_name.to_string();
        let uname = username.unwrap_or("").to_string();
        tokio::spawn(async move {
            let _ = db
                .record_bot_start_event(bid, user_id, &fname, &uname, is_new)
                .await;
        });
    }
    let chdb_opt = mgr.db().get_chdb(me.id).await.ok().flatten();

    // Check Force-Sub + Fake Button gate
    let (subscribed, joined_channels) = check_user_subscription(mgr, api, me.id, user_id).await;
    if !subscribed {
        let tpl = if chdb_opt.is_none() {
            format!(
                "<b>Selamat datang di {}</b>\n\nSilakan atur konfigurasi bot melalui /setting.",
                escape_html(&mgr.config().brand_name)
            )
        } else {
            mgr.db().get_start_text(me.id).await.unwrap_or_default()
        };
        let html = format_user_template(&tpl, user_id, first_name, username);
        let kb = build_fsub_buttons(mgr, me, user_id, payload, &joined_channels).await;
        if let Ok(sent) = api
            .send_html(chat_id, &html, Some(kb), Some(msg_id), true, None)
            .await
        {
            if let Some(prompt_msg_id) = sent.get("message_id").and_then(|v| v.as_i64()) {
                mgr.set_fsub_prompt(
                    me.id,
                    user_id,
                    ActiveFsubPrompt {
                        chat_id,
                        message_id: prompt_msg_id,
                        retry_payload: payload.map(str::to_string),
                        joined_channels,
                        updated_at: Instant::now(),
                    },
                );
            }
        }
        return;
    }

    // User passed all Force-Sub requirements -> clear any active Fsub prompt from RAM immediately
    mgr.clear_fsub_prompt(me.id, user_id);

    // Subscribed AND has base64 file-sharing payload -> deliver file(s)!
    if let Some(b64) = payload.filter(|s| !s.is_empty()) {
        let Some(chdb) = chdb_opt else {
            let _ = api.send_html(chat_id, "⚠️ Channel database belum diatur.", None, Some(msg_id), true, None).await;
            return;
        };
        let Some(decoded) = decode_payload(b64) else {
            let _ = api.send_html(chat_id, "Tautan file tidak valid.", None, Some(msg_id), true, None).await;
            return;
        };
        let parts: Vec<&str> = decoded.split('-').collect();
        let abs_ch = chdb.abs();
        if abs_ch == 0 {
            return;
        }
        let ids: Vec<i64> = if parts.len() == 3 {
            let (Ok(a), Ok(b)) = (parts[1].parse::<i64>(), parts[2].parse::<i64>()) else {
                let _ = api.send_html(chat_id, "Tautan file tidak valid.", None, Some(msg_id), true, None).await;
                return;
            };
            let start = a / abs_ch;
            let end = b / abs_ch;
            if start <= end {
                (start..=end).take(200).collect()
            } else {
                (end..=start).rev().take(200).collect()
            }
        } else if parts.len() == 2 {
            let Ok(a) = parts[1].parse::<i64>() else {
                let _ = api.send_html(chat_id, "Tautan file tidak valid.", None, Some(msg_id), true, None).await;
                return;
            };
            vec![a / abs_ch]
        } else {
            let _ = api.send_html(chat_id, "Tautan file tidak valid.", None, Some(msg_id), true, None).await;
            return;
        };

        let protect = mgr.db().get_protect(me.id).await.unwrap_or(false);
        let temp_msg = api
            .send_html(chat_id, "<i>Tunggu Sebentar...</i>", None, Some(msg_id), true, None)
            .await
            .ok();

        let mut delivered = 0usize;
        let mut last_err: Option<String> = None;
        for mid in ids {
            match api.copy_message(chat_id, chdb, mid, protect, None, None).await {
                Ok(_) => delivered += 1,
                Err(e) => {
                    let s = e.to_string();
                    if let Some(secs) = parse_flood_secs(&s) {
                        tokio::time::sleep(Duration::from_secs(secs.min(30))).await;
                        if api.copy_message(chat_id, chdb, mid, protect, None, None).await.is_ok() {
                            delivered += 1;
                            continue;
                        }
                    }
                    last_err = Some(s);
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        if let Some(tid) = temp_msg.and_then(|v| v.get("message_id").and_then(|m| m.as_i64())) {
            let _ = api.delete_message(chat_id, tid).await;
        }
        if delivered == 0 {
            if is_bot_admin_or_owner(mgr, me.id, user_id).await {
                let err_detail = escape_html(last_err.as_deref().unwrap_or("File tidak ditemukan"));
                let _ = api
                    .send_html(
                        chat_id,
                        &format!(
                            "<b>Terjadi Error pada bot anda!</b>\n\n\
                             Ini bisa terjadi karena:\n\
                             1. Kesalahan channel (Channel terban / Bot belum jadi admin)\n\
                             2. Postingan di Channel Database sudah dihapus\n\n\
                             <b>Pesan Error:</b>\n<code>{err_detail}</code>"
                        ),
                        None,
                        Some(msg_id),
                        true,
                        None,
                    )
                    .await;
            } else {
                let _ = api.send_html(chat_id, "File tidak ditemukan atau sudah dihapus.", None, Some(msg_id), true, None).await;
            }
        }
        return;
    }

    // Normal `/start` without payload
    let tpl = if chdb_opt.is_none() {
        format!(
            "<b>Selamat datang di {}</b>\n\nSilakan atur konfigurasi bot melalui /setting.",
            escape_html(&mgr.config().brand_name)
        )
    } else {
        mgr.db().get_start_text(me.id).await.unwrap_or_default()
    };
    let html = format_user_template(&tpl, user_id, first_name, username);
    let kb = build_fsub_buttons(mgr, me, user_id, None, &joined_channels).await;
    let _ = api.send_html(chat_id, &html, Some(kb), Some(msg_id), true, None).await;
}

// ==================== INTERACTIVE CONVERSATION INPUT HANDLER ====================

#[allow(clippy::too_many_arguments)]
async fn handle_conv_input(
    mgr: &BotManager,
    me: &BotMe,
    api: &TgBotApi,
    msg: &Value,
    state: ConvState,
    user_id: i64,
    first_name: &str,
    last_name: Option<&str>,
    username: Option<&str>,
) {
    let msg_id = msg.get("message_id").and_then(|v| v.as_i64()).unwrap_or(0);
    let text = msg.get("text").and_then(|v| v.as_str()).unwrap_or("").trim();

    match state {
        ConvState::AwaitBatchFirst => {
            let chdb = mgr.db().get_chdb(me.id).await.ok().flatten().unwrap_or(0);
            if let Some(fid) = extract_db_message_id(msg, chdb) {
                mgr.set_conv_state(me.id, user_id, ConvState::AwaitBatchSecond { first_msg_id: fid });
                let _ = api
                    .send_html(
                        user_id,
                        "<b>Silahkan Teruskan Pesan/File Terakhir dari Channel Database (Forward with Quote)</b>\n\n<b>atau Kirim Link Postingan dari Channel Database</b>",
                        None,
                        Some(msg_id),
                        true,
                        None,
                    )
                    .await;
            } else {
                mgr.set_conv_state(me.id, user_id, ConvState::AwaitBatchFirst);
                let _ = api
                    .send_html(user_id, "❌ <b>ERROR</b>\n\nPostingan ini bukan dari Channel Database saya.", None, Some(msg_id), true, None)
                    .await;
            }
        }

        ConvState::AwaitBatchSecond { first_msg_id } => {
            let chdb = mgr.db().get_chdb(me.id).await.ok().flatten().unwrap_or(0);
            if let Some(sid) = extract_db_message_id(msg, chdb) {
                let encoded = encode_payload(&format!(
                    "get-{}-{}",
                    first_msg_id * chdb.abs(),
                    sid * chdb.abs()
                ));
                let link = format!("https://t.me/{}?start={encoded}", me.username);
                let kb = json!({
                    "inline_keyboard": [[{"text": "Bagikan Tautan", "url": format!("https://t.me/share/url?url={link}")}]]
                });
                let _ = api
                    .send_html(user_id, &format!("<b>Link Sharing File Berhasil Di Buat:</b>\n\n{link}"), Some(kb), Some(msg_id), true, None)
                    .await;
            } else {
                mgr.set_conv_state(me.id, user_id, ConvState::AwaitBatchSecond { first_msg_id });
                let _ = api
                    .send_html(user_id, "❌ <b>ERROR</b>\n\nPostingan ini bukan dari Channel Database saya.", None, Some(msg_id), true, None)
                    .await;
            }
        }

        ConvState::AwaitGenlinkMsg => {
            let chdb = mgr.db().get_chdb(me.id).await.ok().flatten().unwrap_or(0);
            if let Some(mid) = extract_db_message_id(msg, chdb) {
                let encoded = encode_payload(&format!("get-{}", mid * chdb.abs()));
                let link = format!("https://t.me/{}?start={encoded}", me.username);
                let kb = json!({
                    "inline_keyboard": [[{"text": "Bagikan Tautan", "url": format!("https://t.me/share/url?url={link}")}]]
                });
                let _ = api
                    .send_html(user_id, &format!("<b>Link File Sharing Berhasil Di Buat:</b>\n\n{link}"), Some(kb), Some(msg_id), true, None)
                    .await;
            } else {
                mgr.set_conv_state(me.id, user_id, ConvState::AwaitGenlinkMsg);
                let _ = api
                    .send_html(user_id, "❌ <b>ERROR</b>\n\nPostingan ini bukan dari Channel Database saya.", None, Some(msg_id), true, None)
                    .await;
            }
        }

        ConvState::AwaitIdPicker => {
            let picked_id = msg
                .pointer("/users_shared/users/0/user_id")
                .or_else(|| msg.pointer("/user_shared/user_id"))
                .or_else(|| msg.pointer("/chat_shared/chat_id"))
                .and_then(|v| v.as_i64());
            let rm = json!({"remove_keyboard": true});
            if let Some(cid) = picked_id {
                let _ = api
                    .send_html(user_id, &format!("<b>ID:</b> <code>{cid}</code>"), Some(rm), Some(msg_id), true, None)
                    .await;
            } else {
                let _ = api
                    .send_html(user_id, "❌ Gagal mengambil ID dari pilihan tersebut.", Some(rm), Some(msg_id), true, None)
                    .await;
            }
        }

        ConvState::AwaitAddAdmin => {
            let back = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": "cb_setting_admin"}]]});
            let Some(aid) = resolve_chat_or_user_id(api, text).await else {
                let _ = api.send_html(user_id, "❌ ID atau username tidak valid.", Some(back), Some(msg_id), true, None).await;
                return;
            };
            let list = mgr.db().get_admins(me.id).await.unwrap_or_default();
            if list.contains(&aid) {
                let _ = api.send_html(user_id, &format!("ℹ️ <code>{aid}</code> sudah terdaftar sebagai admin."), Some(back), Some(msg_id), true, None).await;
            } else {
                let _ = mgr.db().add_admin(me.id, aid).await;
                let _ = api.send_html(user_id, &format!("✅ <code>{aid}</code> berhasil ditambahkan sebagai admin."), Some(back), Some(msg_id), true, None).await;
            }
        }

        ConvState::AwaitAddFsub => {
            let back = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": "cb_setting_fsub"}]]});
            let Ok(cid) = text.parse::<i64>() else {
                let _ = api.send_html(user_id, "❌ ID Grup/Channel tidak valid.", Some(back), Some(msg_id), true, None).await;
                return;
            };
            let cur = mgr.db().get_chfsub(me.id).await.unwrap_or_default();
            if cur.contains(&cid) {
                let _ = api.send_html(user_id, &format!("ℹ️ <code>{cid}</code> sudah ada di daftar Force-Sub."), Some(back), Some(msg_id), true, None).await;
                return;
            }
            if api.export_chat_invite_link(cid).await.is_ok() || api.get_chat(json!(cid)).await.is_ok() {
                let _ = mgr.db().add_chfsub(me.id, cid).await;
                let _ = mgr.reback_fsub(api, me.id).await;
                let _ = api.send_html(user_id, &format!("✅ <code>{cid}</code> berhasil ditambahkan ke Force-Sub."), Some(back), Some(msg_id), true, None).await;
            } else {
                let _ = api.send_html(user_id, "❌ Bot belum menjadi admin di Grup/Channel tersebut.", Some(back), Some(msg_id), true, None).await;
            }
        }

        ConvState::AwaitAddChdb => {
            let back = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": "cb_setting_chdb"}]]});
            let Ok(cid) = text.parse::<i64>() else {
                let _ = api.send_html(user_id, "❌ ID Channel tidak valid.", Some(back), Some(msg_id), true, None).await;
                return;
            };
            if api.export_chat_invite_link(cid).await.is_ok() || api.get_chat(json!(cid)).await.is_ok() {
                let _ = mgr.db().set_chdb(me.id, cid).await;
                let _ = api.send_html(user_id, &format!("✅ <code>{cid}</code> berhasil diatur sebagai Channel Database."), Some(back), Some(msg_id), true, None).await;
            } else {
                let _ = api.send_html(user_id, "❌ Bot belum menjadi admin di Channel tersebut.", Some(back), Some(msg_id), true, None).await;
            }
        }

        ConvState::AwaitListModeLink => {
            let back = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": "cb_setting_listmode"}]]});
            if text.contains("t.me/addlist/") || text.contains("telegram.me/addlist/") {
                let _ = mgr.db().set_link_listmode(me.id, text).await;
                let _ = api.send_html(user_id, &format!("✅ Tautan List Mode disimpan: <code>{}</code>", escape_html(text)), Some(back), Some(msg_id), true, None).await;
            } else {
                let _ = api.send_html(user_id, "❌ Tautan tidak valid. Gunakan link folder <code>https://t.me/addlist/...</code>", Some(back), Some(msg_id), true, None).await;
            }
        }

        ConvState::AwaitStartText => {
            let back = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": "cb_setting_starttext"}]]});
            let html_text = extract_telegram_html(msg);
            if html_text.is_empty() {
                let _ = api.send_html(user_id, "❌ Format teks tidak valid.", Some(back), Some(msg_id), true, None).await;
                return;
            }
            let _ = mgr.db().set_start_text(me.id, &html_text).await;
            let _ = api.send_html(user_id, "✅ Start Text berhasil disimpan. Cek hasil di /start.", Some(back), Some(msg_id), true, None).await;
        }

        ConvState::AwaitButtonText => {
            let back = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": "cb_setting_buttontext"}]]});
            let html_text = extract_telegram_html(msg);
            let (btn_label, btn_emoji) = parse_button_text_and_emoji(&html_text);
            if btn_label.is_empty() {
                let _ = api.send_html(user_id, "❌ Format teks tidak valid.", Some(back), Some(msg_id), true, None).await;
                return;
            }
            let _ = mgr.db().set_button_text(me.id, &html_text).await;
            let _ = mgr.db().set_button_emoji_id(me.id, None).await;
            let emoji_note = match btn_emoji {
                Some(ref eid) => format!(" (<tg-emoji emoji-id=\"{eid}\">⭐</tg-emoji>)"),
                None => String::new(),
            };
            let _ = api
                .send_html(
                    user_id,
                    &format!(
                        "✅ Button Text default disimpan: <b>{}</b>{emoji_note}",
                        escape_html(&btn_label)
                    ),
                    Some(back),
                    Some(msg_id),
                    true,
                    None,
                )
                .await;
        }

        ConvState::AwaitChannelButtonText { channel_id } => {
            let back = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": format!("cb_btn_ch {channel_id}")}]]});
            let html_text = extract_telegram_html(msg);
            let (btn_label, btn_emoji) = parse_button_text_and_emoji(&html_text);
            if btn_label.is_empty() {
                let _ = api.send_html(user_id, "❌ Format teks tidak valid.", Some(back), Some(msg_id), true, None).await;
                return;
            }
            let _ = mgr
                .db()
                .set_channel_button_override(me.id, channel_id, Some(&html_text), None)
                .await;
            let emoji_note = match btn_emoji {
                Some(ref eid) => format!(" (<tg-emoji emoji-id=\"{eid}\">⭐</tg-emoji>)"),
                None => String::new(),
            };
            let _ = api
                .send_html(
                    user_id,
                    &format!(
                        "✅ Teks tombol channel <code>{channel_id}</code> disimpan: <b>{}</b>{emoji_note}",
                        escape_html(&btn_label)
                    ),
                    Some(back),
                    Some(msg_id),
                    true,
                    None,
                )
                .await;
        }

        ConvState::AwaitVvipText => {
            let back = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": "cb_setting_modevvip"}]]});
            let html_text = extract_telegram_html(msg);
            if html_text.is_empty() {
                let _ = api.send_html(user_id, "❌ Format teks tidak valid.", Some(back), Some(msg_id), true, None).await;
                return;
            }
            let _ = mgr.db().set_text_vvip(me.id, &html_text).await;
            let _ = api.send_html(user_id, "✅ Teks VVIP berhasil disimpan. Cek hasil di /join.", Some(back), Some(msg_id), true, None).await;
        }

        ConvState::AwaitVvipPaymentText => {
            let back = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": "cb_setting_modevvip"}]]});
            let html_text = extract_telegram_html(msg);
            if html_text.is_empty() {
                let _ = api.send_html(user_id, "❌ Format teks tidak valid.", Some(back), Some(msg_id), true, None).await;
                return;
            }
            let _ = mgr.db().set_text_payment_vvip(me.id, &html_text).await;
            let _ = api.send_html(user_id, "✅ Teks Payment VVIP berhasil disimpan.", Some(back), Some(msg_id), true, None).await;
        }

        ConvState::AwaitVvipChannel => {
            let back = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": "cb_ganti_channel"}]]});
            let Ok(cid) = text.parse::<i64>() else {
                let _ = api.send_html(user_id, "❌ ID Channel/Grup tidak valid.", Some(back), Some(msg_id), true, None).await;
                return;
            };
            if api.export_chat_invite_link(cid).await.is_ok() || api.get_chat(json!(cid)).await.is_ok() {
                let _ = mgr.db().add_channel_vvip(me.id, cid).await;
                let _ = api.send_html(user_id, &format!("✅ Channel VVIP <code>{cid}</code> ditambahkan."), Some(back), Some(msg_id), true, None).await;
            } else {
                let _ = api.send_html(user_id, "❌ Bot belum menjadi admin di Channel/Grup tersebut.", Some(back), Some(msg_id), true, None).await;
            }
        }

        ConvState::AwaitVvipHarga { channel_id } => {
            let back = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": format!("setting_ch {channel_id}")}]]});
            let Ok(harga) = text.replace(['.', ',', ' '], "").parse::<i64>() else {
                let _ = api.send_html(user_id, "❌ Nominal harga tidak valid.", Some(back), Some(msg_id), true, None).await;
                return;
            };
            let _ = mgr.db().set_harga_vvip(channel_id, harga).await;
            let _ = api.send_html(user_id, &format!("✅ Harga channel <code>{channel_id}</code> diatur ke <code>Rp {harga}</code>."), Some(back), Some(msg_id), true, None).await;
        }

        ConvState::AwaitVvipProof { channel_id } => {
            let has_photo = msg.get("photo").and_then(|v| v.as_array()).is_some_and(|a| !a.is_empty());
            if !has_photo {
                let retry_kb = json!({"inline_keyboard": [[{"text": "Konfirmasi", "callback_data": format!("confirm {channel_id}")}]]});
                let _ = api
                    .send_html(
                        user_id,
                        "<b>Bukti Tidak Valid</b>\n\nHarap kirimkan foto screenshot bukti pembayaran. Tekan tombol Konfirmasi untuk mengulang.",
                        Some(retry_kb),
                        Some(msg_id),
                        true,
                        None,
                    )
                    .await;
                return;
            }
            let owner = mgr.db().get_owner(me.id).await.ok().flatten().unwrap_or(mgr.config().primary_owner_id);
            let title = fetch_chat_title_or_name(api, channel_id).await;
            let buyer_mention = user_mention_html(user_id, first_name, last_name);
            let uname_disp = username.map(|u| format!("@{u}")).unwrap_or_else(|| "-".into());
            let owner_kb = json!({
                "inline_keyboard": [[
                    {"text": "✅ Setuju", "callback_data": format!("success {user_id} {channel_id}"), "style": "success"},
                    {"text": "❌ Tolak", "callback_data": format!("failed {user_id} {channel_id}"), "style": "danger"}
                ]]
            });
            let cap = format!(
                "Grup/Channel: {}\nBuyer: {buyer_mention}\nUsername: {}",
                escape_html(&title),
                escape_html(&uname_disp)
            );
            let _ = api.copy_message(owner, user_id, msg_id, false, Some(&cap), Some(owner_kb)).await;
            let admin_kb = json!({
                "inline_keyboard": [[{"text": "Hubungi Admin", "url": format!("tg://openmessage?user_id={owner}")}]]
            });
            let _ = api
                .send_html(
                    user_id,
                    &format!(
                        "<b>Bukti Pembayaran Diterima</b>\n\n\
                         Halo {buyer_mention}, pembayaran Anda sedang diverifikasi oleh admin. Jika belum diproses, silakan hubungi admin."
                    ),
                    Some(admin_kb),
                    Some(msg_id),
                    true,
                    None,
                )
                .await;
        }

        ConvState::AwaitPostText => {
            let back = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_post"}]]});
            let html_text = extract_telegram_html(msg);
            if html_text.is_empty() {
                let _ = api.send_html(user_id, "⚠️ <i>Format Text tidak benar</i>", Some(back), Some(msg_id), true, None).await;
                return;
            }
            let _ = mgr.db().set_text_post(me.id, &html_text).await;
            let _ = api.send_html(user_id, "✅ Text berhasil di set!", Some(back), Some(msg_id), true, None).await;
        }

        ConvState::AwaitPostMedia => {
            let back = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_post"}]]});
            if let Some(photos) = msg.get("photo").and_then(|v| v.as_array()) {
                if let Some(fid) = photos.last().and_then(|p| p.get("file_id")).and_then(|v| v.as_str()) {
                    let _ = mgr.db().set_media_post(me.id, fid, "photo").await;
                    let _ = api.send_html(user_id, "✅ Media foto berhasil diset!", Some(back), Some(msg_id), true, None).await;
                    return;
                }
            }
            if let Some(fid) = msg.pointer("/video/file_id").and_then(|v| v.as_str()) {
                let _ = mgr.db().set_media_post(me.id, fid, "video").await;
                let _ = api.send_html(user_id, "✅ Media video berhasil diset!", Some(back), Some(msg_id), true, None).await;
                return;
            }
            let _ = api.send_html(user_id, "⚠️ <i>Media tidak valid! Kirim foto atau video.</i>", Some(back), Some(msg_id), true, None).await;
        }

        ConvState::AwaitPostButton => {
            let back = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_post"}]]});
            let specs = parse_post_button_specs(text);
            if specs.is_empty() {
                let _ = api.send_html(user_id, "⚠️ <i>Format button tidak valid! Contoh: <code>[Channel](buttonurl:https://t.me/...)</code></i>", Some(back), Some(msg_id), true, None).await;
                return;
            }
            let _ = mgr.db().set_button_post(me.id, &specs).await;
            let _ = api.send_html(user_id, "✅ Button URL berhasil diset!", Some(back), Some(msg_id), true, None).await;
        }

        ConvState::AwaitFontText => {
            let back = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": "cb_setting_font"}]]});
            if text.is_empty() {
                let _ = api.send_html(user_id, "❌ Kirimkan teks yang valid.", Some(back), Some(msg_id), true, None).await;
                return;
            }
            let _ = mgr.db().save_text_font(me.id, text).await;
            let kb = build_font_page_keyboard(0);
            let _ = api.send_html(user_id, "<b>Pilih gaya font:</b>", Some(kb), Some(msg_id), true, None).await;
        }

        _ => {}
    }
}

// ==================== CALLBACK DISPATCHER ====================

async fn handle_child_callback(mgr: &BotManager, me: &BotMe, api: &TgBotApi, cb: &Value) {
    let cb_id = cb.get("id").and_then(|v| v.as_str()).unwrap_or("");
    let data = cb.get("data").and_then(|v| v.as_str()).unwrap_or("");
    let user_id = cb.pointer("/from/id").and_then(|v| v.as_i64()).unwrap_or(0);
    let first_name = cb.pointer("/from/first_name").and_then(|v| v.as_str()).unwrap_or("User");
    let username = cb.pointer("/from/username").and_then(|v| v.as_str());
    let chat_id = cb.pointer("/message/chat/id").and_then(|v| v.as_i64()).unwrap_or(0);
    let msg_id = cb.pointer("/message/message_id").and_then(|v| v.as_i64()).unwrap_or(0);

    if data == "tutup" {
        api.answer_callback(cb_id, "", false).await;
        let _ = api.delete_message(chat_id, msg_id).await;
        return;
    }

    // Alerts
    if data == "cb_alert_satu" {
        api.answer_callback(cb_id, "Name", true).await;
        return;
    }
    if data == "cb_alert_dua" {
        api.answer_callback(cb_id, "Setting", true).await;
        return;
    }
    if let Some(val) = data.strip_prefix("cb_alert_tiga ") {
        api.answer_callback(cb_id, val, true).await;
        return;
    }

    // ==================== BUYER VVIP CALLBACKS (PUBLIC TO ALL USERS) ====================
    if let Some(cid_s) = data.strip_prefix("cb_payment ") {
        let Ok(cid) = cid_s.trim().parse::<i64>() else {
            return;
        };
        api.answer_callback(cb_id, "", false).await;
        let pay_txt = mgr.db().get_text_payment_vvip(me.id).await.unwrap_or_default();
        let harga = mgr.db().get_harga_vvip(cid).await.ok().flatten().unwrap_or(0);
        let title = fetch_chat_title_or_name(api, cid).await;
        let html = format!(
            "💰 <b>Total Harga:</b> Rp.{harga}\n🛒 <b>Grup/Channel:</b> {}\n\n{}",
            escape_html(&title),
            markdown_to_telegram_html(&pay_txt)
        );
        let kb = json!({
            "inline_keyboard": [
                [{"text": "✅ Konfirmasi", "callback_data": format!("confirm {cid}"), "style": "success"}],
                [{"text": "❌ Batalkan", "callback_data": format!("home {user_id}"), "style": "danger"}]
            ]
        });
        if let Some((fname, bytes)) = mgr
            .db()
            .get_vvip_qris_image(me.id)
            .await
            .ok()
            .flatten()
            .and_then(|u| crate::api::decode_data_url_image(&u))
        {
            let _ = api.delete_message(chat_id, msg_id).await;
            let sent = if html.chars().count() <= 1000 {
                api.send_photo_bytes(chat_id, &fname, bytes, Some(&html), Some(kb.clone()))
                    .await
            } else {
                let r = api.send_photo_bytes(chat_id, &fname, bytes, None, None).await;
                if r.is_ok() {
                    api.send_html(chat_id, &html, Some(kb.clone()), None, true, None).await
                } else {
                    r
                }
            };
            if sent.is_err() {
                let _ = api.send_html(chat_id, &html, Some(kb), None, true, None).await;
            }
        } else {
            let _ = api.edit_html(chat_id, msg_id, &html, Some(kb), true).await;
        }
        return;
    }

    if let Some(cid_s) = data.strip_prefix("confirm ") {
        let Ok(cid) = cid_s.trim().parse::<i64>() else {
            return;
        };
        api.answer_callback(cb_id, "", false).await;
        mgr.set_conv_state(me.id, user_id, ConvState::AwaitVvipProof { channel_id: cid });
        let mention = user_mention_html(user_id, first_name, None);
        let kb = json!({"inline_keyboard": [[{"text": "❌ Batalkan", "callback_data": format!("home {user_id}")}]]});
        let prompt_html = format!("👉 Silahkan kirimkan <b>Bukti Screenshot</b> pembayaran anda: {mention}");
        if cb.pointer("/message/photo").is_some() {
            let _ = api.delete_message(chat_id, msg_id).await;
            let _ = api.send_html(chat_id, &prompt_html, Some(kb), None, true, None).await;
        } else {
            let _ = api.edit_html(chat_id, msg_id, &prompt_html, Some(kb), true).await;
        }
        return;
    }

    if data.starts_with("home ") {
        api.answer_callback(cb_id, "", false).await;
        mgr.clear_conv_state(me.id, user_id);
        let edit_id = if cb.pointer("/message/photo").is_some() {
            let _ = api.delete_message(chat_id, msg_id).await;
            None
        } else {
            Some(msg_id)
        };
        handle_join_vvip(mgr, me, api, chat_id, msg_id, user_id, first_name, username, edit_id).await;
        return;
    }

    if let Some(rest) = data.strip_prefix("success ") {
        if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
            api.answer_callback(cb_id, "⛔ Hanya owner/admin.", true).await;
            return;
        }
        let mut sp = rest.split_whitespace();
        let (Some(b_s), Some(c_s)) = (sp.next(), sp.next()) else {
            return;
        };
        let (Ok(buyer_id), Ok(cid)) = (b_s.parse::<i64>(), c_s.parse::<i64>()) else {
            return;
        };
        let is_media = cb.pointer("/message/photo").is_some()
            || cb.pointer("/message/document").is_some()
            || cb.pointer("/message/caption").is_some();
        let base_info = extract_vvip_proof_base(cb, api, buyer_id, Some(cid)).await;

        match api.create_one_time_invite_link(cid).await {
            Ok(inv) => {
                api.answer_callback(cb_id, "✅ Disetujui!", false).await;
                let harga = mgr.db().get_harga_vvip(cid).await.ok().flatten().unwrap_or(0);
                let ch_title = fetch_chat_title_or_name(api, cid).await;
                let (bname, buname) = fetch_user_name_and_username(api, buyer_id).await;
                let _ = mgr
                    .db()
                    .record_vvip_sale(me.id, buyer_id, &bname, &buname, cid, &ch_title, harga, "Approved")
                    .await;
                let _ = api
                    .send_html(
                        buyer_id,
                        &format!(
                            "<b>Pembayaran Disetujui</b>\n\nTerima kasih telah bergabung. Tautan berikut hanya berlaku untuk 1 kali akses, mohon tidak keluar dari grup/channel.\n{inv}"
                        ),
                        None,
                        None,
                        true,
                        None,
                    )
                    .await;
                let kb = json!({"inline_keyboard": [[{"text": "Tutup", "callback_data": "tutup"}]]});
                let edited_html = format!(
                    "{base_info}\n\n✅ <b>Status: Disetujui &amp; link terkirim!</b>"
                );
                let _ = api
                    .edit_text_or_caption(chat_id, msg_id, is_media, &edited_html, Some(kb))
                    .await;
            }
            Err(e) => {
                api.answer_callback(cb_id, "❌ Gagal membuat invite link.", true).await;
                let _ = api
                    .send_html(chat_id, &format!("❌ Gagal membuat invite link: <code>{}</code>", escape_html(&e.to_string())), None, None, true, None)
                    .await;
            }
        }
        return;
    }

    if let Some(rest) = data.strip_prefix("failed_yes ") {
        if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
            api.answer_callback(cb_id, "⛔ Hanya owner/admin.", true).await;
            return;
        }
        let mut sp = rest.split_whitespace();
        let Some(Ok(buyer_id)) = sp.next().map(|s| s.parse::<i64>()) else {
            return;
        };
        let cid_opt = sp.next().and_then(|s| s.parse::<i64>().ok()).filter(|&c| c != 0);
        let is_media = cb.pointer("/message/photo").is_some()
            || cb.pointer("/message/document").is_some()
            || cb.pointer("/message/caption").is_some();
        let base_info = extract_vvip_proof_base(cb, api, buyer_id, cid_opt).await;

        api.answer_callback(cb_id, "❌ Pembayaran ditolak", false).await;
        let cid_val = cid_opt.unwrap_or(0);
        let harga = if cid_val != 0 {
            mgr.db().get_harga_vvip(cid_val).await.ok().flatten().unwrap_or(0)
        } else {
            0
        };
        let ch_title = if cid_val != 0 {
            fetch_chat_title_or_name(api, cid_val).await
        } else {
            "-".to_string()
        };
        let (bname, buname) = fetch_user_name_and_username(api, buyer_id).await;
        let _ = mgr
            .db()
            .record_vvip_sale(me.id, buyer_id, &bname, &buname, cid_val, &ch_title, harga, "Rejected")
            .await;
        let _ = api
            .send_html(
                buyer_id,
                "<b>Pembayaran Ditolak</b>\n\nBukti pembayaran tidak dapat dikonfirmasi. Silakan lakukan pembayaran ulang dengan benar.",
                None,
                None,
                true,
                None,
            )
            .await;
        let kb = json!({"inline_keyboard": [[{"text": "Tutup", "callback_data": "tutup"}]]});
        let edited_html = format!("{base_info}\n\n❌ <b>Status: Ditolak (tidak disetujui)</b>");
        let _ = api
            .edit_text_or_caption(chat_id, msg_id, is_media, &edited_html, Some(kb))
            .await;
        return;
    }

    if let Some(rest) = data.strip_prefix("failed_no ") {
        if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
            api.answer_callback(cb_id, "⛔ Hanya owner/admin.", true).await;
            return;
        }
        let mut sp = rest.split_whitespace();
        let Some(Ok(buyer_id)) = sp.next().map(|s| s.parse::<i64>()) else {
            return;
        };
        let cid = sp.next().and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);
        let is_media = cb.pointer("/message/photo").is_some()
            || cb.pointer("/message/document").is_some()
            || cb.pointer("/message/caption").is_some();
        let base_info = extract_vvip_proof_base(cb, api, buyer_id, (cid != 0).then_some(cid)).await;

        api.answer_callback(cb_id, "Penolakan dibatalkan", false).await;
        let kb = if cid != 0 {
            json!({
                "inline_keyboard": [[
                    {"text": "✅ Setuju", "callback_data": format!("success {buyer_id} {cid}"), "style": "success"},
                    {"text": "❌ Tolak", "callback_data": format!("failed {buyer_id} {cid}"), "style": "danger"}
                ]]
            })
        } else {
            json!({
                "inline_keyboard": [[
                    {"text": "❌ Tolak", "callback_data": format!("failed {buyer_id}"), "style": "danger"}
                ]]
            })
        };
        let _ = api
            .edit_text_or_caption(chat_id, msg_id, is_media, &base_info, Some(kb))
            .await;
        return;
    }

    if let Some(rest) = data.strip_prefix("failed ") {
        if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
            api.answer_callback(cb_id, "⛔ Hanya owner/admin.", true).await;
            return;
        }
        let mut sp = rest.split_whitespace();
        let Some(Ok(buyer_id)) = sp.next().map(|s| s.parse::<i64>()) else {
            return;
        };
        let cid = sp.next().and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);
        let is_media = cb.pointer("/message/photo").is_some()
            || cb.pointer("/message/document").is_some()
            || cb.pointer("/message/caption").is_some();
        let base_info = extract_vvip_proof_base(cb, api, buyer_id, (cid != 0).then_some(cid)).await;

        api.answer_callback(cb_id, "Konfirmasi penolakan", false).await;
        let confirm_kb = json!({
            "inline_keyboard": [[
                {"text": "✅ Ya, Tolak", "callback_data": format!("failed_yes {buyer_id} {cid}"), "style": "danger"},
                {"text": "↩️ Tidak", "callback_data": format!("failed_no {buyer_id} {cid}")}
            ]]
        });
        let confirm_html = format!(
            "{base_info}\n\n⚠️ <b>Konfirmasi: Yakin ingin menolak pembayaran ini?</b>"
        );
        let _ = api
            .edit_text_or_caption(chat_id, msg_id, is_media, &confirm_html, Some(confirm_kb))
            .await;
        return;
    }

    // ==================== FONT GENERATOR CALLBACKS ====================
    if data == "cb_setting_font" {
        api.answer_callback(cb_id, "", false).await;
        mgr.clear_conv_state(me.id, user_id);
        let kb = json!({
            "inline_keyboard": [
                [{"text": "📝 Kirim text", "callback_data": "generate_font"}],
                [{"text": "🔙 Kembali", "callback_data": "cb_setting_all"}]
            ]
        });
        let _ = api
            .edit_html(
                chat_id,
                msg_id,
                "🪄 <b>Font Generator</b>\n\nUbah gaya font mu menjadi lebih keren dengan <b>Font Generator</b>",
                Some(kb),
                true,
            )
            .await;
        return;
    }

    if data == "generate_font" {
        api.answer_callback(cb_id, "", false).await;
        mgr.set_conv_state(me.id, user_id, ConvState::AwaitFontText);
        let kb = json!({"inline_keyboard": [[{"text": "❌ Batalkan", "callback_data": "cb_setting_font"}]]});
        let _ = api
            .edit_html(chat_id, msg_id, "👉 <b>Silahkan kirimkan Text</b>", Some(kb), true)
            .await;
        return;
    }

    if data == "next_f_" {
        api.answer_callback(cb_id, "", false).await;
        let _ = api.edit_reply_markup(chat_id, msg_id, build_font_page_keyboard(1)).await;
        return;
    }

    if data == "prev_f_" {
        api.answer_callback(cb_id, "", false).await;
        let _ = api.edit_reply_markup(chat_id, msg_id, build_font_page_keyboard(0)).await;
        return;
    }

    if let Some(font_key) = data.strip_prefix("get ") {
        let Some(saved) = mgr.db().get_text_font(me.id).await.ok().flatten() else {
            api.answer_callback(cb_id, "Kirim teks terlebih dahulu.", true).await;
            return;
        };
        api.answer_callback(cb_id, "", false).await;
        let styled = gens_font(font_key.trim(), &saved);
        let kb = json!({
            "inline_keyboard": [
                [{"text": "🔄 Ganti font", "callback_data": "prev_f_"}],
                [{"text": "🔙 Menu Font", "callback_data": "cb_setting_font"}]
            ]
        });
        let _ = api
            .edit_html(chat_id, msg_id, &format!("<code>{}</code>", escape_html(&styled)), Some(kb), true)
            .await;
        return;
    }

    // ==================== ADMIN / OWNER SETTINGS CALLBACKS ====================
    if !is_bot_admin_or_owner(mgr, me.id, user_id).await {
        api.answer_callback(cb_id, "⛔ Hanya Owner/Admin bot.", true).await;
        return;
    }

    match data {
        "cb_setting_all" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.clear_conv_state(me.id, user_id);
            let webapp_url = mgr.effective_webapp_url().await;
            let _ = api.edit_html(chat_id, msg_id, SETTING_MENU_HTML, Some(setting_keyboard(me.id, &webapp_url)), true).await;
        }

        // --- ADMIN ---
        "cb_setting_admin" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.clear_conv_state(me.id, user_id);
            let admins = mgr.db().get_admins(me.id).await.unwrap_or_default();
            if admins.is_empty() {
                let kb = json!({
                    "inline_keyboard": [
                        [{"text": "➕ Tambahkan Admin", "callback_data": "cb_tambah_admin"}],
                        [{"text": "🔙 Kembali", "callback_data": "cb_setting_all"}]
                    ]
                });
                let _ = api.edit_html(chat_id, msg_id, "Belum ada admin yang terdaftar.", Some(kb), true).await;
                return;
            }
            let mut rows = vec![vec![
                json!({"text": "📝", "callback_data": "cb_alert_dua"}),
                json!({"text": "🗑️", "callback_data": "cb_alert_satu"}),
            ]];
            for aid in admins {
                let name = fetch_chat_title_or_name(api, aid).await;
                rows.push(vec![
                    json!({"text": name, "url": format!("tg://user?id={aid}")}),
                    json!({"text": "Hapus", "callback_data": format!("cb_hapus_admin {aid}")}),
                ]);
            }
            rows.push(vec![json!({"text": "➕ Tambahkan Admin", "callback_data": "cb_tambah_admin"})]);
            rows.push(vec![json!({"text": "🔙 Kembali", "callback_data": "cb_setting_all"})]);
            let _ = api.edit_html(chat_id, msg_id, "<b>🧑‍💻 Daftar Admin Bot</b>", Some(json!({"inline_keyboard": rows})), true).await;
        }

        "cb_tambah_admin" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.set_conv_state(me.id, user_id, ConvState::AwaitAddAdmin);
            let kb = json!({"inline_keyboard": [[{"text": "❌ Batalkan", "callback_data": "cb_setting_admin"}]]});
            let _ = api.edit_html(chat_id, msg_id, "👉 <b>Silahkan kirimkan ID/Username</b> untuk ditambahkan sebagai <b>Admin Bot</b>", Some(kb), true).await;
        }

        // --- PROTECT ---
        "cb_setting_protect" | "protect_true" | "protect_false" => {
            if data == "protect_true" {
                let _ = mgr.db().set_protect(me.id, true).await;
                api.answer_callback(cb_id, "✅ Protect berhasil dihidupkan", true).await;
            } else if data == "protect_false" {
                let _ = mgr.db().set_protect(me.id, false).await;
                api.answer_callback(cb_id, "❌ Protect berhasil dimatikan", true).await;
            } else {
                api.answer_callback(cb_id, "", false).await;
            }
            let st = if mgr.db().get_protect(me.id).await.unwrap_or(false) { "✅" } else { "❌" };
            let kb = json!({
                "inline_keyboard": [
                    [
                        {"text": "✅", "callback_data": "protect_true"},
                        {"text": "❌", "callback_data": "protect_false"}
                    ],
                    [{"text": "🔙 Kembali", "callback_data": "cb_setting_all"}]
                ]
            });
            let _ = api
                .edit_html(
                    chat_id,
                    msg_id,
                    &format!("🔒 <b>Protect bot</b>\nFitur ini berfungsi agar konten yang kamu upload menjadi privasi (tidak bisa diteruskan/screenshot)\n\nℹ️ Protect status: {st}"),
                    Some(kb),
                    true,
                )
                .await;
        }

        // --- CH DATABASE ---
        "cb_setting_chdb" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.clear_conv_state(me.id, user_id);
            let Some(cid) = mgr.db().get_chdb(me.id).await.ok().flatten() else {
                let kb = json!({
                    "inline_keyboard": [
                        [{"text": "✏️ Set Channel Database", "callback_data": "cb_tambah_chdb"}],
                        [{"text": "🔙 Kembali", "callback_data": "cb_setting_all"}]
                    ]
                });
                let _ = api.edit_html(chat_id, msg_id, "Belum ada Channel Database yang diatur.", Some(kb), true).await;
                return;
            };
            let title = fetch_chat_title_or_name(api, cid).await;
            let kb = json!({
                "inline_keyboard": [
                    [{"text": "📝", "callback_data": "cb_alert_satu"}],
                    [
                        {"text": title, "callback_data": format!("cb_alert_tiga {cid}")},
                        {"text": "🔄 Ganti", "callback_data": "cb_tambah_chdb"}
                    ],
                    [{"text": "🔙 Kembali", "callback_data": "cb_setting_all"}]
                ]
            });
            let _ = api.edit_html(chat_id, msg_id, "📂 <b>Channel database</b>", Some(kb), true).await;
        }

        "cb_tambah_chdb" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.set_conv_state(me.id, user_id, ConvState::AwaitAddChdb);
            let kb = json!({"inline_keyboard": [[{"text": "❌ Batalkan", "callback_data": "cb_setting_chdb"}]]});
            let _ = api.edit_html(chat_id, msg_id, "👉 <b>Silahkan kirimkan ID</b> Ex: <code>-100xxx</code>, untuk dijadikan sebagai <b>Channel Database</b>", Some(kb), true).await;
        }

        // --- CH FSUB ---
        "cb_setting_fsub" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.clear_conv_state(me.id, user_id);
            let chs = mgr.db().get_chfsub(me.id).await.unwrap_or_default();
            if chs.is_empty() {
                let kb = json!({
                    "inline_keyboard": [
                        [{"text": "📂 List Mode", "callback_data": "cb_setting_listmode"}],
                        [{"text": "➕ Tambahkan Channel/Grup", "callback_data": "cb_tambah_fsub"}],
                        [{"text": "🔙 Kembali", "callback_data": "cb_setting_all"}]
                    ]
                });
                let _ = api.edit_html(chat_id, msg_id, "Belum ada Channel/Grup Force-Sub.", Some(kb), true).await;
                return;
            }
            let mut rows = vec![vec![
                json!({"text": "📝", "callback_data": "cb_alert_satu"}),
                json!({"text": "🗑️", "callback_data": "cb_alert_dua"}),
            ]];
            for cid in chs {
                let title = fetch_chat_title_or_name(api, cid).await;
                rows.push(vec![
                    json!({"text": title, "callback_data": format!("cb_alert_tiga {cid}")}),
                    json!({"text": "Hapus", "callback_data": format!("cb_hapus_fsub {cid}")}),
                ]);
            }
            rows.push(vec![json!({"text": "📂 List Mode", "callback_data": "cb_setting_listmode"})]);
            rows.push(vec![json!({"text": "➕ Tambahkan Channel/Grup", "callback_data": "cb_tambah_fsub"})]);
            rows.push(vec![json!({"text": "🔙 Kembali", "callback_data": "cb_setting_all"})]);
            let _ = api.edit_html(chat_id, msg_id, "<b>🧾 Daftar Channel Fsub</b>", Some(json!({"inline_keyboard": rows})), true).await;
        }

        "cb_tambah_fsub" => {
            let plan = mgr.db().get_plan(me.id).await.unwrap_or_else(|_| "fsub".into());
            let max_sub = if is_pro_plan(&plan) { 100 } else { 2 };
            let cur = mgr.db().get_chfsub(me.id).await.unwrap_or_default();
            if cur.len() >= max_sub {
                api.answer_callback(cb_id, "Paket Fsub Biasa maksimal 2 channel. Upgrade ke Fsub Pro untuk tanpa batas.", true).await;
                return;
            }
            api.answer_callback(cb_id, "", false).await;
            mgr.set_conv_state(me.id, user_id, ConvState::AwaitAddFsub);
            let kb = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_fsub"}]]});
            let _ = api.edit_html(chat_id, msg_id, "👉 <b>Silahkan kirimkan ID Grup/Channel</b> untuk ditambahkan sebagai <b>Fsub</b>", Some(kb), true).await;
        }

        // --- LIST MODE (PRO) ---
        "cb_setting_listmode" | "listmode_true" | "listmode_false" => {
            let plan = mgr.db().get_plan(me.id).await.unwrap_or_else(|_| "fsub".into());
            if !is_pro_plan(&plan) {
                api.answer_callback(cb_id, "⭐ Upgrade bot mu ke Fsub Pro, agar bisa menggunakan fitur ini.", true).await;
                return;
            }
            mgr.clear_conv_state(me.id, user_id);
            let link = mgr.db().get_link_listmode(me.id).await.ok().flatten();
            if data == "listmode_true" {
                if link.is_none() {
                    api.answer_callback(cb_id, "ℹ️ Silahkan Atur link terlebih dahulu", true).await;
                    return;
                }
                let _ = mgr.db().set_listmode(me.id, true).await;
                api.answer_callback(cb_id, "✅ List mode berhasil dihidupkan", true).await;
            } else if data == "listmode_false" {
                let _ = mgr.db().set_listmode(me.id, false).await;
                api.answer_callback(cb_id, "❌ List mode berhasil dimatikan", true).await;
            } else {
                api.answer_callback(cb_id, "", false).await;
            }
            let st = if mgr.db().get_listmode(me.id).await.unwrap_or(false) { "✅" } else { "❌" };
            let link_disp = link.as_deref().unwrap_or("None");
            let kb = json!({
                "inline_keyboard": [
                    [
                        {"text": "✅", "callback_data": "listmode_true"},
                        {"text": "❌", "callback_data": "listmode_false"}
                    ],
                    [{"text": "🔗 Atur link", "callback_data": "cb_setting_link_listmode"}],
                    [{"text": "🔙 Kembali", "callback_data": "cb_setting_fsub"}]
                ]
            });
            let _ = api
                .edit_html(
                    chat_id,
                    msg_id,
                    &format!(
                        "📂 <b>Fsub List Mode</b>\nFitur ini berfungsi membuat beberapa channel/grup fsub menjadi satu list / satu link join\n\nℹ️ List mode status: {st}\n🔗 Link list fsub: <code>{}</code>",
                        escape_html(link_disp)
                    ),
                    Some(kb),
                    true,
                )
                .await;
        }

        "cb_setting_link_listmode" => {
            let chs = mgr.db().get_chfsub(me.id).await.unwrap_or_default();
            if chs.is_empty() {
                api.answer_callback(cb_id, "ℹ️ Silahkan tambahkan channel fsub terlebih dahulu", true).await;
                return;
            }
            api.answer_callback(cb_id, "", false).await;
            mgr.set_conv_state(me.id, user_id, ConvState::AwaitListModeLink);
            let mut ch_lines = Vec::new();
            for (i, cid) in chs.iter().enumerate() {
                let title = fetch_chat_title_or_name(api, *cid).await;
                ch_lines.push(format!("  {}. {} | <code>{cid}</code>", i + 1, escape_html(&title)));
            }
            let kb = json!({"inline_keyboard": [[{"text": "❌ Batalkan", "callback_data": "cb_setting_listmode"}]]});
            let _ = api
                .edit_html(
                    chat_id,
                    msg_id,
                    &format!(
                        "📊 <b>Daftar Channel/Grup Fsub</b>\n{}\n\n❗️Lakukan step-step berikut:\n1. Buat daftar list (Folder Telegram)\n2. Masukkan semua channel/grup di atas\n3. Kirim link <code>https://t.me/addlist/...</code>",
                        ch_lines.join("\n")
                    ),
                    Some(kb),
                    true,
                )
                .await;
        }

        // --- START TEXT ---
        "cb_setting_starttext" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.clear_conv_state(me.id, user_id);
            let cur = mgr.db().get_start_text(me.id).await.unwrap_or_default();
            let kb = json!({
                "inline_keyboard": [
                    [{"text": "↪️ Set ke Default", "callback_data": "cb_default_starttext"}],
                    [{"text": "✏️ Set start text", "callback_data": "cb_tambah_starttext"}],
                    [{"text": "🔙 Kembali", "callback_data": "cb_setting_all"}]
                ]
            });
            let _ = api.edit_html(chat_id, msg_id, &markdown_to_telegram_html(&cur), Some(kb), true).await;
        }

        "cb_tambah_starttext" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.set_conv_state(me.id, user_id, ConvState::AwaitStartText);
            let kb = json!({"inline_keyboard": [[{"text": "❌ Batalkan", "callback_data": "cb_setting_starttext"}]]});
            let _ = api
                .edit_html(
                    chat_id,
                    msg_id,
                    &format!("👉 <b>Silahkan kirimkan Text</b>, untuk dijadikan tampilan <b>Text Start</b> bot anda.\n\n{MARKDOWN_GUIDE_HTML}"),
                    Some(kb),
                    true,
                )
                .await;
        }

        "cb_default_starttext" => {
            api.answer_callback(cb_id, "", false).await;
            let _ = mgr.db().remove_start_text(me.id).await;
            let kb = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_starttext"}]]});
            let _ = api.edit_html(chat_id, msg_id, "↪️ Text <b>start</b> berhasil di set ke Default", Some(kb), true).await;
        }

        // --- BUTTON TEXT & WARNA TOMBOL (PRO) ---
        "cb_setting_buttontext" => {
            let plan = mgr.db().get_plan(me.id).await.unwrap_or_else(|_| "fsub".into());
            if !is_pro_plan(&plan) {
                api.answer_callback(cb_id, "⭐ Untuk bisa menggunakan Fitur ini, Upgrade bot mu ke Fsub Pro", true).await;
                return;
            }
            api.answer_callback(cb_id, "", false).await;
            mgr.clear_conv_state(me.id, user_id);
            render_button_text_setting(mgr, me.id, api, chat_id, msg_id).await;
        }

        "cb_tambah_buttontext" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.set_conv_state(me.id, user_id, ConvState::AwaitButtonText);
            let kb = json!({"inline_keyboard": [[{"text": "❌ Batalkan", "callback_data": "cb_setting_buttontext"}]]});
            let _ = api
                .edit_html(
                    chat_id,
                    msg_id,
                    "Kirimkan teks untuk tampilan <b>Button Text</b> bot.",
                    Some(kb),
                    true,
                )
                .await;
        }

        "cb_default_buttontext" => {
            api.answer_callback(cb_id, "", false).await;
            let _ = mgr.db().remove_button_text(me.id).await;
            let kb = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_buttontext"}]]});
            let _ = api.edit_html(chat_id, msg_id, "↪️ Text, Emoji &amp; Warna <b>Button</b> berhasil di set ke <b>Default</b>", Some(kb), true).await;
        }

        "cb_custom_per_button" => {
            let plan = mgr.db().get_plan(me.id).await.unwrap_or_else(|_| "fsub".into());
            if !is_pro_plan(&plan) {
                api.answer_callback(cb_id, "⭐ Fitur khusus Fsub Pro.", true).await;
                return;
            }
            api.answer_callback(cb_id, "", false).await;
            mgr.clear_conv_state(me.id, user_id);
            render_per_button_list(mgr, me.id, api, chat_id, msg_id).await;
        }

        // --- MODE VVIP (PRO) ---
        "cb_setting_modevvip" => {
            let plan = mgr.db().get_plan(me.id).await.unwrap_or_else(|_| "fsub".into());
            if !is_pro_plan(&plan) {
                api.answer_callback(cb_id, "⭐ Untuk bisa menggunakan Fitur ini, Upgrade bot mu ke Fsub Pro", true).await;
                return;
            }
            api.answer_callback(cb_id, "", false).await;
            mgr.clear_conv_state(me.id, user_id);
            let enabled = mgr.db().is_vvip_enabled(me.id).await.unwrap_or(false);
            let chs = mgr.db().get_channels_vvip(me.id).await.unwrap_or_default();
            let st = if enabled { "✅" } else { "❌" };
            let kb = json!({
                "inline_keyboard": [
                    [{"text": "Mode VVIP", "callback_data": "cb_setting_statusvvip"}],
                    [
                        {"text": "Text VVIP", "callback_data": "cb_text_awal"},
                        {"text": "Text Payment", "callback_data": "cb_text_payment"}
                    ],
                    [{"text": "Setting Channel/Grup", "callback_data": "cb_ganti_channel"}],
                    [{"text": "🔙 Kembali", "callback_data": "cb_setting_all"}]
                ]
            });
            let _ = api
                .edit_html(
                    chat_id,
                    msg_id,
                    &format!(
                        "⭐ <i>Dengan fitur ini kalian bisa lebih mudah dalam melakukan transaksi Grup/Channel VVIP berbayar.</i>\n\n\
                         • <code>/joinvvip</code> atau <code>/join</code> — Untuk Join VVIP\n\n\
                         ⚙️ <b>Setting Mode VVIP:</b>\n\
                         • Mode VVIP: {st}\n\
                         • Jumlah Channel/Grup VVIP: <code>{}</code>",
                        chs.len()
                    ),
                    Some(kb),
                    true,
                )
                .await;
        }

        "cb_setting_statusvvip" => {
            api.answer_callback(cb_id, "", false).await;
            let st = if mgr.db().is_vvip_enabled(me.id).await.unwrap_or(false) { "✅" } else { "❌" };
            let kb = json!({
                "inline_keyboard": [
                    [
                        {"text": "✅", "callback_data": "vvip_true"},
                        {"text": "❌", "callback_data": "vvip_false"}
                    ],
                    [{"text": "🔙 Kembali", "callback_data": "cb_setting_modevvip"}]
                ]
            });
            let _ = api.edit_html(chat_id, msg_id, &format!("💰 <b>MODE VVIP</b>\n\nVVIP status: {st}"), Some(kb), true).await;
        }

        "vvip_true" | "vvip_false" => {
            let on = data == "vvip_true";
            let _ = mgr.db().set_vvip(me.id, on).await;
            api.answer_callback(cb_id, "", false).await;
            let kb = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_modevvip"}]]});
            let msg_txt = if on {
                "✅ Mode VVIP berhasil dihidupkan"
            } else {
                "❌ Mode VVIP berhasil dimatikan"
            };
            let _ = api.edit_html(chat_id, msg_id, msg_txt, Some(kb), true).await;
        }

        "cb_text_awal" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.set_conv_state(me.id, user_id, ConvState::AwaitVvipText);
            let kb = json!({"inline_keyboard": [[{"text": "❌ Batalkan", "callback_data": "cb_setting_modevvip"}]]});
            let _ = api.edit_html(chat_id, msg_id, &format!("👉 Silahkan kirimkan text VVIP!\n\n{MARKDOWN_GUIDE_HTML}"), Some(kb), true).await;
        }

        "cb_text_payment" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.set_conv_state(me.id, user_id, ConvState::AwaitVvipPaymentText);
            let kb = json!({"inline_keyboard": [[{"text": "❌ Batalkan", "callback_data": "cb_setting_modevvip"}]]});
            let _ = api.edit_html(chat_id, msg_id, &format!("👉 Silahkan kirimkan text Payment VVIP!\n\n{MARKDOWN_GUIDE_HTML}"), Some(kb), true).await;
        }

        "cb_ganti_channel" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.clear_conv_state(me.id, user_id);
            let chs = mgr.db().get_channels_vvip(me.id).await.unwrap_or_default();
            let mut rows = Vec::new();
            for cid in &chs {
                let title = fetch_chat_title_or_name(api, *cid).await;
                rows.push(vec![json!({"text": title, "callback_data": format!("setting_ch {cid}")})]);
            }
            rows.push(vec![json!({"text": "➕ Add", "callback_data": "add_ch_grup"})]);
            rows.push(vec![json!({"text": "🔙 Kembali", "callback_data": "cb_setting_modevvip"})]);
            let txt = if chs.is_empty() {
                "Kamu belum memiliki channel/grup VVIP yang tertaut!"
            } else {
                "Pilih channel/grup VVIP yang ingin kamu setting 👇"
            };
            let _ = api.edit_html(chat_id, msg_id, txt, Some(json!({"inline_keyboard": rows})), true).await;
        }

        "add_ch_grup" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.set_conv_state(me.id, user_id, ConvState::AwaitVvipChannel);
            let kb = json!({"inline_keyboard": [[{"text": "❌ Batalkan", "callback_data": "cb_setting_modevvip"}]]});
            let _ = api.edit_html(chat_id, msg_id, "👉 Silahkan masukan ID Grup/Channel VVIP (<code>-100xxxxx</code>)", Some(kb), true).await;
        }

        // --- KONTEN EDITOR (PRO) ---
        "cb_setting_post" => {
            let plan = mgr.db().get_plan(me.id).await.unwrap_or_else(|_| "fsub".into());
            if !is_pro_plan(&plan) {
                api.answer_callback(cb_id, "⭐ Untuk bisa menggunakan Fitur ini, Upgrade bot mu ke Fsub Pro", true).await;
                return;
            }
            api.answer_callback(cb_id, "", false).await;
            mgr.clear_conv_state(me.id, user_id);
            let (html, kb) = render_post_editor(mgr, me.id, true).await;
            let _ = api.edit_html(chat_id, msg_id, &html, Some(kb), true).await;
        }

        "cb_setting_post_remove_photo" => {
            api.answer_callback(cb_id, "", false).await;
            let _ = api.delete_message(chat_id, msg_id).await;
            mgr.clear_conv_state(me.id, user_id);
            let (html, kb) = render_post_editor(mgr, me.id, true).await;
            let _ = api.send_html(chat_id, &html, Some(kb), None, true, None).await;
        }

        "cb_add_text" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.set_conv_state(me.id, user_id, ConvState::AwaitPostText);
            let kb = json!({
                "inline_keyboard": [
                    [{"text": "🗑️ Hapus Text", "callback_data": "cb_remove_text"}],
                    [{"text": "❌ Batalkan", "callback_data": "cb_setting_post"}]
                ]
            });
            let _ = api.edit_html(chat_id, msg_id, &format!("Sekarang kirimkan teks konten yang ingin Anda atur!\n\n{MARKDOWN_GUIDE_HTML}"), Some(kb), true).await;
        }

        "cb_add_media" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.set_conv_state(me.id, user_id, ConvState::AwaitPostMedia);
            let kb = json!({
                "inline_keyboard": [
                    [{"text": "🗑️ Hapus media", "callback_data": "cb_remove_media"}],
                    [{"text": "❌ Batalkan", "callback_data": "cb_setting_post"}]
                ]
            });
            let _ = api.edit_html(chat_id, msg_id, "👉🏻 <b>Sekarang kirimkan media</b> (foto/video) yang ingin Anda atur.", Some(kb), true).await;
        }

        "cb_add_button" => {
            api.answer_callback(cb_id, "", false).await;
            mgr.set_conv_state(me.id, user_id, ConvState::AwaitPostButton);
            let kb = json!({
                "inline_keyboard": [
                    [{"text": "🗑️ Hapus button URL", "callback_data": "cb_remove_button"}],
                    [{"text": "❌ Batalkan", "callback_data": "cb_setting_post"}]
                ]
            });
            let _ = api
                .edit_html(
                    chat_id,
                    msg_id,
                    "👉🏻 <b>Kirimkan daftar tombol URL:</b>\n\n\
                     <code>[Text tombol](buttonurl:https://t.me/channel)</code>\n\n\
                     • Untuk 2 tombol sejajar, tambah <code>:same</code>:\n\
                     <code>[Channel](buttonurl:https://t.me/a:same)</code>\n\
                     <code>[Owner](buttonurl:https://t.me/b)</code>",
                    Some(kb),
                    true,
                )
                .await;
        }

        "cb_see_text" => {
            let back = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_post"}]]});
            if let Ok(Some(t)) = mgr.db().get_text_post(me.id).await {
                api.answer_callback(cb_id, "", false).await;
                let _ = api.edit_html(chat_id, msg_id, &markdown_to_telegram_html(&t), Some(back), true).await;
            } else {
                api.answer_callback(cb_id, "🤷‍♂ Tidak ada Text yang di set!", true).await;
            }
        }

        "cb_see_media" => {
            let back = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_post_remove_photo"}]]});
            if let Ok(Some(m)) = mgr.db().get_media_post(me.id).await {
                api.answer_callback(cb_id, "", false).await;
                let _ = api.delete_message(chat_id, msg_id).await;
                let _ = api.send_media_by_file_id(user_id, &m.media_type, &m.file_id, None, Some(back)).await;
            } else {
                api.answer_callback(cb_id, "🤷‍♂ Tidak ada Media yang di set!", true).await;
            }
        }

        "cb_see_button" => {
            let btns = mgr.db().get_button_post(me.id).await.unwrap_or_default();
            if btns.is_empty() {
                api.answer_callback(cb_id, "🤷‍♂ Tidak ada Button URL yang di set!", true).await;
                return;
            }
            api.answer_callback(cb_id, "", false).await;
            let raw_txt = btns
                .iter()
                .map(|b| format!("<code>{}</code>", escape_html(b)))
                .collect::<Vec<_>>()
                .join("\n\n");
            let mut kb = build_post_keyboard(&btns).unwrap_or_else(|| json!({"inline_keyboard": []}));
            if let Some(arr) = kb.get_mut("inline_keyboard").and_then(|v| v.as_array_mut()) {
                arr.push(json!([{"text": "🔙 Kembali", "callback_data": "cb_setting_post"}]));
            }
            let _ = api.edit_html(chat_id, msg_id, &raw_txt, Some(kb), true).await;
        }

        "cb_remove_text" | "cb_remove_media" | "cb_remove_button" => {
            api.answer_callback(cb_id, "", false).await;
            let lbl = match data {
                "cb_remove_text" => {
                    let _ = mgr.db().remove_text_post(me.id).await;
                    "<b>Sukses menghapus Text 🚮</b>"
                }
                "cb_remove_media" => {
                    let _ = mgr.db().remove_media_post(me.id).await;
                    "<b>Sukses menghapus Media 🚮</b>"
                }
                _ => {
                    let _ = mgr.db().remove_button_post(me.id).await;
                    "<b>Sukses menghapus Button URL 🚮</b>"
                }
            };
            let kb = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_post"}]]});
            let _ = api.edit_html(chat_id, msg_id, lbl, Some(kb), true).await;
        }

        "cb_post_konten" => {
            let fsubs = mgr.db().get_chfsub(me.id).await.unwrap_or_default();
            if fsubs.is_empty() {
                api.answer_callback(cb_id, "🤷‍♂ Kamu tidak ada Channel Fsub!", true).await;
                return;
            }
            api.answer_callback(cb_id, "", false).await;
            let mut rows = Vec::new();
            for cid in fsubs {
                let title = fetch_chat_title_or_name(api, cid).await;
                rows.push(vec![json!({"text": title, "callback_data": format!("post_ke {cid}")})]);
            }
            rows.push(vec![json!({"text": "Channel Lain 🚀", "callback_data": format!("post_lain {user_id}")})]);
            rows.push(vec![json!({"text": "🔙 Kembali", "callback_data": "cb_setting_post"})]);
            let _ = api.edit_html(chat_id, msg_id, "👉🏻 <b>Silahkan Pilih Channel untuk memposting konten!</b>", Some(json!({"inline_keyboard": rows})), true).await;
        }

        // --- STATISTIK & STATUS ---
        "cb_setting_statistik" => {
            api.answer_callback(cb_id, "", false).await;
            let users = mgr.db().get_users(me.id).await.unwrap_or_default().len();
            let admins = mgr.db().get_admins(me.id).await.unwrap_or_default().len();
            let subs = mgr.db().get_chfsub(me.id).await.unwrap_or_default().len();
            let kb = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_all"}]]});
            let _ = api
                .edit_html(
                    chat_id,
                    msg_id,
                    &format!("📊 <b>Statistik Bot:</b>\n\n• Jumlah User: <code>{users}</code>\n• Jumlah Admin: <code>{admins}</code>\n• Jumlah Ch Fsub: <code>{subs}</code>"),
                    Some(kb),
                    true,
                )
                .await;
        }

        "cb_setting_status" => {
            api.answer_callback(cb_id, "", false).await;
            let plan = mgr.db().get_plan(me.id).await.unwrap_or_else(|_| "fsub".into());
            let exp = mgr
                .db()
                .get_expired(me.id)
                .await
                .ok()
                .flatten()
                .map(|d| d.with_timezone(&Jakarta).format("%A, %d-%B-%Y").to_string())
                .unwrap_or_else(|| "none".into());
            let kb = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_all"}]]});
            let _ = api
                .edit_html(
                    chat_id,
                    msg_id,
                    &format!(
                        "⚡ <b>Status bot:</b>\n\n• Name: {}\n• Id: <code>{}</code>\n• Plan: {}\n• Expired: <code>{exp}</code>",
                        escape_html(&me.first_name),
                        me.id,
                        escape_html(&plan)
                    ),
                    Some(kb),
                    true,
                )
                .await;
        }

        // --- PARAMETERIZED CALLBACKS ---
        other => {
            if let Some(style_raw) = other.strip_prefix("btn_style ") {
                let plan = mgr.db().get_plan(me.id).await.unwrap_or_else(|_| "fsub".into());
                if !is_pro_plan(&plan) {
                    api.answer_callback(cb_id, "⭐ Fitur khusus Fsub Pro.", true).await;
                    return;
                }
                let norm = normalize_button_style(style_raw);
                let _ = mgr.db().set_button_style(me.id, &norm).await;
                let lbl = match norm.as_str() {
                    "primary" => "Biru",
                    "success" => "Hijau",
                    "danger" => "Merah",
                    _ => "Default",
                };
                api.answer_callback(cb_id, &format!("✅ Warna tombol default diubah ke {lbl}"), false).await;
                render_button_text_setting(mgr, me.id, api, chat_id, msg_id).await;
            } else if let Some(cid_s) = other.strip_prefix("cb_btn_ch ") {
                if let Ok(cid) = cid_s.trim().parse::<i64>() {
                    api.answer_callback(cb_id, "", false).await;
                    mgr.clear_conv_state(me.id, user_id);
                    render_channel_button_setting(mgr, me.id, cid, api, chat_id, msg_id).await;
                }
            } else if let Some(cid_s) = other.strip_prefix("cb_edit_btn_ch ") {
                if let Ok(cid) = cid_s.trim().parse::<i64>() {
                    api.answer_callback(cb_id, "", false).await;
                    mgr.set_conv_state(me.id, user_id, ConvState::AwaitChannelButtonText { channel_id: cid });
                    let kb = json!({"inline_keyboard": [[{"text": "❌ Batalkan", "callback_data": format!("cb_btn_ch {cid}")}]]});
                    let _ = api
                        .edit_html(
                            chat_id,
                            msg_id,
                            &format!(
                                "👉 <b>Kirimkan Teks Tombol</b> khusus untuk channel <code>{cid}</code>.\n\n\
                                 ✨ Bisa langsung sertakan emoji premium di depan teks!"
                            ),
                            Some(kb),
                            true,
                        )
                        .await;
                }
            } else if let Some(rest) = other.strip_prefix("btn_ch_style ") {
                let mut sp = rest.split_whitespace();
                if let (Some(cid_s), Some(st_raw)) = (sp.next(), sp.next()) {
                    if let Ok(cid) = cid_s.parse::<i64>() {
                        let _ = mgr
                            .db()
                            .set_channel_button_override(me.id, cid, None, Some(st_raw))
                            .await;
                        let lbl = match normalize_button_style(st_raw).as_str() {
                            "primary" => "Biru",
                            "success" => "Hijau",
                            "danger" => "Merah",
                            _ => "Default",
                        };
                        api.answer_callback(cb_id, &format!("✅ Warna tombol diubah ke {lbl}"), false).await;
                        render_channel_button_setting(mgr, me.id, cid, api, chat_id, msg_id).await;
                    }
                }
            } else if let Some(cid_s) = other.strip_prefix("btn_ch_reset ") {
                if let Ok(cid) = cid_s.trim().parse::<i64>() {
                    let _ = mgr.db().remove_channel_button_override(me.id, cid).await;
                    api.answer_callback(cb_id, "↪️ Dikembalikan ke default", false).await;
                    render_channel_button_setting(mgr, me.id, cid, api, chat_id, msg_id).await;
                }
            } else if let Some(aid_s) = other.strip_prefix("cb_hapus_admin ") {
                if let Ok(aid) = aid_s.trim().parse::<i64>() {
                    api.answer_callback(cb_id, "", false).await;
                    let _ = mgr.db().remove_admin(me.id, aid).await;
                    let name = fetch_chat_title_or_name(api, aid).await;
                    let kb = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_admin"}]]});
                    let _ = api.edit_html(chat_id, msg_id, &format!("🚮 admin <code>{}</code> berhasil dihapus", escape_html(&name)), Some(kb), true).await;
                }
            } else if let Some(cid_s) = other.strip_prefix("cb_hapus_fsub ") {
                if let Ok(cid) = cid_s.trim().parse::<i64>() {
                    api.answer_callback(cb_id, "", false).await;
                    let _ = mgr.db().remove_chfsub(me.id, cid).await;
                    let _ = mgr.reback_fsub(api, me.id).await;
                    let name = fetch_chat_title_or_name(api, cid).await;
                    let kb = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_fsub"}]]});
                    let _ = api.edit_html(chat_id, msg_id, &format!("🚮 channel/grup <code>{}</code> berhasil dihapus", escape_html(&name)), Some(kb), true).await;
                }
            } else if let Some(cid_s) = other.strip_prefix("setting_ch ") {
                if let Ok(cid) = cid_s.trim().parse::<i64>() {
                    api.answer_callback(cb_id, "", false).await;
                    mgr.clear_conv_state(me.id, user_id);
                    let title = fetch_chat_title_or_name(api, cid).await;
                    let harga = mgr.db().get_harga_vvip(cid).await.ok().flatten();
                    let kb = json!({
                        "inline_keyboard": [
                            [
                                {"text": "Edit Harga", "callback_data": format!("cb_harga_channel {cid}")},
                                {"text": "Delete", "callback_data": format!("remove_ch_grup {cid}")}
                            ],
                            [{"text": "Kembali", "callback_data": "cb_ganti_channel"}]
                        ]
                    });
                    let _ = api
                        .edit_html(
                            chat_id,
                            msg_id,
                            &format!(
                                "Channel/Group: {}\nID: <code>{cid}</code>\nHarga: <code>{}</code>\n\nTekan button dibawah ini untuk mengkonfigurasi",
                                escape_html(&title),
                                harga.map(|h| h.to_string()).unwrap_or_else(|| "Belum diset".into())
                            ),
                            Some(kb),
                            true,
                        )
                        .await;
                }
            } else if let Some(cid_s) = other.strip_prefix("cb_harga_channel ") {
                if let Ok(cid) = cid_s.trim().parse::<i64>() {
                    api.answer_callback(cb_id, "", false).await;
                    mgr.set_conv_state(me.id, user_id, ConvState::AwaitVvipHarga { channel_id: cid });
                    let kb = json!({"inline_keyboard": [[{"text": "❌ Batalkan", "callback_data": format!("setting_ch {cid}")}]]});
                    let _ = api.edit_html(chat_id, msg_id, &format!("👉 Masukkan jumlah harga untuk Channel/Grup <code>{cid}</code>"), Some(kb), true).await;
                }
            } else if let Some(cid_s) = other.strip_prefix("remove_ch_grup ") {
                if let Ok(cid) = cid_s.trim().parse::<i64>() {
                    api.answer_callback(cb_id, "", false).await;
                    let _ = mgr.db().remove_channel_vvip(me.id, cid).await;
                    let kb = json!({"inline_keyboard": [[{"text": "Kembali", "callback_data": "cb_ganti_channel"}]]});
                    let _ = api.edit_html(chat_id, msg_id, &format!("✅ Berhasil menghapus channel/grup <code>{cid}</code>"), Some(kb), true).await;
                }
            } else if let Some(cid_s) = other.strip_prefix("post_ke ") {
                if let Ok(target_ch) = cid_s.trim().parse::<i64>() {
                    api.answer_callback(cb_id, "", false).await;
                    execute_post_publish(mgr, me, api, chat_id, msg_id, target_ch, true).await;
                }
            } else if let Some(uid_s) = other.strip_prefix("post_lain ") {
                if let Ok(target_uid) = uid_s.trim().parse::<i64>() {
                    api.answer_callback(cb_id, "", false).await;
                    execute_post_publish(mgr, me, api, chat_id, msg_id, target_uid, false).await;
                }
            }
        }
    }
}

// ==================== HELPERS ====================

async fn render_post_editor(mgr: &BotManager, bot_id: i64, with_back: bool) -> (String, Value) {
    let has_text = mgr.db().get_text_post(bot_id).await.ok().flatten().is_some();
    let has_media = mgr.db().get_media_post(bot_id).await.ok().flatten().is_some();
    let has_btn = !mgr.db().get_button_post(bot_id).await.unwrap_or_default().is_empty();
    let html = format!(
        "🎨 <b>Content Editor</b>\n\n\
         📄 Text {}\n\
         📸 Media {}\n\
         🔠 Url Buttons {}\n\n\
         👉🏻 Gunakan tombol di bawah untuk memilih apa yang ingin Anda atur",
        if has_text { "✅" } else { "❌" },
        if has_media { "✅" } else { "❌" },
        if has_btn { "✅" } else { "❌" }
    );
    let last_btn = if with_back {
        json!([{"text": "🔙 Kembali", "callback_data": "cb_setting_all"}])
    } else {
        json!([{"text": "Tutup", "callback_data": "tutup"}])
    };
    let kb = json!({
        "inline_keyboard": [
            [
                {"text": "📄 Text", "callback_data": "cb_add_text"},
                {"text": "👀 Lihat", "callback_data": "cb_see_text"}
            ],
            [
                {"text": "📸 Media", "callback_data": "cb_add_media"},
                {"text": "👀 Lihat", "callback_data": "cb_see_media"}
            ],
            [
                {"text": "🔠 Url button", "callback_data": "cb_add_button"},
                {"text": "👀 Lihat", "callback_data": "cb_see_button"}
            ],
            [{"text": "📬 Post konten", "callback_data": "cb_post_konten"}],
            last_btn
        ]
    });
    (html, kb)
}

async fn execute_post_publish(
    mgr: &BotManager,
    me: &BotMe,
    api: &TgBotApi,
    chat_id: i64,
    msg_id: i64,
    target_chat: i64,
    is_channel: bool,
) {
    let db_text = mgr.db().get_text_post(me.id).await.ok().flatten();
    let db_media = mgr.db().get_media_post(me.id).await.ok().flatten();
    let db_btns = mgr.db().get_button_post(me.id).await.unwrap_or_default();
    let kb = build_post_keyboard(&db_btns);
    let back = json!({"inline_keyboard": [[{"text": "🔙 Kembali", "callback_data": "cb_setting_post"}]]});

    if db_text.is_none() && db_media.is_none() && kb.is_none() {
        let _ = api.edit_html(chat_id, msg_id, "🤷‍♂ Tidak ada Text/Media/Button URL yang di set!", Some(back), true).await;
        return;
    }

    let html_body = db_text.as_deref().map(markdown_to_telegram_html);
    let sent_res = if let Some(media) = db_media {
        api.send_media_by_file_id(target_chat, &media.media_type, &media.file_id, html_body.as_deref(), kb)
            .await
    } else if let Some(txt) = html_body {
        api.send_html(target_chat, &txt, kb, None, true, None).await
    } else {
        let _ = api.edit_html(chat_id, msg_id, "🤷‍♂ Setel Text atau Media terlebih dahulu!", Some(back), true).await;
        return;
    };

    match sent_res {
        Ok(sent) => {
            if is_channel {
                let sent_mid = sent.get("message_id").and_then(|v| v.as_i64()).unwrap_or(0);
                let link = build_channel_msg_link(target_chat, sent_mid);
                let _ = api
                    .edit_html(
                        chat_id,
                        msg_id,
                        &format!("✅ <i>Konten berhasil di post</i> 👉 <b><a href=\"{link}\">lihat</a></b>"),
                        Some(back),
                        true,
                    )
                    .await;
            } else {
                let _ = api
                    .edit_html(chat_id, msg_id, "👉 <i>Silahkan Forward konten ke Channel Lain!</i>", Some(back), true)
                    .await;
            }
        }
        Err(e) => {
            let _ = api
                .edit_html(
                    chat_id,
                    msg_id,
                    &format!("❌ Gagal memposting konten: <code>{}</code>", escape_html(&e.to_string())),
                    Some(back),
                    true,
                )
                .await;
        }
    }
}

fn build_channel_msg_link(chat_id: i64, msg_id: i64) -> String {
    let bare = chat_id.abs().to_string();
    let short = bare.strip_prefix("100").unwrap_or(&bare);
    format!("https://t.me/c/{short}/{msg_id}")
}

#[allow(clippy::too_many_arguments)]
async fn handle_join_vvip(
    mgr: &BotManager,
    me: &BotMe,
    api: &TgBotApi,
    chat_id: i64,
    msg_id: i64,
    user_id: i64,
    first_name: &str,
    username: Option<&str>,
    edit_msg_id: Option<i64>,
) {
    if !mgr.db().is_vvip_enabled(me.id).await.unwrap_or(false) {
        return;
    }
    let tpl = mgr.db().get_text_vvip(me.id).await.unwrap_or_default();
    let chs = mgr.db().get_channels_vvip(me.id).await.unwrap_or_default();
    let btn_style = mgr.db().get_button_style(me.id).await.unwrap_or_default();
    let style_opt = (!btn_style.is_empty()).then_some(btn_style.as_str());
    let mut rows = Vec::new();
    for cid in chs {
        let title = fetch_chat_title_or_name(api, cid).await;
        let harga = mgr
            .db()
            .get_harga_vvip(cid)
            .await
            .ok()
            .flatten()
            .map(|h| h.to_string())
            .unwrap_or_else(|| "-".into());
        rows.push(vec![apply_button_decor(
            json!({
                "text": format!("{title} | {harga}"),
                "callback_data": format!("cb_payment {cid}")
            }),
            style_opt,
            None,
        )]);
    }
    rows.push(vec![json!({"text": "Tutup", "callback_data": "tutup"})]);
    let html = format_user_template(&tpl, user_id, first_name, username);
    let kb = json!({"inline_keyboard": rows});
    if let Some(emid) = edit_msg_id {
        let _ = api.edit_html(chat_id, emid, &html, Some(kb), true).await;
    } else {
        let _ = api.send_html(chat_id, &html, Some(kb), Some(msg_id), true, None).await;
    }
}

async fn handle_cmd_id(
    mgr: &BotManager,
    me: &BotMe,
    api: &TgBotApi,
    chat_id: i64,
    msg_id: i64,
    user_id: i64,
    args: &[&str],
) {
    if let Some(arg) = args.first() {
        if arg.contains("t.me/c/") || arg.contains("telegram.me/c/") {
            let clean = arg.split('?').next().unwrap_or(arg);
            let segs: Vec<&str> = clean.trim_end_matches('/').split('/').collect();
            if let Some(pos) = segs.iter().position(|&s| s == "c") {
                if let Some(cid) = segs.get(pos + 1) {
                    let _ = api.send_html(chat_id, &format!("<b>ID:</b> <code>-100{cid}</code>"), None, Some(msg_id), true, None).await;
                    return;
                }
            }
        }
        if let Some(cid) = resolve_chat_or_user_id(api, arg).await {
            let _ = api.send_html(chat_id, &format!("<b>ID:</b> <code>{cid}</code>"), None, Some(msg_id), true, None).await;
        } else {
            let _ = api.send_html(chat_id, "Gunakan <code>/id</code> atau <code>/id @username</code> / link channel.", None, Some(msg_id), true, None).await;
        }
        return;
    }

    mgr.set_conv_state(me.id, user_id, ConvState::AwaitIdPicker);
    let kb = json!({
        "keyboard": [
            [
                {"text": "Select user", "request_users": {"request_id": 1, "user_is_bot": false}},
                {"text": "Select bot", "request_users": {"request_id": 2, "user_is_bot": true}}
            ],
            [
                {"text": "Select group", "request_chat": {"request_id": 3, "chat_is_channel": false}},
                {"text": "Select channel", "request_chat": {"request_id": 4, "chat_is_channel": true}}
            ]
        ],
        "resize_keyboard": true,
        "one_time_keyboard": true
    });
    let _ = api
        .send_html(chat_id, "👉 Pilih dibawah ini untuk mencari ID (atau <code>/cancel</code>):", Some(kb), Some(msg_id), true, None)
        .await;
}

async fn render_button_text_setting(
    mgr: &BotManager,
    bot_id: i64,
    api: &TgBotApi,
    chat_id: i64,
    msg_id: i64,
) {
    let raw_cur = mgr.db().get_button_text(bot_id).await.unwrap_or_default();
    let (cur_label, parsed_emoji) = parse_button_text_and_emoji(&raw_cur);
    let legacy_emoji = mgr.db().get_button_emoji_id(bot_id).await.ok().flatten();
    let emoji_id = parsed_emoji.or(legacy_emoji);
    let style = mgr.db().get_button_style(bot_id).await.unwrap_or_default();
    let style_label = match style.as_str() {
        "primary" => "Biru (Primary)",
        "success" => "Hijau (Success)",
        "danger" => "Merah (Danger)",
        _ => "Default",
    };
    let preview_btn = apply_button_decor(
        json!({"text": format!("Preview: {cur_label}"), "callback_data": "cb_alert_dua"}),
        (!style.is_empty()).then_some(style.as_str()),
        emoji_id.as_deref(),
    );
    let kb = json!({
        "inline_keyboard": [
            [preview_btn],
            [{"text": "✏️ Set Teks Default", "callback_data": "cb_tambah_buttontext"}],
            [
                {"text": if style.is_empty() { "• Default" } else { "Default" }, "callback_data": "btn_style default"},
                {"text": if style == "primary" { "• Biru" } else { "Biru" }, "callback_data": "btn_style primary", "style": "primary"},
                {"text": if style == "success" { "• Hijau" } else { "Hijau" }, "callback_data": "btn_style success", "style": "success"},
                {"text": if style == "danger" { "• Merah" } else { "Merah" }, "callback_data": "btn_style danger", "style": "danger"}
            ],
            [{"text": "🎨 Custom Per Button (Per Channel)", "callback_data": "cb_custom_per_button", "style": "primary"}],
            [{"text": "↪️ Reset Semua ke Default", "callback_data": "cb_default_buttontext"}],
            [{"text": "🔙 Kembali", "callback_data": "cb_setting_all"}]
        ]
    });
    let html = format!(
        "🎛 <b>Pengaturan Button Text &amp; Warna Tombol</b>\n\n\
         • <b>Teks Default:</b> {}\n\
         • <b>Warna Default:</b> <code>{style_label}</code>\n\n\
         Atur tampilan default di bawah, atau tekan <b>Custom Per Button</b> untuk mengatur teks &amp; warna tiap tombol channel satu per satu.",
        escape_html(&cur_label)
    );
    let _ = api.edit_html(chat_id, msg_id, &html, Some(kb), true).await;
}

async fn render_per_button_list(
    mgr: &BotManager,
    bot_id: i64,
    api: &TgBotApi,
    chat_id: i64,
    msg_id: i64,
) {
    let fsubs = mgr.db().get_chfsub(bot_id).await.unwrap_or_default();
    let overrides = mgr.db().get_button_overrides(bot_id).await.unwrap_or_default();
    let raw_def = mgr.db().get_button_text(bot_id).await.unwrap_or_default();
    let (def_lbl, def_emo) = parse_button_text_and_emoji(&raw_def);
    let def_style = mgr.db().get_button_style(bot_id).await.unwrap_or_default();

    let mut rows: Vec<Vec<Value>> = Vec::new();
    for (idx, cid) in fsubs.iter().copied().enumerate() {
        let title = fetch_chat_title_or_name(api, cid).await;
        let (lbl, emo, st) = if let Some(ov) = overrides.get(&cid) {
            let (l, e) = if !ov.text.trim().is_empty() {
                parse_button_text_and_emoji(&ov.text)
            } else {
                (def_lbl.clone(), def_emo.clone())
            };
            (l, e, ov.style.clone().unwrap_or_else(|| def_style.clone()))
        } else {
            (def_lbl.clone(), def_emo.clone(), def_style.clone())
        };
        rows.push(vec![apply_button_decor(
            json!({
                "text": format!("#{} {} ({})", idx + 1, lbl, title),
                "callback_data": format!("cb_btn_ch {cid}")
            }),
            (!st.is_empty()).then_some(st.as_str()),
            emo.as_deref(),
        )]);
    }
    rows.push(vec![json!({"text": "🔙 Kembali", "callback_data": "cb_setting_buttontext"})]);
    let txt = if fsubs.is_empty() {
        "Belum ada Channel Force-Sub. Tambahkan terlebih dahulu di menu Ch fsub."
    } else {
        "<b>Custom Per Button</b>\n\nPilih channel di bawah untuk mengatur teks dan warna tombolnya:"
    };
    let _ = api.edit_html(chat_id, msg_id, txt, Some(json!({"inline_keyboard": rows})), true).await;
}

async fn render_channel_button_setting(
    mgr: &BotManager,
    bot_id: i64,
    cid: i64,
    api: &TgBotApi,
    chat_id: i64,
    msg_id: i64,
) {
    let title = fetch_chat_title_or_name(api, cid).await;
    let overrides = mgr.db().get_button_overrides(bot_id).await.unwrap_or_default();
    let raw_def = mgr.db().get_button_text(bot_id).await.unwrap_or_default();
    let (def_lbl, def_emo) = parse_button_text_and_emoji(&raw_def);
    let def_style = mgr.db().get_button_style(bot_id).await.unwrap_or_default();

    let ov = overrides.get(&cid);
    let (cur_lbl, cur_emo) = match ov.filter(|o| !o.text.trim().is_empty()) {
        Some(o) => parse_button_text_and_emoji(&o.text),
        None => (def_lbl, def_emo),
    };
    let cur_style = ov
        .and_then(|o| o.style.clone())
        .unwrap_or_else(|| def_style);
    let style_label = match cur_style.as_str() {
        "primary" => "Biru (Primary)",
        "success" => "Hijau (Success)",
        "danger" => "Merah (Danger)",
        _ => "Default",
    };

    let preview_btn = apply_button_decor(
        json!({"text": format!("Preview: {cur_lbl}"), "callback_data": "cb_alert_dua"}),
        (!cur_style.is_empty()).then_some(cur_style.as_str()),
        cur_emo.as_deref(),
    );
    let kb = json!({
        "inline_keyboard": [
            [preview_btn],
            [{"text": "✏️ Ubah Teks Button", "callback_data": format!("cb_edit_btn_ch {cid}")}],
            [
                {"text": if cur_style.is_empty() { "• Default" } else { "Default" }, "callback_data": format!("btn_ch_style {cid} default")},
                {"text": if cur_style == "primary" { "• Biru" } else { "Biru" }, "callback_data": format!("btn_ch_style {cid} primary"), "style": "primary"},
                {"text": if cur_style == "success" { "• Hijau" } else { "Hijau" }, "callback_data": format!("btn_ch_style {cid} success"), "style": "success"},
                {"text": if cur_style == "danger" { "• Merah" } else { "Merah" }, "callback_data": format!("btn_ch_style {cid} danger"), "style": "danger"}
            ],
            [{"text": "↪️ Ikut Default", "callback_data": format!("btn_ch_reset {cid}")}],
            [{"text": "🔙 Kembali", "callback_data": "cb_custom_per_button"}]
        ]
    });
    let html = format!(
        "🎨 <b>Custom Button Channel</b>\n\n\
         • <b>Channel:</b> {} (<code>{cid}</code>)\n\
         • <b>Teks Button:</b> {}\n\
         • <b>Warna Button:</b> <code>{style_label}</code>",
        escape_html(&title),
        escape_html(&cur_lbl)
    );
    let _ = api.edit_html(chat_id, msg_id, &html, Some(kb), true).await;
}

#[allow(clippy::too_many_arguments)]
async fn handle_child_broadcast(
    mgr: &BotManager,
    me: &BotMe,
    api: &TgBotApi,
    msg: &Value,
    chat_id: i64,
    msg_id: i64,
    _full_text: &str,
    exclude_admins: bool,
) {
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
        let _ = api.send_html(chat_id, "Berikan teks atau balas ke pesan.", None, Some(msg_id), true, None).await;
        return;
    }
    let wait = api
        .send_html(chat_id, "📢 <code>Memulai broadcast...</code>", None, Some(msg_id), true, None)
        .await
        .ok();
    let users = mgr.db().get_users(me.id).await.unwrap_or_default();
    let owner = mgr.db().get_owner(me.id).await.ok().flatten();
    let admins = mgr.db().get_admins(me.id).await.unwrap_or_default();

    let total = users.len();
    let mut ok = 0usize;
    let mut fail = 0usize;
    for uid in users {
        if exclude_admins && (owner == Some(uid) || admins.contains(&uid)) {
            continue;
        }
        let res = if let Some(rep) = reply_msg {
            let from_mid = rep.get("message_id").and_then(|v| v.as_i64()).unwrap_or(0);
            api.copy_message(uid, chat_id, from_mid, false, None, None).await.map(|_| ())
        } else {
            api.send_html(uid, &bc_html, None, None, true, None).await.map(|_| ())
        };
        match res {
            Ok(_) => ok += 1,
            Err(e) => {
                if let Some(secs) = parse_flood_secs(&e.to_string()) {
                    if secs <= 60 {
                        tokio::time::sleep(Duration::from_secs(secs)).await;
                    }
                }
                fail += 1;
            }
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    let status = format!(
        "<b>Berhasil Mengirim Pesan Ke:</b>\n\n• Berhasil: <code>{ok}</code>\n• Gagal: <code>{fail}</code>\n• Total Pengguna: <code>{total}</code>"
    );
    if let Some(wm) = wait.and_then(|v| v.get("message_id").and_then(|m| m.as_i64())) {
        let _ = api.edit_html(chat_id, wm, &status, None, true).await;
    } else {
        let _ = api.send_html(chat_id, &status, None, None, true, None).await;
    }
}

fn build_font_page_keyboard(page: usize) -> Value {
    let entries = if page == 0 { FONT_PAGE_0 } else { FONT_PAGE_1 };
    let mut rows: Vec<Vec<Value>> = Vec::new();
    let mut temp = Vec::new();
    for &(label, key) in entries {
        temp.push(json!({"text": label, "callback_data": format!("get {key}")}));
        if temp.len() == 2 {
            rows.push(std::mem::take(&mut temp));
        }
    }
    if !temp.is_empty() {
        rows.push(temp);
    }
    if page == 0 {
        rows.push(vec![json!({"text": "⊳", "callback_data": "next_f_"})]);
    } else {
        rows.push(vec![json!({"text": "⊲", "callback_data": "prev_f_"})]);
    }
    json!({"inline_keyboard": rows})
}

fn extract_db_message_id(msg: &Value, chdb: i64) -> Option<i64> {
    if chdb == 0 {
        return None;
    }
    // 1. Forwarded message from `chdb` (Bot API 7+ `forward_origin` + legacy `forward_from_chat`)
    if let Some(fcid) = msg
        .pointer("/forward_origin/chat/id")
        .or_else(|| msg.pointer("/forward_from_chat/id"))
        .and_then(|v| v.as_i64())
    {
        if fcid == chdb {
            return msg
                .pointer("/forward_origin/message_id")
                .or_else(|| msg.get("forward_from_message_id"))
                .and_then(|v| v.as_i64());
        }
        return None;
    }
    // 2. Link `https://t.me/c/<id>/<msg_id>` or `https://telegram.me/c/<id>/<msg_id>`
    let text = msg.get("text").and_then(|v| v.as_str())?.trim();
    let clean = text.split('?').next().unwrap_or(text).trim_end_matches('/');
    let segs: Vec<&str> = clean.split('/').collect();
    if let Some(pos) = segs.iter().position(|&s| s == "c") {
        let cid_str = segs.get(pos + 1)?;
        let mid_str = segs.last()?;
        if format!("-100{cid_str}") == chdb.to_string() {
            return mid_str.parse::<i64>().ok();
        }
    }
    None
}

async fn resolve_chat_or_user_id(api: &TgBotApi, raw: &str) -> Option<i64> {
    let trimmed = raw.trim();
    if let Ok(id) = trimmed.parse::<i64>() {
        return Some(id);
    }
    let clean = trimmed
        .trim_start_matches("https://")
        .trim_start_matches("http://")
        .trim_start_matches("t.me/")
        .trim_start_matches("telegram.me/")
        .trim_start_matches('@')
        .split('/')
        .next()?;
    if clean.is_empty() {
        return None;
    }
    let chat = api.get_chat(json!(format!("@{clean}"))).await.ok()?;
    chat.get("id").and_then(|v| v.as_i64())
}

async fn extract_vvip_proof_base(
    cb: &Value,
    api: &TgBotApi,
    buyer_id: i64,
    cid_opt: Option<i64>,
) -> String {
    if let Some(raw) = cb
        .pointer("/message/caption")
        .or_else(|| cb.pointer("/message/text"))
        .and_then(|v| v.as_str())
    {
        let base = raw.split("\n\n").next().unwrap_or(raw).trim();
        if !base.is_empty() {
            return escape_html(base);
        }
    }
    let buyer_name = fetch_chat_title_or_name(api, buyer_id).await;
    if let Some(cid) = cid_opt {
        let title = fetch_chat_title_or_name(api, cid).await;
        format!(
            "Grup/Channel: {}\nBuyer: <a href=\"tg://user?id={buyer_id}\">{}</a>",
            escape_html(&title),
            escape_html(&buyer_name)
        )
    } else {
        format!(
            "Buyer: <a href=\"tg://user?id={buyer_id}\">{}</a>",
            escape_html(&buyer_name)
        )
    }
}

async fn fetch_user_name_and_username(api: &TgBotApi, id: i64) -> (String, String) {
    if let Ok(chat) = api.get_chat(json!(id)).await {
        let fname = chat
            .get("first_name")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("Buyer")
            .to_string();
        let uname = chat
            .get("username")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        return (fname, uname);
    }
    (format!("User {id}"), String::new())
}

async fn fetch_chat_title_or_name(api: &TgBotApi, id: i64) -> String {
    if let Ok(chat) = api.get_chat(json!(id)).await {
        if let Some(t) = chat.get("title").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
            return t.to_string();
        }
        if let Some(f) = chat.get("first_name").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
            return f.to_string();
        }
    }
    format!("{id}")
}

fn parse_flood_secs(s: &str) -> Option<u64> {
    let idx = s.find("FLOOD_WAIT_")?;
    let digits: String = s[idx + 11..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits.parse().ok()
}
