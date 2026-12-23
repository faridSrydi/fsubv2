use anyhow::{anyhow, Result};
use base64::Engine;
use reqwest::multipart;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotMe {
    pub id: i64,
    pub first_name: String,
    pub username: String,
}

#[derive(Debug, Clone)]
pub struct TgBotApi {
    http: reqwest::Client,
    token: String,
}

impl TgBotApi {
    pub fn new(http: reqwest::Client, token: String) -> Self {
        Self { http, token }
    }

    pub fn token(&self) -> &str {
        &self.token
    }

    fn url(&self, method: &str) -> String {
        format!("https://api.telegram.org/bot{}/{method}", self.token)
    }

    pub async fn call(&self, method: &str, body: Value) -> Result<Value> {
        let resp = self
            .http
            .post(self.url(method))
            .json(&body)
            .timeout(Duration::from_secs(30))
            .send()
            .await?;
        let val: Value = resp.json().await?;
        if val.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
            Ok(val.get("result").cloned().unwrap_or(Value::Null))
        } else {
            let desc = val
                .get("description")
                .and_then(|v| v.as_str())
                .unwrap_or("Telegram API error");
            let retry_after = val.pointer("/parameters/retry_after").and_then(|v| v.as_u64());
            if let Some(sec) = retry_after {
                Err(anyhow!("FLOOD_WAIT_{sec}: {desc}"))
            } else {
                Err(anyhow!("{desc}"))
            }
        }
    }

    pub async fn get_me(&self) -> Result<BotMe> {
        let res = self.call("getMe", json!({})).await?;
        let id = res
            .get("id")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| anyhow!("getMe tidak mengembalikan id"))?;
        let first_name = res
            .get("first_name")
            .and_then(|v| v.as_str())
            .unwrap_or("FsubBot")
            .to_string();
        let username = res
            .get("username")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        Ok(BotMe {
            id,
            first_name,
            username,
        })
    }

    pub async fn delete_webhook(&self) -> Result<()> {
        let _ = self
            .call("deleteWebhook", json!({ "drop_pending_updates": false }))
            .await?;
        Ok(())
    }

    pub async fn get_updates(&self, offset: i64, timeout_secs: u64) -> Result<Vec<Value>> {
        let resp = self
            .http
            .post(self.url("getUpdates"))
            .json(&json!({
                "offset": offset,
                "timeout": timeout_secs,
                "allowed_updates": ["message", "callback_query", "channel_post", "my_chat_member"],
            }))
            .timeout(Duration::from_secs(timeout_secs + 15))
            .send()
            .await?;
        let val: Value = resp.json().await?;
        if !val.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
            let code = val.get("error_code").and_then(|v| v.as_i64()).unwrap_or(0);
            let desc = val
                .get("description")
                .and_then(|v| v.as_str())
                .unwrap_or("getUpdates failed");
            return Err(anyhow!("HTTP {code}: {desc}"));
        }
        Ok(val
            .get("result")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default())
    }

    pub async fn send_html(
        &self,
        chat_id: i64,
        html: &str,
        reply_markup: Option<Value>,
        reply_to: Option<i64>,
        disable_preview: bool,
        effect_id: Option<&str>,
    ) -> Result<Value> {
        let mut payload = json!({
            "chat_id": chat_id,
            "text": html,
            "parse_mode": "HTML",
            "disable_web_page_preview": disable_preview,
        });
        if let Some(rm) = reply_markup {
            payload["reply_markup"] = rm;
        }
        if let Some(rid) = reply_to {
            payload["reply_to_message_id"] = json!(rid);
        }
        if let Some(eff) = effect_id {
            payload["message_effect_id"] = json!(eff);
        }
        match self.call("sendMessage", payload.clone()).await {
            Ok(v) => Ok(v),
            Err(e) => {
                let err_s = e.to_string();
                if err_s.contains("FLOOD_WAIT_")
                    || err_s.contains("bot was blocked")
                    || err_s.contains("user is deactivated")
                    || err_s.contains("chat not found")
                {
                    return Err(e);
                }
                // Retry 1: strip custom button icons (in case bot owner is non-Premium or ID invalid)
                // while keeping HTML formatting & button style intact.
                let stripped_icon = payload
                    .get_mut("reply_markup")
                    .is_some_and(|rm| strip_markup_field(rm, "icon_custom_emoji_id"));
                if stripped_icon {
                    if let Ok(v) = self.call("sendMessage", payload.clone()).await {
                        return Ok(v);
                    }
                }
                // Retry 2: fallback without parse_mode / effect_id / style
                if let Some(rm) = payload.get_mut("reply_markup") {
                    strip_markup_field(rm, "style");
                }
                if let Some(m) = payload.as_object_mut() {
                    m.remove("parse_mode");
                    m.remove("message_effect_id");
                    m.remove("reply_to_message_id");
                }
                self.call("sendMessage", payload).await
            }
        }
    }

    pub async fn send_html_to_username(&self, username: &str, html: &str) -> Result<Value> {
        let chat = if username.starts_with('@') {
            username.to_string()
        } else {
            format!("@{username}")
        };
        self.call(
            "sendMessage",
            json!({
                "chat_id": chat,
                "text": html,
                "parse_mode": "HTML",
                "disable_web_page_preview": true,
            }),
        )
        .await
    }

    pub async fn edit_html(
        &self,
        chat_id: i64,
        message_id: i64,
        html: &str,
        reply_markup: Option<Value>,
        disable_preview: bool,
    ) -> Result<Value> {
        let mut payload = json!({
            "chat_id": chat_id,
            "message_id": message_id,
            "text": html,
            "parse_mode": "HTML",
            "disable_web_page_preview": disable_preview,
        });
        if let Some(rm) = reply_markup {
            payload["reply_markup"] = rm;
        }
        match self.call("editMessageText", payload.clone()).await {
            Ok(v) => Ok(v),
            Err(e) => {
                let s = e.to_string();
                if s.contains("message is not modified") {
                    return Ok(Value::Null);
                }
                let stripped_icon = payload
                    .get_mut("reply_markup")
                    .is_some_and(|rm| strip_markup_field(rm, "icon_custom_emoji_id"));
                if stripped_icon {
                    if let Ok(v) = self.call("editMessageText", payload.clone()).await {
                        return Ok(v);
                    }
                }
                if let Some(rm) = payload.get_mut("reply_markup") {
                    strip_markup_field(rm, "style");
                }
                if let Some(m) = payload.as_object_mut() {
                    m.remove("parse_mode");
                }
                self.call("editMessageText", payload).await
            }
        }
    }

    pub async fn edit_caption_html(
        &self,
        chat_id: i64,
        message_id: i64,
        caption_html: &str,
        reply_markup: Option<Value>,
    ) -> Result<Value> {
        let mut payload = json!({
            "chat_id": chat_id,
            "message_id": message_id,
            "caption": caption_html,
            "parse_mode": "HTML",
        });
        if let Some(rm) = reply_markup {
            payload["reply_markup"] = rm;
        }
        match self.call("editMessageCaption", payload.clone()).await {
            Ok(v) => Ok(v),
            Err(e) => {
                let s = e.to_string();
                if s.contains("message is not modified") {
                    return Ok(Value::Null);
                }
                let stripped_icon = payload
                    .get_mut("reply_markup")
                    .is_some_and(|rm| strip_markup_field(rm, "icon_custom_emoji_id"));
                if stripped_icon {
                    if let Ok(v) = self.call("editMessageCaption", payload.clone()).await {
                        return Ok(v);
                    }
                }
                if let Some(rm) = payload.get_mut("reply_markup") {
                    strip_markup_field(rm, "style");
                }
                if let Some(m) = payload.as_object_mut() {
                    m.remove("parse_mode");
                }
                self.call("editMessageCaption", payload).await
            }
        }
    }

    pub async fn edit_text_or_caption(
        &self,
        chat_id: i64,
        message_id: i64,
        is_media: bool,
        html: &str,
        reply_markup: Option<Value>,
    ) -> Result<Value> {
        if is_media {
            match self
                .edit_caption_html(chat_id, message_id, html, reply_markup.clone())
                .await
            {
                Ok(v) => Ok(v),
                Err(_) => self.edit_html(chat_id, message_id, html, reply_markup, true).await,
            }
        } else {
            match self
                .edit_html(chat_id, message_id, html, reply_markup.clone(), true)
                .await
            {
                Ok(v) => Ok(v),
                Err(_) => {
                    self.edit_caption_html(chat_id, message_id, html, reply_markup)
                        .await
                }
            }
        }
    }

    pub async fn edit_reply_markup(
        &self,
        chat_id: i64,
        message_id: i64,
        reply_markup: Value,
    ) -> Result<Value> {
        self.call(
            "editMessageReplyMarkup",
            json!({
                "chat_id": chat_id,
                "message_id": message_id,
                "reply_markup": reply_markup,
            }),
        )
        .await
    }

    pub async fn delete_message(&self, chat_id: i64, message_id: i64) -> Result<()> {
        let _ = self
            .call(
                "deleteMessage",
                json!({ "chat_id": chat_id, "message_id": message_id }),
            )
            .await;
        Ok(())
    }

    pub async fn pin_message(&self, chat_id: i64, message_id: i64) -> Result<()> {
        let _ = self
            .call(
                "pinChatMessage",
                json!({
                    "chat_id": chat_id,
                    "message_id": message_id,
                    "disable_notification": false,
                }),
            )
            .await;
        Ok(())
    }

    pub async fn answer_callback(&self, cb_id: &str, text: &str, show_alert: bool) {
        let _ = self
            .call(
                "answerCallbackQuery",
                json!({
                    "callback_query_id": cb_id,
                    "text": text,
                    "show_alert": show_alert,
                }),
            )
            .await;
    }

    pub async fn copy_message(
        &self,
        dest_chat_id: i64,
        from_chat_id: i64,
        message_id: i64,
        protect_content: bool,
        caption_html: Option<&str>,
        reply_markup: Option<Value>,
    ) -> Result<i64> {
        let mut payload = json!({
            "chat_id": dest_chat_id,
            "from_chat_id": from_chat_id,
            "message_id": message_id,
            "protect_content": protect_content,
        });
        if let Some(cap) = caption_html {
            payload["caption"] = json!(cap);
            payload["parse_mode"] = json!("HTML");
        }
        if let Some(rm) = reply_markup {
            payload["reply_markup"] = rm;
        }
        let res = self.call("copyMessage", payload).await?;
        Ok(res.get("message_id").and_then(|v| v.as_i64()).unwrap_or(0))
    }

    pub async fn send_media_by_file_id(
        &self,
        chat_id: i64,
        media_type: &str,
        file_id: &str,
        caption_html: Option<&str>,
        reply_markup: Option<Value>,
    ) -> Result<Value> {
        let (method, field) = match media_type {
            "video" => ("sendVideo", "video"),
            "animation" => ("sendAnimation", "animation"),
            "document" => ("sendDocument", "document"),
            _ => ("sendPhoto", "photo"),
        };
        let mut payload = json!({
            "chat_id": chat_id,
            field: file_id,
        });
        if let Some(cap) = caption_html.filter(|s| !s.is_empty()) {
            payload["caption"] = json!(cap);
            payload["parse_mode"] = json!("HTML");
        }
        if let Some(rm) = reply_markup {
            payload["reply_markup"] = rm;
        }
        match self.call(method, payload.clone()).await {
            Ok(v) => Ok(v),
            Err(_) if method == "sendPhoto" => {
                // Legacy Python DB only saved `file_id` without `media_type` — fallback to sendVideo then sendDocument!
                let mut v_payload = payload.clone();
                if let Some(obj) = v_payload.as_object_mut() {
                    obj.remove("photo");
                    obj.insert("video".to_string(), json!(file_id));
                }
                match self.call("sendVideo", v_payload).await {
                    Ok(v) => Ok(v),
                    Err(_) => {
                        let mut d_payload = payload;
                        if let Some(obj) = d_payload.as_object_mut() {
                            obj.remove("photo");
                            obj.insert("document".to_string(), json!(file_id));
                        }
                        self.call("sendDocument", d_payload).await
                    }
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn send_photo_bytes(
        &self,
        chat_id: i64,
        file_name: &str,
        bytes: Vec<u8>,
        caption_html: Option<&str>,
        reply_markup: Option<Value>,
    ) -> Result<Value> {
        let part = multipart::Part::bytes(bytes).file_name(file_name.to_string());
        let mut form = multipart::Form::new()
            .text("chat_id", chat_id.to_string())
            .part("photo", part);
        if let Some(cap) = caption_html.filter(|s| !s.is_empty()) {
            form = form
                .text("caption", cap.to_string())
                .text("parse_mode", "HTML".to_string());
        }
        if let Some(rm) = reply_markup {
            form = form.text("reply_markup", rm.to_string());
        }
        let resp = self
            .http
            .post(self.url("sendPhoto"))
            .multipart(form)
            .timeout(Duration::from_secs(30))
            .send()
            .await?;
        let val: Value = resp.json().await?;
        if val.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
            Ok(val.get("result").cloned().unwrap_or(Value::Null))
        } else {
            Err(anyhow!(
                "{}",
                val.get("description")
                    .and_then(|v| v.as_str())
                    .unwrap_or("sendPhoto gagal")
            ))
        }
    }

    pub async fn send_document_bytes(
        &self,
        chat_id: i64,
        file_name: &str,
        bytes: Vec<u8>,
        caption: Option<&str>,
    ) -> Result<Value> {
        let part = multipart::Part::bytes(bytes).file_name(file_name.to_string());
        let mut form = multipart::Form::new()
            .text("chat_id", chat_id.to_string())
            .part("document", part);
        if let Some(cap) = caption {
            form = form.text("caption", cap.to_string());
        }
        let resp = self
            .http
            .post(self.url("sendDocument"))
            .multipart(form)
            .timeout(Duration::from_secs(30))
            .send()
            .await?;
        let val: Value = resp.json().await?;
        if val.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
            Ok(val.get("result").cloned().unwrap_or(Value::Null))
        } else {
            Err(anyhow!(
                "{}",
                val.get("description")
                    .and_then(|v| v.as_str())
                    .unwrap_or("sendDocument gagal")
            ))
        }
    }

    pub async fn get_chat(&self, chat_id: Value) -> Result<Value> {
        self.call("getChat", json!({ "chat_id": chat_id })).await
    }

    pub async fn get_chat_member(&self, chat_id: i64, user_id: i64) -> Result<String> {
        let res = self
            .call(
                "getChatMember",
                json!({ "chat_id": chat_id, "user_id": user_id }),
            )
            .await?;
        Ok(res
            .get("status")
            .and_then(|v| v.as_str())
            .unwrap_or("left")
            .to_string())
    }

    pub async fn export_chat_invite_link(&self, chat_id: i64) -> Result<String> {
        let res = self
            .call("exportChatInviteLink", json!({ "chat_id": chat_id }))
            .await?;
        res.as_str()
            .map(String::from)
            .ok_or_else(|| anyhow!("exportChatInviteLink tidak mengembalikan link"))
    }

    pub async fn create_one_time_invite_link(&self, chat_id: i64) -> Result<String> {
        let res = self
            .call(
                "createChatInviteLink",
                json!({ "chat_id": chat_id, "member_limit": 1 }),
            )
            .await?;
        res.get("invite_link")
            .and_then(|v| v.as_str())
            .map(String::from)
            .ok_or_else(|| anyhow!("createChatInviteLink tidak mengembalikan invite_link"))
    }
}

/// Strip a specific optional field (e.g. `icon_custom_emoji_id` or `style`) from all inline buttons.
fn strip_markup_field(rm: &mut Value, key: &str) -> bool {
    let mut removed = false;
    if let Some(rows) = rm.get_mut("inline_keyboard").and_then(|v| v.as_array_mut()) {
        for row in rows {
            if let Some(btns) = row.as_array_mut() {
                for btn in btns {
                    if let Some(obj) = btn.as_object_mut() {
                        if obj.remove(key).is_some() {
                            removed = true;
                        }
                    }
                }
            }
        }
    }
    removed
}

/// Normalize button color style for Telegram Bot API 9.4+ (`""` | `"primary"` | `"success"` | `"danger"`).
pub fn normalize_button_style(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "primary" | "blue" | "biru" => "primary".to_string(),
        "success" | "green" | "hijau" => "success".to_string(),
        "danger" | "red" | "merah" => "danger".to_string(),
        _ => String::new(),
    }
}

/// Validate a Telegram custom emoji numeric ID string.
pub fn normalize_custom_emoji_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.len() >= 10 && trimmed.len() <= 24 && trimmed.bytes().all(|b| b.is_ascii_digit()) {
        Some(trimmed.to_string())
    } else {
        None
    }
}

/// Attach optional `style` and `icon_custom_emoji_id` to an inline keyboard button JSON object.
pub fn apply_button_decor(
    mut btn: Value,
    style: Option<&str>,
    icon_custom_emoji_id: Option<&str>,
) -> Value {
    if let Some(obj) = btn.as_object_mut() {
        if let Some(st) = style {
            let norm = normalize_button_style(st);
            if !norm.is_empty() {
                obj.insert("style".to_string(), json!(norm));
            }
        }
        if let Some(eid) = icon_custom_emoji_id.and_then(normalize_custom_emoji_id) {
            obj.insert("icon_custom_emoji_id".to_string(), json!(eid));
        }
    }
    btn
}

/// Extract text from a Telegram message while preserving `custom_emoji` (and standard formatting)
/// entities as Telegram HTML (`<tg-emoji emoji-id="...">...</tg-emoji>`, `<b>`, `<i>`, etc.).
/// `skip_utf16` allows skipping a leading command prefix (e.g. `"/broadcast "`).
pub fn extract_telegram_html_with_offset(msg: &Value, skip_utf16: usize) -> String {
    let (raw_text, entities_opt) = if let Some(t) = msg.get("text").and_then(|v| v.as_str()) {
        (t, msg.get("entities").and_then(|v| v.as_array()))
    } else if let Some(c) = msg.get("caption").and_then(|v| v.as_str()) {
        (c, msg.get("caption_entities").and_then(|v| v.as_array()))
    } else {
        return String::new();
    };

    let utf16: Vec<u16> = raw_text.encode_utf16().collect();
    if skip_utf16 >= utf16.len() {
        return String::new();
    }
    let slice_u16 = &utf16[skip_utf16..];
    let plain_sliced = String::from_utf16_lossy(slice_u16);

    let Some(entities) = entities_opt else {
        return plain_sliced.trim().to_string();
    };

    #[derive(Clone)]
    struct Span {
        start: usize,
        end: usize,
        order: usize,
        open: String,
        close: String,
    }

    let mut spans: Vec<Span> = Vec::new();
    for (idx, ent) in entities.iter().enumerate() {
        let etype = ent.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let off = ent.get("offset").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        let len = ent.get("length").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        if len == 0 || off + len <= skip_utf16 {
            continue;
        }
        let s = off.saturating_sub(skip_utf16).min(slice_u16.len());
        let e = (off + len).saturating_sub(skip_utf16).min(slice_u16.len());
        if s >= e {
            continue;
        }
        let (open, close) = match etype {
            "custom_emoji" => {
                let Some(cid) = ent
                    .get("custom_emoji_id")
                    .and_then(|v| v.as_str())
                    .and_then(normalize_custom_emoji_id)
                else {
                    continue;
                };
                (format!("<tg-emoji emoji-id=\"{cid}\">"), "</tg-emoji>".to_string())
            }
            "bold" => ("<b>".to_string(), "</b>".to_string()),
            "italic" => ("<i>".to_string(), "</i>".to_string()),
            "underline" => ("<u>".to_string(), "</u>".to_string()),
            "strikethrough" => ("<s>".to_string(), "</s>".to_string()),
            "spoiler" => ("<tg-spoiler>".to_string(), "</tg-spoiler>".to_string()),
            "code" => ("<code>".to_string(), "</code>".to_string()),
            "pre" => ("<pre>".to_string(), "</pre>".to_string()),
            "blockquote" => ("<blockquote>".to_string(), "</blockquote>".to_string()),
            "expandable_blockquote" => {
                ("<blockquote expandable>".to_string(), "</blockquote>".to_string())
            }
            "text_link" => {
                let Some(url) = ent.get("url").and_then(|v| v.as_str()).filter(|u| !u.is_empty()) else {
                    continue;
                };
                (format!("<a href=\"{}\">", escape_html(url)), "</a>".to_string())
            }
            _ => continue,
        };
        spans.push(Span {
            start: s,
            end: e,
            order: idx,
            open,
            close,
        });
    }

    if spans.is_empty() {
        return plain_sliced.trim().to_string();
    }

    let mut boundaries: Vec<usize> = Vec::with_capacity(spans.len() * 2 + 2);
    boundaries.push(0);
    boundaries.push(slice_u16.len());
    for sp in &spans {
        boundaries.push(sp.start);
        boundaries.push(sp.end);
    }
    boundaries.sort_unstable();
    boundaries.dedup();

    let mut out = String::with_capacity(plain_sliced.len() + spans.len() * 44);
    for w in boundaries.windows(2) {
        let pos = w[0];
        let next = w[1];

        // Open entities starting at `pos`: longer (outer) first, then original order
        let mut opening: Vec<&Span> = spans.iter().filter(|sp| sp.start == pos).collect();
        opening.sort_by(|a, b| (b.end - b.start).cmp(&(a.end - a.start)).then(a.order.cmp(&b.order)));
        for sp in opening {
            out.push_str(&sp.open);
        }

        if pos < next {
            let seg = String::from_utf16_lossy(&slice_u16[pos..next]);
            out.push_str(&escape_html(&seg));
        }

        // Close entities ending at `next`: shorter (inner) first, reverse original order
        let mut closing: Vec<&Span> = spans.iter().filter(|sp| sp.end == next).collect();
        closing.sort_by(|a, b| (a.end - a.start).cmp(&(b.end - b.start)).then(b.order.cmp(&a.order)));
        for sp in closing {
            out.push_str(&sp.close);
        }
    }

    out.trim().to_string()
}

/// Convenience wrapper for full message text/caption with preserved custom emojis & formatting.
pub fn extract_telegram_html(msg: &Value) -> String {
    extract_telegram_html_with_offset(msg, 0)
}

/// Extract `(button_label, optional_custom_emoji_id)` from a user message for Button Text.
/// Supports BOTH native Telegram premium emoji entities AND pasted `<tg-emoji emoji-id="...">...</tg-emoji>`.
pub fn extract_button_text_and_emoji(msg: &Value) -> (String, Option<String>) {
    let raw = msg.get("text").and_then(|v| v.as_str()).unwrap_or("").trim();
    if raw.is_empty() {
        return (String::new(), None);
    }

    // 1. Check native Telegram `custom_emoji` entity
    if let Some(entities) = msg.get("entities").and_then(|v| v.as_array()) {
        for ent in entities {
            if ent.get("type").and_then(|v| v.as_str()) == Some("custom_emoji") {
                if let Some(cid) = ent
                    .get("custom_emoji_id")
                    .and_then(|v| v.as_str())
                    .and_then(normalize_custom_emoji_id)
                {
                    let off = ent.get("offset").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
                    let len = ent.get("length").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
                    let u16s: Vec<u16> = msg
                        .get("text")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .encode_utf16()
                        .collect();
                    let s = off.min(u16s.len());
                    let e = (off + len).min(u16s.len());
                    let mut remaining = Vec::with_capacity(u16s.len());
                    remaining.extend_from_slice(&u16s[..s]);
                    remaining.extend_from_slice(&u16s[e..]);
                    let stripped = String::from_utf16_lossy(&remaining).trim().to_string();
                    let label = if stripped.is_empty() {
                        raw.to_string()
                    } else {
                        stripped
                    };
                    return (label, Some(cid));
                }
            }
        }
    }

    // 2. Also support pasted `<tg-emoji emoji-id="12345">...</tg-emoji>` or `<emoji id=12345>...</emoji>`
    let re = regex::Regex::new(
        r#"(?i)<(?:tg-emoji\s+emoji-id|emoji\s+id)=["']?(\d{10,24})["']?[^>]*>.*?</(?:tg-emoji|emoji)>"#,
    )
    .unwrap();
    if let Some(caps) = re.captures(raw) {
        let cid = caps.get(1).map(|m| m.as_str().to_string());
        let stripped = re.replace(raw, "").trim().to_string();
        let label = if stripped.is_empty() {
            "Join dulu".to_string()
        } else {
            stripped
        };
        return (label, cid);
    }

    (raw.to_string(), None)
}

/// Normalize Pyrogram `<emoji id=12345>X</emoji>` tags to Bot API `<tg-emoji emoji-id="12345">X</tg-emoji>`.
fn normalize_custom_emoji_tags(input: &str) -> String {
    if !input.contains("<emoji") && !input.contains("<EMOJI") {
        return input.to_string();
    }
    let re = regex::Regex::new(
        r#"(?i)<emoji\s+id=["']?(\d{10,24})["']?[^>]*>(.*?)</emoji>"#,
    )
    .unwrap();
    re.replace_all(input, r#"<tg-emoji emoji-id="$1">$2</tg-emoji>"#)
        .into_owned()
}

// ==================== SHARED FORMATTING & PAYLOAD HELPERS ====================

pub fn escape_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
    out
}

/// Exact `fsubbeta-main` URL-safe base64 payload encoder (no `=` padding).
pub fn encode_payload(raw: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw.as_bytes())
}

/// Exact `fsubbeta-main` URL-safe base64 payload decoder (tolerates missing padding).
pub fn decode_payload(encoded: &str) -> Option<String> {
    let clean = encoded.trim().trim_end_matches('=');
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(clean.as_bytes())
        .ok()?;
    String::from_utf8(bytes).ok()
}

/// Decodes a `data:image/(png|jpeg|jpg|webp);base64,...` data URL into `(filename, bytes)`.
pub fn decode_data_url_image(data_url: &str) -> Option<(String, Vec<u8>)> {
    let trimmed = data_url.trim();
    let rest = trimmed.strip_prefix("data:image/")?;
    let (mime_sub, b64) = rest.split_once(";base64,")?;
    let ext = match mime_sub.to_ascii_lowercase().as_str() {
        "png" => "png",
        "jpeg" | "jpg" => "jpg",
        "webp" => "webp",
        _ => return None,
    };
    let clean_b64: String = b64.chars().filter(|c| !c.is_whitespace()).collect();
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(clean_b64.as_bytes())
        .ok()?;
    if bytes.is_empty() || bytes.len() > 2 * 1024 * 1024 {
        return None;
    }
    Some((format!("qris.{ext}"), bytes))
}

/// Convert Pyrogram-style Markdown (`**bold**`, `__italic__`, `` `code` ``, `~~strike~~`,
/// `--underline--`, `||spoiler||`, `[label](url)`) into Telegram HTML while preserving existing HTML tags.
pub fn markdown_to_telegram_html(input: &str) -> String {
    let normalized = normalize_custom_emoji_tags(input);
    let mut out = String::with_capacity(normalized.len() + 32);
    let mut rest = normalized.as_str();
    let mut in_code = false;

    while !rest.is_empty() {
        if let Some(lt) = rest.find('<') {
            let seg = &rest[..lt];
            if !seg.is_empty() {
                if in_code {
                    out.push_str(seg);
                } else {
                    out.push_str(&convert_md_segment(seg));
                }
            }
            let after_lt = &rest[lt..];
            if let Some(gt) = after_lt.find('>') {
                let tag = &after_lt[..=gt];
                let lower = tag.to_ascii_lowercase();
                if lower.starts_with("<code") || lower.starts_with("<pre") {
                    in_code = true;
                } else if lower.starts_with("</code") || lower.starts_with("</pre") {
                    in_code = false;
                }
                out.push_str(tag);
                rest = &after_lt[gt + 1..];
            } else {
                out.push_str(after_lt);
                break;
            }
        } else {
            if in_code {
                out.push_str(rest);
            } else {
                out.push_str(&convert_md_segment(rest));
            }
            break;
        }
    }
    out
}

fn convert_md_segment(seg: &str) -> String {
    let mut out = String::with_capacity(seg.len() + 16);
    let mut rest = seg;
    while let Some(open) = rest.find('`') {
        out.push_str(&convert_md_inline(&rest[..open]));
        let after = &rest[open + 1..];
        if let Some(close) = after.find('`') {
            let inner = &after[..close];
            if !inner.is_empty() && !inner.contains('\n') {
                out.push_str("<code>");
                out.push_str(&escape_html(inner));
                out.push_str("</code>");
                rest = &after[close + 1..];
                continue;
            }
        }
        out.push('`');
        rest = after;
    }
    out.push_str(&convert_md_inline(rest));
    out
}

fn convert_md_inline(input: &str) -> String {
    let s = convert_md_links(input);
    let s = replace_paired(&s, "**", "<b>", "</b>", false);
    let s = replace_paired(&s, "~~", "<s>", "</s>", false);
    let s = replace_paired(&s, "--", "<u>", "</u>", true);
    let s = replace_paired(&s, "||", "<tg-spoiler>", "</tg-spoiler>", false);
    replace_paired(&s, "__", "<i>", "</i>", true)
}

fn convert_md_links(input: &str) -> String {
    if !input.contains("](") {
        return input.to_string();
    }
    let mut out = String::with_capacity(input.len() + 16);
    let mut rest = input;
    while let Some(ob) = rest.find('[') {
        let after_ob = &rest[ob + 1..];
        let Some(cb) = after_ob.find("](") else {
            out.push_str(&rest[..ob + 1]);
            rest = after_ob;
            continue;
        };
        let label = &after_ob[..cb];
        let after_p = &after_ob[cb + 2..];
        let Some(cp) = after_p.find(')') else {
            out.push_str(&rest[..ob + 1]);
            rest = after_ob;
            continue;
        };
        let url = after_p[..cp].trim();
        if !label.is_empty()
            && !label.contains('\n')
            && !url.is_empty()
            && !url.to_ascii_lowercase().starts_with("buttonurl:")
            && (url.starts_with("http://")
                || url.starts_with("https://")
                || url.starts_with("tg://")
                || url.starts_with("t.me/")
                || url.starts_with("telegram.me/"))
        {
            let full_url = if url.starts_with("t.me/") || url.starts_with("telegram.me/") {
                format!("https://{url}")
            } else {
                url.to_string()
            };
            out.push_str(&rest[..ob]);
            out.push_str(&format!("<a href=\"{}\">{label}</a>", escape_html(&full_url)));
            rest = &after_p[cp + 1..];
            continue;
        }
        out.push_str(&rest[..ob + 1]);
        rest = after_ob;
    }
    out.push_str(rest);
    out
}

fn replace_paired(
    input: &str,
    delim: &str,
    open_tag: &str,
    close_tag: &str,
    word_boundary: bool,
) -> String {
    if !input.contains(delim) {
        return input.to_string();
    }
    let mut out = String::with_capacity(input.len() + 16);
    let mut rest = input;
    let dlen = delim.len();
    while let Some(start) = rest.find(delim) {
        let prev = rest[..start].chars().next_back();
        let after_start = &rest[start + dlen..];
        let ok_prev = !word_boundary || !prev.map(|c| c.is_alphanumeric()).unwrap_or(false);
        if ok_prev {
            if let Some(end) = after_start.find(delim) {
                let inner = &after_start[..end];
                let next = after_start[end + dlen..].chars().next();
                let ok_next =
                    !word_boundary || !next.map(|c| c.is_alphanumeric()).unwrap_or(false);
                if !inner.trim().is_empty() && !inner.contains("\n\n") && ok_next {
                    out.push_str(&rest[..start]);
                    out.push_str(open_tag);
                    out.push_str(inner);
                    out.push_str(close_tag);
                    rest = &after_start[end + dlen..];
                    continue;
                }
            }
        }
        out.push_str(&rest[..start + dlen]);
        rest = after_start;
    }
    out.push_str(rest);
    out
}

/// Format `{name}`, `{username}`, `{mention}`, `{id}` placeholders & Markdown -> HTML.
pub fn format_user_template(
    tpl: &str,
    user_id: i64,
    first_name: &str,
    username: Option<&str>,
) -> String {
    let safe_name = escape_html(if first_name.trim().is_empty() {
        "User"
    } else {
        first_name.trim()
    });
    let mention = format!("<a href=\"tg://user?id={user_id}\">{safe_name}</a>");
    let uname = match username.filter(|s| !s.trim().is_empty()) {
        Some(u) => format!("@{}", escape_html(u.trim().trim_start_matches('@'))),
        None => "None".to_string(),
    };
    markdown_to_telegram_html(tpl)
        .replace("{name}", &safe_name)
        .replace("{username}", &uname)
        .replace("{mention}", &mention)
        .replace("{id}", &user_id.to_string())
}

/// Build inline keyboard JSON from `[Label](buttonurl:URL[:same])` specs (exact `post.py` behavior!).
pub fn build_post_keyboard(buttons: &[String]) -> Option<Value> {
    let mut rows: Vec<Vec<Value>> = Vec::new();
    let mut temp_row: Vec<Value> = Vec::new();
    for spec in buttons {
        let Some(after_ob) = spec.strip_prefix('[') else {
            continue;
        };
        let Some((label, rhs)) = after_ob.split_once("](") else {
            continue;
        };
        let Some(inner) = rhs.strip_suffix(')') else {
            continue;
        };
        let Some(raw_target) = inner
            .get(..10)
            .filter(|p| p.eq_ignore_ascii_case("buttonurl:"))
            .map(|_| inner[10..].trim())
        else {
            continue;
        };
        let same_row = raw_target.to_ascii_lowercase().contains(":same");
        let clean_url = raw_target
            .replace(":same", "")
            .replace(":SAME", "")
            .trim()
            .trim_start_matches("//")
            .to_string();
        if label.trim().is_empty() || clean_url.is_empty() {
            continue;
        }
        let final_url = if clean_url.starts_with("http://")
            || clean_url.starts_with("https://")
            || clean_url.starts_with("tg://")
        {
            clean_url
        } else {
            format!("https://{clean_url}")
        };
        temp_row.push(json!({ "text": label.trim(), "url": final_url }));
        if !same_row {
            rows.push(std::mem::take(&mut temp_row));
        }
    }
    if !temp_row.is_empty() {
        rows.push(temp_row);
    }
    if rows.is_empty() {
        None
    } else {
        Some(json!({ "inline_keyboard": rows }))
    }
}

/// Extract all `[Label](buttonurl:...)` specs from text (exact `post.py` `re.findall`).
pub fn parse_post_button_specs(raw: &str) -> Vec<String> {
    let re = regex::Regex::new(r"\[[^\]]+\]\(buttonurl:[^)]+\)").unwrap();
    re.find_iter(raw).map(|m| m.as_str().to_string()).collect()
}

pub fn user_mention_html(user_id: i64, first_name: &str, last_name: Option<&str>) -> String {
    let full = match last_name.filter(|s| !s.trim().is_empty()) {
        Some(l) => format!("{} {}", first_name.trim(), l.trim()),
        None => first_name.trim().to_string(),
    };
    let safe = escape_html(if full.is_empty() { "User" } else { &full });
    format!("<a href=\"tg://user?id={user_id}\">{safe}</a>")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_and_decodes_fsub_payload_compatibly() {
        let enc = encode_payload("get-1001234567890-2002469135780");
        assert!(!enc.contains('='));
        assert_eq!(
            decode_payload(&enc).as_deref(),
            Some("get-1001234567890-2002469135780")
        );
    }

    #[test]
    fn parses_and_builds_post_buttons_with_same_row() {
        let specs = parse_post_button_specs(
            "[Ch 1](buttonurl:t.me/a:same) [Ch 2](buttonurl:https://t.me/b)\n[Web](buttonurl:example.com)",
        );
        assert_eq!(specs.len(), 3);
        let kb = build_post_keyboard(&specs).unwrap();
        let rows = kb["inline_keyboard"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].as_array().unwrap().len(), 2);
        assert_eq!(rows[0][0]["url"], "https://t.me/a");
        assert_eq!(rows[1][0]["url"], "https://example.com");
    }

    #[test]
    fn extracts_custom_emoji_entities_with_utf16_offsets() {
        // "🔥 Halo {mention}" -> "🔥" is 2 UTF-16 code units, " Halo " is 6 units
        let msg = json!({
            "text": "🔥 Halo {mention}",
            "entities": [
                {"type": "custom_emoji", "offset": 0, "length": 2, "custom_emoji_id": "5368324170671202286"},
                {"type": "bold", "offset": 3, "length": 4}
            ]
        });
        let html = extract_telegram_html(&msg);
        assert_eq!(
            html,
            "<tg-emoji emoji-id=\"5368324170671202286\">🔥</tg-emoji> <b>Halo</b> {mention}"
        );
    }

    #[test]
    fn extracts_button_label_and_custom_emoji() {
        let msg = json!({
            "text": "🚀 Join Channel",
            "entities": [
                {"type": "custom_emoji", "offset": 0, "length": 2, "custom_emoji_id": "5445284980978621387"}
            ]
        });
        let (label, eid) = extract_button_text_and_emoji(&msg);
        assert_eq!(label, "Join Channel");
        assert_eq!(eid.as_deref(), Some("5445284980978621387"));
    }

    #[test]
    fn normalizes_pyrogram_emoji_tags() {
        let out = markdown_to_telegram_html("Halo <emoji id=5269563867305879894>🏓</emoji> **Boss**");
        assert_eq!(
            out,
            "Halo <tg-emoji emoji-id=\"5269563867305879894\">🏓</tg-emoji> <b>Boss</b>"
        );
    }
}
