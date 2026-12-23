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
            Err(_) => {
                // Retry without parse_mode or effect_id in case HTML had malformed tag
                payload.as_object_mut().map(|m| {
                    m.remove("parse_mode");
                    m.remove("message_effect_id");
                    m.remove("reply_to_message_id");
                });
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
                payload.as_object_mut().map(|m| m.remove("parse_mode"));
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
                payload.as_object_mut().map(|m| m.remove("parse_mode"));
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
    let mut out = String::with_capacity(input.len() + 32);
    let mut rest = input;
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
}
