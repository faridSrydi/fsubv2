use anyhow::{anyhow, Result};
use axum::http::HeaderMap;
use chrono::{Duration, Utc};
use hmac::{Hmac, Mac};
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::collections::BTreeMap;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Serialize, Deserialize)]
pub struct AdminClaims {
    pub sub: String,
    pub exp: usize,
}

pub fn create_admin_jwt(username: &str, secret: &str) -> Result<String> {
    let exp = (Utc::now() + Duration::days(1)).timestamp() as usize;
    let claims = AdminClaims {
        sub: username.to_string(),
        exp,
    };
    let token = encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(secret.as_bytes()),
    )?;
    Ok(token)
}

pub fn verify_admin_jwt(token: &str, expected_username: &str, secret: &str) -> bool {
    let Ok(data) = decode::<AdminClaims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &Validation::default(),
    ) else {
        return false;
    };
    data.claims.sub == expected_username
}

pub fn extract_cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    let cookie_hdr = headers.get(axum::http::header::COOKIE)?.to_str().ok()?;
    for pair in cookie_hdr.split(';') {
        let mut parts = pair.trim().splitn(2, '=');
        let k = parts.next()?.trim();
        let v = parts.next()?.trim();
        if k == name {
            return Some(v.to_string());
        }
    }
    None
}

pub fn is_admin_request(headers: &HeaderMap, expected_username: &str, secret: &str) -> bool {
    extract_cookie(headers, "access_token")
        .map(|tok| verify_admin_jwt(&tok, expected_username, secret))
        .unwrap_or(false)
}

#[derive(Debug, Clone, Deserialize)]
pub struct TelegramWebAppUser {
    pub id: i64,
    pub first_name: Option<String>,
    pub last_name: Option<String>,
    pub username: Option<String>,
}

impl TelegramWebAppUser {
    pub fn full_name(&self) -> String {
        let first = self.first_name.as_deref().unwrap_or("").trim();
        let last = self.last_name.as_deref().unwrap_or("").trim();
        match (first.is_empty(), last.is_empty()) {
            (false, false) => format!("{first} {last}"),
            (false, true) => first.to_string(),
            (true, false) => last.to_string(),
            (true, true) => self
                .username
                .as_deref()
                .map(|u| format!("@{u}"))
                .unwrap_or_else(|| "User".to_string()),
        }
    }
}

/// Cryptographically verify `Telegram.WebApp.initData` using HMAC-SHA256 per Telegram Bot API spec.
pub fn verify_telegram_webapp_init_data(
    init_data: &str,
    bot_token: &str,
    max_age_secs: i64,
) -> Result<TelegramWebAppUser> {
    let mut fields = BTreeMap::<String, String>::new();
    let mut received_hash: Option<String> = None;

    for (k, v) in url::form_urlencoded::parse(init_data.as_bytes()) {
        if k == "hash" {
            received_hash = Some(v.into_owned());
        } else {
            fields.insert(k.into_owned(), v.into_owned());
        }
    }

    let expected_hash = received_hash.ok_or_else(|| anyhow!("Missing Telegram initData hash"))?;

    if let Some(auth_date_str) = fields.get("auth_date") {
        let auth_date: i64 = auth_date_str
            .parse()
            .map_err(|_| anyhow!("Invalid auth_date in initData"))?;
        let age = Utc::now().timestamp() - auth_date;
        if age > max_age_secs || age < -120 {
            return Err(anyhow!(
                "Sesi Telegram WebApp kedaluwarsa. Tutup dan buka ulang Mini App."
            ));
        }
    }

    let data_check_string = fields
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("\n");

    let mut key_mac = HmacSha256::new_from_slice(b"WebAppData")?;
    key_mac.update(bot_token.as_bytes());
    let secret_key = key_mac.finalize().into_bytes();

    let mut data_mac = HmacSha256::new_from_slice(&secret_key)?;
    data_mac.update(data_check_string.as_bytes());
    let computed_bytes = data_mac.finalize().into_bytes();

    let received_bytes =
        hex::decode(&expected_hash).map_err(|_| anyhow!("Malformed hex hash in initData"))?;

    if computed_bytes.as_slice() != received_bytes.as_slice() {
        return Err(anyhow!(
            "Invalid Telegram WebApp signature (initData tampered)"
        ));
    }

    let user_json = fields
        .get("user")
        .ok_or_else(|| anyhow!("Missing user object in Telegram initData"))?;
    let user: TelegramWebAppUser = serde_json::from_str(user_json)?;
    Ok(user)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sign_test_init_data(bot_token: &str, user_id: i64, auth_date: i64) -> String {
        let user_json = format!(r#"{{"id":{user_id},"first_name":"FsubSeller"}}"#);
        let mut fields = BTreeMap::new();
        fields.insert("auth_date", auth_date.to_string());
        fields.insert("query_id", "AAHdF6IQAAAAAN0XohDhrOrc".to_string());
        fields.insert("user", user_json);

        let dcs = fields
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("\n");

        let mut km = HmacSha256::new_from_slice(b"WebAppData").unwrap();
        km.update(bot_token.as_bytes());
        let sk = km.finalize().into_bytes();

        let mut dm = HmacSha256::new_from_slice(&sk).unwrap();
        dm.update(dcs.as_bytes());
        let hash = hex::encode(dm.finalize().into_bytes());

        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in fields {
            serializer.append_pair(k, &v);
        }
        serializer.append_pair("hash", &hash);
        serializer.finish()
    }

    #[test]
    fn verifies_valid_and_rejects_tampered_webapp_init_data() {
        let token = "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11";
        let now = Utc::now().timestamp();
        let signed = sign_test_init_data(token, 1784606556, now);

        let user = verify_telegram_webapp_init_data(&signed, token, 3600).expect("valid initData");
        assert_eq!(user.id, 1784606556);
        assert!(verify_telegram_webapp_init_data(&signed, "wrong:token", 3600).is_err());

        let old = sign_test_init_data(token, 1784606556, now - 7200);
        assert!(verify_telegram_webapp_init_data(&old, token, 3600).is_err());
    }

    #[test]
    fn verifies_admin_jwt_roundtrip() {
        let secret = "super_strong_test_secret_key_999";
        let tok = create_admin_jwt("admin", secret).unwrap();
        assert!(verify_admin_jwt(&tok, "admin", secret));
        assert!(!verify_admin_jwt(&tok, "other", secret));
        assert!(!verify_admin_jwt(&tok, "admin", "wrong_secret"));
    }
}
