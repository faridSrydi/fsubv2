use crate::auth::{is_admin_request, verify_telegram_webapp_init_data};
use crate::WebState;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::{Form, Json};
use chrono::{Datelike, Utc};
use chrono_tz::Asia::Jakarta;
use fsub_bot::escape_html;
use fsub_db::sales_db::format_idr;
use serde::Deserialize;
use serde_json::{json, Value};

const SELLER_WEBAPP_HTML: &str = include_str!("../../../../templates/seller_webapp.html");

fn require_admin_sales(
    st: &WebState,
    headers: &HeaderMap,
) -> Result<(), (StatusCode, Json<Value>)> {
    if is_admin_request(headers, &st.config.web_username, &st.config.jwt_secret_key) {
        Ok(())
    } else {
        Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "success": false, "message": "Unauthorized" })),
        ))
    }
}

pub async fn seller_webapp_page() -> Html<&'static str> {
    Html(SELLER_WEBAPP_HTML)
}

#[derive(Deserialize)]
pub struct SellerWebAppReq {
    pub init_data: String,
}

/// Seller-only authenticated endpoint: verifies Telegram WebApp `initData` HMAC-SHA256
/// and returns strictly ONLY that seller's own sales, unpaid due & settlement status.
pub async fn api_seller_webapp_me(
    State(st): State<WebState>,
    Json(req): Json<SellerWebAppReq>,
) -> Response {
    let Ok(tg_user) =
        verify_telegram_webapp_init_data(&req.init_data, &st.config.bot_token, 86400)
    else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "success": false,
                "message": "Sesi Telegram WebApp tidak valid atau kedaluwarsa."
            })),
        )
            .into_response();
    };

    match st.db.get_seller_detail_by_tg_id(tg_user.id).await {
        Ok(Some(detail)) => Json(json!({
            "success": true,
            "brand": st.config.brand_name,
            "detail": detail
        }))
        .into_response(),
        Ok(None) => Json(json!({
            "success": false,
            "message": "Akun Anda belum tercatat sebagai seller. Jalankan /fsub atau /fsubpro di grup seller terlebih dahulu."
        }))
        .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "success": false, "message": format!("Error: {e}") })),
        )
            .into_response(),
    }
}

/// Seller clicks `Ajukan Setoran` from Telegram Mini App (`/seller-webapp`):
/// verifies HMAC-SHA256 `initData`, creates `Pending` settlement, and sends Approve/Reject buttons to Owner PM.
pub async fn api_seller_webapp_settle(
    State(st): State<WebState>,
    Json(req): Json<SellerWebAppReq>,
) -> Response {
    let Ok(tg_user) =
        verify_telegram_webapp_init_data(&req.init_data, &st.config.bot_token, 86400)
    else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "success": false,
                "message": "Sesi Telegram WebApp tidak valid atau kedaluwarsa."
            })),
        )
            .into_response();
    };

    match st.db.create_settlement_request(tg_user.id).await {
        Ok(stl) => {
            let text = format!(
                "💸 <b>PENGAJUAN SETORAN SELLER (Mini App)</b>\n\n\
                 🆔 ID: <code>{}</code>\n\
                 👤 Seller: <b>{}</b> (<code>{}</code>)\n\
                 📅 Periode: {} s/d {}\n\
                 🧾 Transaksi: <b>{}</b>\n\
                 💰 Nominal: <b>{}</b>\n\n\
                 Konfirmasi jika dana sudah diterima:",
                stl.settlement_id,
                escape_html(&stl.seller_name),
                stl.seller_telegram_id,
                stl.period_start,
                stl.period_end,
                stl.tx_count,
                format_idr(stl.amount)
            );
            let kb = json!({
                "inline_keyboard": [[
                    { "text": "✅ Terima Setoran", "callback_data": format!("stl_ok_{}", stl.settlement_id) },
                    { "text": "❌ Tolak", "callback_data": format!("stl_no_{}", stl.settlement_id) }
                ]]
            });
            for &owner_id in &st.config.owners {
                let _ = st
                    .bot
                    .main_api()
                    .send_html(owner_id, &text, Some(kb.clone()), None, true, None)
                    .await;
            }
            Json(json!({
                "success": true,
                "settlement": stl,
                "message": format!(
                    "Pengajuan setoran {} ({}) telah dikirim ke Owner untuk konfirmasi.",
                    stl.settlement_id,
                    format_idr(stl.amount)
                )
            }))
            .into_response()
        }
        Err(e) => Json(json!({ "success": false, "message": e.to_string() })).into_response(),
    }
}

// ==================== ADMIN SALES ENDPOINTS (JWT PROTECTED) ====================

pub async fn api_sales_overview(
    State(st): State<WebState>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    match st.db.get_sales_overview().await {
        Ok(stats) => Ok(Json(json!({ "success": true, "overview": stats }))),
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

#[derive(Deserialize)]
pub struct SellersQuery {
    pub search: Option<String>,
    pub status: Option<String>,
    pub sort_by: Option<String>,
}

pub async fn api_sales_sellers(
    State(st): State<WebState>,
    headers: HeaderMap,
    Query(q): Query<SellersQuery>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    match st.db.list_sellers().await {
        Ok(mut items) => {
            if let Some(search) = q
                .search
                .as_deref()
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
            {
                items.retain(|s| {
                    s.name.to_ascii_lowercase().contains(&search)
                        || s.username.to_ascii_lowercase().contains(&search)
                        || s.seller_id.to_ascii_lowercase().contains(&search)
                        || s.telegram_user_id.to_string().contains(&search)
                });
            }
            if let Some(status) = q
                .status
                .as_deref()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
            {
                items.retain(|s| s.status.eq_ignore_ascii_case(status));
            }
            match q.sort_by.as_deref().unwrap_or("revenue") {
                "due" => items.sort_by(|a, b| b.amount_due.cmp(&a.amount_due)),
                "transactions" => {
                    items.sort_by(|a, b| b.total_transactions.cmp(&a.total_transactions))
                }
                _ => items.sort_by(|a, b| b.total_revenue.cmp(&a.total_revenue)),
            }
            let total = items.len();
            Ok(Json(json!({
                "success": true,
                "sellers": items,
                "total": total
            })))
        }
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

pub async fn api_sales_seller_detail(
    State(st): State<WebState>,
    headers: HeaderMap,
    Path(seller_id): Path<String>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    match st.db.get_seller_detail_by_id(&seller_id).await {
        Ok(Some(detail)) => Ok(Json(json!({ "success": true, "detail": detail }))),
        Ok(None) => Ok(Json(json!({ "success": false, "message": "Seller tidak ditemukan." }))),
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

#[derive(Deserialize)]
pub struct SellerStatusForm {
    pub seller_id: String,
    pub status: String,
}

pub async fn api_sales_seller_status(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<SellerStatusForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    match st.db.set_seller_status(&form.seller_id, &form.status).await {
        Ok(_) => Ok(Json(json!({
            "success": true,
            "message": format!("Status seller {} diubah menjadi {}.", form.seller_id, form.status)
        }))),
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

#[derive(Deserialize)]
pub struct SellerPayForm {
    pub seller_id: String,
    pub amount: Option<i64>,
    pub mark_all: Option<String>,
}

pub async fn api_sales_seller_pay(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<SellerPayForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    let mark_all = form
        .mark_all
        .as_deref()
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false);

    let pay_amount = if mark_all {
        match st.db.get_seller_by_id(&form.seller_id).await {
            Ok(Some(rec)) => rec.amount_due.max(0),
            Ok(None) => {
                return Ok(Json(json!({ "success": false, "message": "Seller tidak ditemukan." })))
            }
            Err(e) => return Ok(Json(json!({ "success": false, "message": e.to_string() }))),
        }
    } else {
        form.amount.unwrap_or(0)
    };

    if pay_amount <= 0 {
        return Ok(Json(json!({
            "success": false,
            "message": "Nominal pembayaran harus lebih dari 0 (atau tagihan sudah lunas)."
        })));
    }

    match st
        .db
        .record_seller_manual_payment(&form.seller_id, pay_amount)
        .await
    {
        Ok(rec) => {
            let notice = format!(
                "✅ <b>Pembayaran Setoran Dikonfirmasi Admin</b>\n\n\
                 💰 Nominal dicatat: <b>{}</b>\n\
                 📊 Sisa tagihan: <b>{}</b>",
                format_idr(pay_amount),
                format_idr(rec.amount_due)
            );
            let _ = st
                .bot
                .main_api()
                .send_html(rec.telegram_user_id, &notice, None, None, true, None)
                .await;
            Ok(Json(json!({
                "success": true,
                "seller": rec,
                "message": format!("Pembayaran {} berhasil dicatat.", format_idr(pay_amount))
            })))
        }
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

#[derive(Deserialize)]
pub struct LimitQuery {
    pub limit: Option<i64>,
    pub status: Option<String>,
}

pub async fn api_sales_settlements(
    State(st): State<WebState>,
    headers: HeaderMap,
    Query(q): Query<LimitQuery>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    let limit = q.limit.unwrap_or(100).clamp(1, 500);
    match st.db.list_settlements(limit).await {
        Ok(mut list) => {
            if let Some(status) = q
                .status
                .as_deref()
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
            {
                list.retain(|s| s.status.eq_ignore_ascii_case(status));
            }
            Ok(Json(json!({ "success": true, "settlements": list })))
        }
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

#[derive(Deserialize)]
pub struct SettlementActionForm {
    pub settlement_id: String,
    pub action: String, // "approve" | "reject"
}

pub async fn api_sales_settlement_action(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<SettlementActionForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    let approve = form.action.eq_ignore_ascii_case("approve");
    match st.db.resolve_settlement(&form.settlement_id, approve).await {
        Ok(stl) => {
            let notice = if approve {
                format!(
                    "✅ <b>Setoran {} DITERIMA</b>\nNominal: <b>{}</b>\nTerima kasih!",
                    stl.settlement_id,
                    format_idr(stl.amount)
                )
            } else {
                format!(
                    "❌ <b>Setoran {} DITOLAK</b>\nNominal: <b>{}</b>\nTransaksi dikembalikan ke status Unpaid.",
                    stl.settlement_id,
                    format_idr(stl.amount)
                )
            };
            let _ = st
                .bot
                .main_api()
                .send_html(stl.seller_telegram_id, &notice, None, None, true, None)
                .await;
            Ok(Json(json!({
                "success": true,
                "settlement": stl,
                "message": format!("Setoran {} telah {}.", form.settlement_id, if approve { "diterima" } else { "ditolak" })
            })))
        }
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

pub async fn api_sales_activities(
    State(st): State<WebState>,
    headers: HeaderMap,
    Query(q): Query<LimitQuery>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    let limit = q.limit.unwrap_or(100).clamp(1, 500);
    match st.db.list_activities(limit).await {
        Ok(list) => Ok(Json(json!({ "success": true, "activities": list }))),
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

pub async fn api_sales_transactions(
    State(st): State<WebState>,
    headers: HeaderMap,
    Query(q): Query<LimitQuery>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    let limit = q.limit.unwrap_or(150).clamp(1, 1000);
    match st.db.list_transactions(limit).await {
        Ok(mut list) => {
            if let Some(status) = q
                .status
                .as_deref()
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
            {
                list.retain(|t| t.status.eq_ignore_ascii_case(status));
            }
            Ok(Json(json!({ "success": true, "transactions": list })))
        }
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

#[derive(Deserialize)]
pub struct TxStatusForm {
    pub transaction_id: String,
    pub status: String,
}

pub async fn api_sales_transaction_status(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<TxStatusForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    match st
        .db
        .set_transaction_status(&form.transaction_id, &form.status)
        .await
    {
        Ok(tx) => Ok(Json(json!({
            "success": true,
            "transaction": tx,
            "message": format!("Status transaksi {} diubah menjadi {}.", form.transaction_id, form.status)
        }))),
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

#[derive(Deserialize)]
pub struct TxEditMonthsForm {
    pub transaction_id: String,
    pub months: i64,
}

pub async fn api_sales_transaction_edit_months(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<TxEditMonthsForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    match st
        .db
        .edit_transaction_months(&form.transaction_id, form.months)
        .await
    {
        Ok(tx) => Ok(Json(json!({
            "success": true,
            "transaction": tx,
            "message": format!(
                "Durasi transaksi {} diubah menjadi {} bulan ({}).",
                tx.transaction_id,
                tx.months,
                format_idr(tx.price)
            )
        }))),
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

pub async fn api_sales_adjustments(
    State(st): State<WebState>,
    headers: HeaderMap,
    Query(q): Query<LimitQuery>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    let limit = q.limit.unwrap_or(100).clamp(1, 500);
    match st.db.list_adjustments(limit).await {
        Ok(mut list) => {
            if let Some(status) = q
                .status
                .as_deref()
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
            {
                list.retain(|a| a.status.eq_ignore_ascii_case(status));
            }
            Ok(Json(json!({ "success": true, "adjustments": list })))
        }
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

#[derive(Deserialize)]
pub struct AdjustmentActionForm {
    pub adjustment_id: String,
    pub action: String, // "approve" | "reject"
}

pub async fn api_sales_adjustment_action(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<AdjustmentActionForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    let approve = form.action.eq_ignore_ascii_case("approve");
    match st.db.resolve_adjustment(&form.adjustment_id, approve).await {
        Ok(adj) => {
            let notice = if approve {
                format!(
                    "✅ <b>Koreksi {} DISETUJUI Admin</b>\nTransaksi <code>{}</code>: {} → {}.",
                    adj.adjustment_id,
                    adj.transaction_id,
                    format_idr(adj.old_price),
                    format_idr(adj.new_price)
                )
            } else {
                format!(
                    "❌ <b>Koreksi {} DITOLAK Admin</b>\nTransaksi <code>{}</code> tetap {} ({} bulan).",
                    adj.adjustment_id,
                    adj.transaction_id,
                    format_idr(adj.old_price),
                    adj.old_months
                )
            };
            let _ = st
                .bot
                .main_api()
                .send_html(adj.seller_telegram_id, &notice, None, None, true, None)
                .await;
            Ok(Json(json!({
                "success": true,
                "adjustment": adj,
                "message": format!("Koreksi {} telah {}.", adj.adjustment_id, if approve { "disetujui" } else { "ditolak" })
            })))
        }
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

#[derive(Deserialize)]
pub struct MonthlyQuery {
    pub year: Option<i32>,
    pub month: Option<u32>,
}

pub async fn api_sales_monthly(
    State(st): State<WebState>,
    headers: HeaderMap,
    Query(q): Query<MonthlyQuery>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    let now_wib = Utc::now().with_timezone(&Jakarta);
    let year = q.year.unwrap_or_else(|| now_wib.year());
    let month = q.month.unwrap_or_else(|| now_wib.month()).clamp(1, 12);
    match st.db.get_monthly_sales_report(year, month).await {
        Ok(report) => Ok(Json(json!({ "success": true, "report": report }))),
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

pub async fn api_sales_get_prices(
    State(st): State<WebState>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    let prices = st.db.get_plan_prices().await;
    Ok(Json(json!({ "success": true, "prices": prices })))
}

#[derive(Deserialize)]
pub struct SetPricesForm {
    pub fsub: i64,
    pub fsubpro: i64,
}

pub async fn api_sales_set_prices(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<SetPricesForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    if form.fsub < 0 || form.fsubpro < 0 {
        return Ok(Json(json!({ "success": false, "message": "Harga tidak boleh negatif." })));
    }
    match st.db.set_plan_prices(form.fsub, form.fsubpro).await {
        Ok(prices) => Ok(Json(json!({
            "success": true,
            "prices": prices,
            "message": format!(
                "Harga diperbarui: Fsub {} | Fsub Pro {}",
                format_idr(prices.fsub),
                format_idr(prices.fsubpro)
            )
        }))),
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}

pub async fn api_sales_export(
    State(st): State<WebState>,
    headers: HeaderMap,
) -> Response {
    if let Err(err) = require_admin_sales(&st, &headers) {
        return err.into_response();
    }
    let txs = st.db.list_transactions(5000).await.unwrap_or_default();
    let mut csv = String::from(
        "TransactionID,DateWIB,TimeWIB,SellerID,SellerName,TargetUserID,TargetUsername,Command,Plan,Months,UnitPrice,TotalPrice,Status,SettlementStatus,SettlementID\n",
    );
    for tx in txs {
        let esc = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
        csv.push_str(&format!(
            "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}\n",
            esc(&tx.transaction_id),
            esc(&tx.date_wib),
            esc(&tx.time_wib),
            esc(&tx.seller_id),
            esc(&tx.seller_name),
            tx.target_user_id,
            esc(&tx.target_username),
            esc(&tx.command),
            esc(&tx.plan),
            tx.months,
            tx.unit_price,
            tx.price,
            esc(&tx.status),
            esc(&tx.settlement_status),
            esc(&tx.settlement_id)
        ));
    }

    let mut resp = Response::new(axum::body::Body::from(csv));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/csv; charset=utf-8"),
    );
    resp.headers_mut().insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_static("attachment; filename=\"fsub_v2_sales.csv\""),
    );
    resp
}

#[derive(Deserialize)]
pub struct ResetSalesForm {
    pub confirm: String,
}

pub async fn api_sales_reset_all(
    State(st): State<WebState>,
    headers: HeaderMap,
    Form(form): Form<ResetSalesForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    require_admin_sales(&st, &headers)?;
    if form.confirm.trim() != "RESET" {
        return Ok(Json(json!({
            "success": false,
            "message": "Konfirmasi tidak cocok. Ketik RESET untuk mereset semua data penjualan."
        })));
    }
    match st.db.reset_all_sales_data().await {
        Ok(_) => Ok(Json(json!({
            "success": true,
            "message": "Seluruh data penjualan, setoran, dan koreksi telah direset."
        }))),
        Err(e) => Ok(Json(json!({ "success": false, "message": e.to_string() }))),
    }
}
