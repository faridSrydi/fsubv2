use serde::{Deserialize, Serialize};

pub const DEFAULT_START_TEXT: &str = "Hello {mention}\n\nAnda harus bergabung di Channel/Group saya terlebih dahulu untuk melihat file yang saya bagikan.";
pub const DEFAULT_BUTTON_TEXT: &str = "Join dulu";
pub const DEFAULT_TEXT_VVIP: &str = "Hello **{mention}**\n\nKami menyediakan Grup/Channel VVIP berbayar jika kalian ingin join silahkan pilih kategori di bawah ini";
pub const DEFAULT_TEXT_VVIP_PAYMENT: &str = "Default Text Payment\n\nDana:\n    0800000000\n    a/n name\n\nBank:\n    111111111\n    a/n name\n\nSetelah Pembayaran, Tekan tombol konfirmasi dan kirim bukti screenshot transfer anda, bot akan otomatis kirim link Grup/Channel VVIP.";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChildBotRecord {
    pub bot_id: i64,
    pub api_id: i32,
    pub api_hash: String,
    pub bot_token: String,
    pub username: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaPostRecord {
    pub file_id: String,
    /// `"photo"` | `"video"` | `"document"` | `"animation"` (defaults to `"photo"` for legacy Python entries)
    pub media_type: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdminChatRecord {
    pub chat_id: i64,
    pub title: String,
    pub username: String,
    pub chat_type: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ButtonOverride {
    /// Custom button text (empty = inherit global button_text). Supports `<tg-emoji ...>` tags.
    pub text: String,
    /// Optional color style override: `None` = inherit global, `Some("")` = Default, `Some("primary"|"success"|"danger")`.
    pub style: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SellerRecord {
    pub seller_id: String,
    pub telegram_user_id: i64,
    pub username: String,
    pub name: String,
    pub registered_at: String,
    pub registered_ts: i64,
    pub total_transactions: i64,
    pub total_revenue: i64,
    pub paid_amount: i64,
    pub amount_due: i64,
    pub status: String, // "Active" | "Inactive"
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SellerActivity {
    pub activity_id: String,
    pub seller_id: String,
    pub seller_name: String,
    pub seller_telegram_id: i64,
    pub command: String,
    pub target_user_id: i64,
    pub target_username: String,
    pub target_name: String,
    pub plan: String,
    pub months: i64,
    pub date_wib: String,
    pub time_wib: String,
    pub created_ts: i64,
    pub status: String,
    pub note: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SellerTransaction {
    pub transaction_id: String,
    pub source_key: String,
    pub seller_id: String,
    pub seller_name: String,
    pub seller_telegram_id: i64,
    pub target_user_id: i64,
    pub bot_id: Option<i64>,
    pub target_username: String,
    pub target_name: String,
    pub plan: String, // "fsub" | "fsubpro"
    pub command: String, // "fsub" | "fsubpro" | "exfsub" | "upgrade"
    pub months: i64,
    pub unit_price: i64,
    pub price: i64,
    pub date_wib: String,
    pub time_wib: String,
    pub year: i32,
    pub month: u32,
    pub created_ts: i64,
    pub status: String,            // "Success" | "Failed" | "Pending" | "Cancelled"
    pub settlement_id: String,     // "" if unpaid, else "STL-0001"
    pub settlement_status: String, // "Unpaid" | "Pending" | "Settled"
    pub prev_date_end_ts: Option<i64>,
    pub had_akses_before: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SellerAdjustment {
    pub adjustment_id: String,
    pub transaction_id: String,
    pub seller_id: String,
    pub seller_name: String,
    pub seller_telegram_id: i64,
    pub target_user_id: i64,
    pub target_username: String,
    pub plan: String,
    pub kind: String, // "cancel" | "change_months"
    pub old_months: i64,
    pub new_months: i64,
    pub old_price: i64,
    pub new_price: i64,
    pub reason: String,
    pub status: String, // "Pending" | "Approved" | "Rejected" | "AutoUndone" | "AutoUpgraded"
    pub requested_at: String,
    pub resolved_at: String,
    pub created_ts: i64,
    pub origin_chat_id: i64,
    pub origin_message_id: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SellerSettlement {
    pub settlement_id: String,
    pub seller_id: String,
    pub seller_name: String,
    pub seller_telegram_id: i64,
    pub period_start: String,
    pub period_end: String,
    pub tx_count: i64,
    pub tx_ids: Vec<String>,
    pub amount: i64,
    pub status: String, // "Pending" | "Approved" | "Rejected"
    pub requested_at: String,
    pub confirmed_at: String,
    pub created_ts: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlanPrices {
    pub fsub: i64,
    pub fsubpro: i64,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DailyRevenuePoint {
    pub date: String,
    pub revenue: i64,
    pub transactions: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonthlyPoint {
    pub month: u32,
    pub label: String,
    pub revenue: i64,
    pub transactions: i64,
    pub failed: i64,
    pub fsub_sold: i64,
    pub fsubpro_sold: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SellerRankingRow {
    pub rank: usize,
    pub seller_id: String,
    pub seller_name: String,
    pub username: String,
    pub telegram_user_id: i64,
    pub total_transactions: i64,
    pub fsub_sold: i64,
    pub fsubpro_sold: i64,
    pub total_revenue: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SalesOverviewStats {
    pub total_sellers: i64,
    pub active_sellers: i64,
    pub total_transactions: i64,
    pub total_revenue: i64,
    pub today_revenue: i64,
    pub month_revenue: i64,
    pub month_transactions: i64,
    pub top_seller_name: String,
    pub top_seller_id: String,
    pub top_seller_revenue: i64,
    pub fsub_sold: i64,
    pub fsubpro_sold: i64,
    pub fsub_revenue: i64,
    pub fsubpro_revenue: i64,
    pub daily_series: Vec<DailyRevenuePoint>,
    pub monthly_series: Vec<MonthlyPoint>,
    pub seller_performance: Vec<SellerRankingRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonthlyComparison {
    pub current_month_revenue: i64,
    pub prev_month_revenue: i64,
    pub mom_growth_pct: f64,
    pub same_month_prev_year_revenue: i64,
    pub yoy_growth_pct: f64,
    pub ytd_revenue: i64,
    pub highest_revenue_month: String,
    pub highest_revenue_amount: i64,
    pub highest_tx_month: String,
    pub highest_tx_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonthlySalesReport {
    pub year: i32,
    pub month: u32,
    pub month_name: String,
    pub total_revenue: i64,
    pub total_success: i64,
    pub total_failed: i64,
    pub active_sellers_count: i64,
    pub avg_transaction_value: i64,
    pub fsub_sold: i64,
    pub fsubpro_sold: i64,
    pub yearly_series: Vec<MonthlyPoint>,
    pub ranking: Vec<SellerRankingRow>,
    pub comparison: MonthlyComparison,
    pub transactions: Vec<SellerTransaction>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SellerDetailReport {
    pub seller: SellerRecord,
    pub success_count: i64,
    pub failed_count: i64,
    pub total_revenue: i64,
    pub avg_transaction: i64,
    pub fsub_sold: i64,
    pub fsubpro_sold: i64,
    pub today_revenue: i64,
    pub month_revenue: i64,
    pub month_transactions: i64,
    pub unpaid_period_start: Option<String>,
    pub unpaid_period_end: Option<String>,
    pub unpaid_tx_count: i64,
    pub unpaid_amount: i64,
    pub pending_settlement: Option<SellerSettlement>,
    pub settlements: Vec<SellerSettlement>,
    pub monthly_performance: Vec<MonthlyPoint>,
    pub activities: Vec<SellerActivity>,
    pub transactions: Vec<SellerTransaction>,
}
