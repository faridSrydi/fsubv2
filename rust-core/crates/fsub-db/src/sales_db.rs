use crate::{get_i64_flex, normalize_plan, AppDatabase};
use crate::models::*;
use anyhow::{anyhow, Result};
use bson::{doc, Document};
use chrono::{Datelike, Duration, TimeZone, Utc};
use chrono_tz::Asia::Jakarta;
use futures::TryStreamExt;
use mongodb::options::{FindOptions, IndexOptions, ReturnDocument};
use mongodb::{Collection, IndexModel};
use std::collections::HashMap;

const MONTH_LABELS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "Mei", "Jun", "Jul", "Agu", "Sep", "Okt", "Nov", "Des",
];

fn month_label(m: u32) -> &'static str {
    MONTH_LABELS
        .get(m.saturating_sub(1) as usize)
        .copied()
        .unwrap_or("?")
}

pub fn format_idr(amount: i64) -> String {
    let neg = amount < 0;
    let s = amount.unsigned_abs().to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, ch) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            out.push('.');
        }
        out.push(ch);
    }
    let formatted: String = out.chars().rev().collect();
    if neg {
        format!("-Rp {formatted}")
    } else {
        format!("Rp {formatted}")
    }
}

impl AppDatabase {
    fn coll_sellers(&self) -> Collection<Document> {
        self.db().collection("seller_records")
    }
    fn coll_activities(&self) -> Collection<Document> {
        self.db().collection("seller_activities")
    }
    fn coll_transactions(&self) -> Collection<Document> {
        self.db().collection("seller_transactions")
    }
    fn coll_settlements(&self) -> Collection<Document> {
        self.db().collection("seller_settlements")
    }
    fn coll_adjustments(&self) -> Collection<Document> {
        self.db().collection("seller_adjustments")
    }
    fn coll_prices(&self) -> Collection<Document> {
        self.db().collection("seller_prices")
    }
    fn coll_counters(&self) -> Collection<Document> {
        self.db().collection("seller_counters")
    }

    pub async fn ensure_sales_indexes(&self) -> Result<()> {
        let _ = self
            .coll_sellers()
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "telegram_user_id": 1 })
                    .options(IndexOptions::builder().unique(true).build())
                    .build(),
            )
            .await;
        let _ = self
            .coll_transactions()
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "transaction_id": 1 })
                    .options(IndexOptions::builder().unique(true).build())
                    .build(),
            )
            .await;
        let _ = self
            .coll_transactions()
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "seller_telegram_id": 1, "created_ts": -1 })
                    .build(),
            )
            .await;
        let _ = self
            .coll_settlements()
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "settlement_id": 1 })
                    .options(IndexOptions::builder().unique(true).build())
                    .build(),
            )
            .await;
        let _ = self
            .coll_adjustments()
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "adjustment_id": 1 })
                    .options(IndexOptions::builder().unique(true).build())
                    .build(),
            )
            .await;
        Ok(())
    }

    async fn next_seq(&self, name: &str) -> i64 {
        let res = self
            .coll_counters()
            .find_one_and_update(
                doc! { "_id": name },
                doc! { "$inc": { "seq": 1_i64 } },
            )
            .upsert(true)
            .return_document(ReturnDocument::After)
            .await
            .ok()
            .flatten();
        res.and_then(|d| get_i64_flex(&d, "seq")).unwrap_or(1)
    }

    // ==================== PLAN PRICES ====================

    pub async fn get_plan_prices(&self) -> PlanPrices {
        if let Ok(Some(d)) = self.coll_prices().find_one(doc! { "_id": "default" }).await {
            return PlanPrices {
                fsub: get_i64_flex(&d, "fsub").unwrap_or(self.default_price_fsub()),
                fsubpro: get_i64_flex(&d, "fsubpro").unwrap_or(self.default_price_fsubpro()),
                updated_at: d.get_str("updated_at").unwrap_or("-").to_string(),
            };
        }
        PlanPrices {
            fsub: self.default_price_fsub(),
            fsubpro: self.default_price_fsubpro(),
            updated_at: "default (.env)".to_string(),
        }
    }

    pub async fn set_plan_prices(&self, fsub: i64, fsubpro: i64) -> Result<PlanPrices> {
        let now_str = Utc::now()
            .with_timezone(&Jakarta)
            .format("%Y-%m-%d %H:%M:%S WIB")
            .to_string();
        self.coll_prices()
            .update_one(
                doc! { "_id": "default" },
                doc! {
                    "$set": {
                        "fsub": fsub.max(0),
                        "fsubpro": fsubpro.max(0),
                        "updated_at": &now_str,
                    }
                },
            )
            .upsert(true)
            .await?;
        Ok(PlanPrices {
            fsub: fsub.max(0),
            fsubpro: fsubpro.max(0),
            updated_at: now_str,
        })
    }

    // ==================== SELLERS ====================

    pub async fn ensure_seller(
        &self,
        telegram_user_id: i64,
        username: &str,
        name: &str,
    ) -> Result<SellerRecord> {
        let clean_u = username.trim().trim_start_matches('@').to_string();
        let clean_n = if name.trim().is_empty() {
            if !clean_u.is_empty() {
                format!("@{clean_u}")
            } else {
                format!("Seller {telegram_user_id}")
            }
        } else {
            name.trim().to_string()
        };

        if let Some(d) = self
            .coll_sellers()
            .find_one(doc! { "telegram_user_id": telegram_user_id })
            .await?
        {
            let _ = self
                .coll_sellers()
                .update_one(
                    doc! { "telegram_user_id": telegram_user_id },
                    doc! { "$set": { "username": &clean_u, "name": &clean_n } },
                )
                .await;
            let mut rec = parse_seller_doc(&d);
            rec.username = clean_u;
            rec.name = clean_n;
            return Ok(rec);
        }

        let seq = self.next_seq("seller_seq").await;
        let seller_id = format!("SEL-{seq:03}");
        let now = Utc::now();
        let now_wib = now.with_timezone(&Jakarta);
        let registered_at = now_wib.format("%Y-%m-%d %H:%M WIB").to_string();
        let rec = SellerRecord {
            seller_id: seller_id.clone(),
            telegram_user_id,
            username: clean_u.clone(),
            name: clean_n.clone(),
            registered_at: registered_at.clone(),
            registered_ts: now.timestamp(),
            total_transactions: 0,
            total_revenue: 0,
            paid_amount: 0,
            amount_due: 0,
            status: "Active".to_string(),
        };
        let _ = self
            .coll_sellers()
            .insert_one(doc! {
                "seller_id": &rec.seller_id,
                "telegram_user_id": rec.telegram_user_id,
                "username": &rec.username,
                "name": &rec.name,
                "registered_at": &rec.registered_at,
                "registered_ts": rec.registered_ts,
                "total_transactions": 0_i64,
                "total_revenue": 0_i64,
                "paid_amount": 0_i64,
                "amount_due": 0_i64,
                "status": "Active",
            })
            .await;
        Ok(rec)
    }

    pub async fn get_seller_by_tg_id(&self, tg_id: i64) -> Result<Option<SellerRecord>> {
        let d_opt = self
            .coll_sellers()
            .find_one(doc! { "telegram_user_id": tg_id })
            .await?;
        Ok(d_opt.as_ref().map(parse_seller_doc))
    }

    pub async fn get_seller_by_id(&self, seller_id: &str) -> Result<Option<SellerRecord>> {
        let d_opt = self
            .coll_sellers()
            .find_one(doc! { "seller_id": seller_id })
            .await?;
        Ok(d_opt.as_ref().map(parse_seller_doc))
    }

    /// Finds the most recent seller who sold/extended this bot (by `bot_id` or its `owner_id`).
    pub async fn get_seller_for_bot_or_owner(
        &self,
        bot_id: i64,
        owner_id: Option<i64>,
    ) -> Option<SellerRecord> {
        let mut targets = vec![bot_id];
        if let Some(oid) = owner_id.filter(|&o| o > 0 && o != bot_id) {
            targets.push(oid);
        }
        let opts = mongodb::options::FindOneOptions::builder()
            .sort(doc! { "created_ts": -1 })
            .build();
        let d_opt = self
            .coll_transactions()
            .find_one(doc! {
                "$or": [
                    { "bot_id": bot_id },
                    { "target_user_id": { "$in": targets } }
                ],
                "status": "Success"
            })
            .with_options(opts)
            .await
            .ok()
            .flatten()?;
        let tx = parse_tx_doc(&d_opt);
        if tx.seller_telegram_id <= 0 {
            return None;
        }
        if let Ok(Some(rec)) = self.get_seller_by_tg_id(tx.seller_telegram_id).await {
            return Some(rec);
        }
        Some(SellerRecord {
            seller_id: tx.seller_id,
            telegram_user_id: tx.seller_telegram_id,
            username: String::new(),
            name: tx.seller_name,
            registered_at: String::new(),
            registered_ts: 0,
            total_transactions: 0,
            total_revenue: 0,
            paid_amount: 0,
            amount_due: 0,
            status: "Active".to_string(),
        })
    }

    pub async fn list_sellers(&self) -> Result<Vec<SellerRecord>> {
        let mut cursor = self
            .coll_sellers()
            .find(doc! {})
            .sort(doc! { "total_revenue": -1, "registered_ts": 1 })
            .await?;
        let mut out = Vec::new();
        while let Some(d) = cursor.try_next().await? {
            out.push(parse_seller_doc(&d));
        }
        Ok(out)
    }

    pub async fn set_seller_status(&self, seller_id: &str, status: &str) -> Result<()> {
        let clean = if status.eq_ignore_ascii_case("inactive") {
            "Inactive"
        } else {
            "Active"
        };
        self.coll_sellers()
            .update_one(
                doc! { "seller_id": seller_id },
                doc! { "$set": { "status": clean } },
            )
            .await?;
        Ok(())
    }

    pub async fn recompute_seller_totals(&self, seller_tg_id: i64) -> Result<()> {
        let mut cursor = self
            .coll_transactions()
            .find(doc! { "seller_telegram_id": seller_tg_id, "status": "Success" })
            .await?;
        let mut total_tx = 0_i64;
        let mut total_rev = 0_i64;
        let mut settled_amt = 0_i64;
        while let Some(d) = cursor.try_next().await? {
            let tx = parse_tx_doc(&d);
            total_tx += 1;
            total_rev += tx.price;
            if tx.settlement_status == "Settled" {
                settled_amt += tx.price;
            }
        }
        let existing_paid = self
            .get_seller_by_tg_id(seller_tg_id)
            .await?
            .map(|s| s.paid_amount)
            .unwrap_or(0);
        let paid = existing_paid.max(settled_amt).min(total_rev);
        let due = (total_rev - paid).max(0);
        self.coll_sellers()
            .update_one(
                doc! { "telegram_user_id": seller_tg_id },
                doc! {
                    "$set": {
                        "total_transactions": total_tx,
                        "total_revenue": total_rev,
                        "paid_amount": paid,
                        "amount_due": due,
                    }
                },
            )
            .await?;
        Ok(())
    }

    pub async fn record_seller_manual_payment(&self, seller_id: &str, amount: i64) -> Result<SellerRecord> {
        let Some(mut seller) = self.get_seller_by_id(seller_id).await? else {
            return Err(anyhow!("Seller {seller_id} tidak ditemukan"));
        };
        let add_amt = if amount <= 0 { seller.amount_due } else { amount };
        let new_paid = (seller.paid_amount + add_amt).min(seller.total_revenue);
        let new_due = (seller.total_revenue - new_paid).max(0);

        // If full due is paid, mark unpaid Success transactions as Settled
        if new_due == 0 {
            self.coll_transactions()
                .update_many(
                    doc! {
                        "seller_telegram_id": seller.telegram_user_id,
                        "status": "Success",
                        "settlement_status": { "$ne": "Settled" }
                    },
                    doc! { "$set": { "settlement_status": "Settled", "settlement_id": "MANUAL" } },
                )
                .await?;
        }

        self.coll_sellers()
            .update_one(
                doc! { "seller_id": seller_id },
                doc! { "$set": { "paid_amount": new_paid, "amount_due": new_due } },
            )
            .await?;
        seller.paid_amount = new_paid;
        seller.amount_due = new_due;
        Ok(seller)
    }

    // ==================== RECORD TRANSACTION + ACTIVITY ====================

    #[allow(clippy::too_many_arguments)]
    pub async fn record_sale_transaction(
        &self,
        seller_tg_id: i64,
        seller_username: &str,
        seller_name: &str,
        target_user_id: i64,
        bot_id: Option<i64>,
        target_username: &str,
        target_name: &str,
        plan: &str,
        command: &str,
        months: i64,
        prev_date_end_ts: Option<i64>,
        had_akses_before: bool,
        note: &str,
    ) -> Result<SellerTransaction> {
        let seller = self
            .ensure_seller(seller_tg_id, seller_username, seller_name)
            .await?;
        let prices = self.get_plan_prices().await;
        let norm_plan = normalize_plan(plan);
        let unit_price = if norm_plan == "fsubpro" {
            prices.fsubpro
        } else {
            prices.fsub
        };
        let total_price = unit_price * months.max(1);

        let now = Utc::now();
        let now_wib = now.with_timezone(&Jakarta);
        let date_compact = now_wib.format("%Y%m%d").to_string();
        let seq = self.next_seq("tx_seq").await;
        let tx_id = format!("TRX-{date_compact}-{seq:05}");
        let clean_bot_id = bot_id.filter(|&b| b > 0);
        let source_key = format!(
            "{seller_tg_id}:{}:{command}:{}",
            clean_bot_id.unwrap_or(target_user_id),
            now.timestamp_millis()
        );

        let tx = SellerTransaction {
            transaction_id: tx_id.clone(),
            source_key: source_key.clone(),
            seller_id: seller.seller_id.clone(),
            seller_name: seller.name.clone(),
            seller_telegram_id: seller_tg_id,
            target_user_id,
            bot_id: clean_bot_id,
            target_username: target_username.trim().trim_start_matches('@').to_string(),
            target_name: target_name.trim().to_string(),
            plan: norm_plan.clone(),
            command: command.to_string(),
            months: months.max(1),
            unit_price,
            price: total_price,
            date_wib: now_wib.format("%Y-%m-%d").to_string(),
            time_wib: now_wib.format("%H:%M:%S").to_string(),
            year: now_wib.year(),
            month: now_wib.month(),
            created_ts: now.timestamp(),
            status: "Success".to_string(),
            settlement_id: String::new(),
            settlement_status: "Unpaid".to_string(),
            prev_date_end_ts,
            had_akses_before,
        };

        let mut tx_doc = doc! {
            "transaction_id": &tx.transaction_id,
            "source_key": &tx.source_key,
            "seller_id": &tx.seller_id,
            "seller_name": &tx.seller_name,
            "seller_telegram_id": tx.seller_telegram_id,
            "target_user_id": tx.target_user_id,
            "target_username": &tx.target_username,
            "target_name": &tx.target_name,
            "plan": &tx.plan,
            "command": &tx.command,
            "months": tx.months,
            "unit_price": tx.unit_price,
            "price": tx.price,
            "date_wib": &tx.date_wib,
            "time_wib": &tx.time_wib,
            "year": tx.year,
            "month": tx.month as i32,
            "created_ts": tx.created_ts,
            "status": &tx.status,
            "settlement_id": &tx.settlement_id,
            "settlement_status": &tx.settlement_status,
            "had_akses_before": tx.had_akses_before,
        };
        if let Some(bid) = tx.bot_id {
            tx_doc.insert("bot_id", bid);
        }
        if let Some(prev) = tx.prev_date_end_ts {
            tx_doc.insert("prev_date_end_ts", prev);
        }
        self.coll_transactions().insert_one(tx_doc).await?;

        let _ = self
            .record_seller_activity(
                &seller,
                command,
                target_user_id,
                &tx.target_username,
                &tx.target_name,
                &tx.plan,
                tx.months,
                "Success",
                note,
            )
            .await;

        let _ = self.recompute_seller_totals(seller_tg_id).await;
        Ok(tx)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_seller_activity(
        &self,
        seller: &SellerRecord,
        command: &str,
        target_user_id: i64,
        target_username: &str,
        target_name: &str,
        plan: &str,
        months: i64,
        status: &str,
        note: &str,
    ) -> Result<()> {
        let now = Utc::now();
        let now_wib = now.with_timezone(&Jakarta);
        let seq = self.next_seq("act_seq").await;
        let act_id = format!("ACT-{seq:05}");
        self.coll_activities()
            .insert_one(doc! {
                "activity_id": act_id,
                "seller_id": &seller.seller_id,
                "seller_name": &seller.name,
                "seller_telegram_id": seller.telegram_user_id,
                "command": command,
                "target_user_id": target_user_id,
                "target_username": target_username,
                "target_name": target_name,
                "plan": plan,
                "months": months,
                "date_wib": now_wib.format("%Y-%m-%d").to_string(),
                "time_wib": now_wib.format("%H:%M:%S").to_string(),
                "created_ts": now.timestamp(),
                "status": status,
                "note": note,
            })
            .await?;
        Ok(())
    }

    pub async fn get_transaction(&self, tx_id: &str) -> Result<Option<SellerTransaction>> {
        let d_opt = self
            .coll_transactions()
            .find_one(doc! { "transaction_id": tx_id })
            .await?;
        Ok(d_opt.as_ref().map(parse_tx_doc))
    }

    /// Automatically fills `bot_id` on the buyer's latest `/fsub` or `/fsubpro` transaction
    /// as soon as their bot is deployed & goes live (via `/buatbot`, WebApp deploy, or Admin panel).
    pub async fn attach_bot_id_to_latest_grant_tx(
        &self,
        buyer_user_id: i64,
        bot_id: i64,
    ) -> Result<bool> {
        if buyer_user_id <= 0 || bot_id <= 0 {
            return Ok(false);
        }
        let opts = mongodb::options::FindOneOptions::builder()
            .sort(doc! { "created_ts": -1 })
            .build();
        let d_opt = self
            .coll_transactions()
            .find_one(doc! {
                "target_user_id": buyer_user_id,
                "command": { "$in": ["fsub", "fsubpro"] },
                "status": "Success",
                "$or": [
                    { "bot_id": { "$exists": false } },
                    { "bot_id": bson::Bson::Null },
                    { "bot_id": 0_i64 }
                ]
            })
            .with_options(opts)
            .await?;
        let Some(d) = d_opt else {
            return Ok(false);
        };
        let tx_id = d.get_str("transaction_id").unwrap_or("");
        if tx_id.is_empty() {
            return Ok(false);
        }
        let res = self
            .coll_transactions()
            .update_one(
                doc! { "transaction_id": tx_id },
                doc! { "$set": { "bot_id": bot_id } },
            )
            .await?;
        Ok(res.modified_count > 0)
    }

    /// Backfills missing `bot_id` (on deployed `/fsub`, `/fsubpro`) and missing buyer `target_user_id`
    /// (on legacy `/exfsub`, `/upgrade` records where `bot_id` was stored in `target_user_id`)
    /// using the `owner` collection in a single query.
    async fn enrich_transactions_buyer_and_bot(&self, txs: &mut [SellerTransaction]) {
        if txs.is_empty() {
            return;
        }
        let needs_check = txs
            .iter()
            .any(|t| t.bot_id.unwrap_or(0) <= 0 || t.target_user_id <= 0);
        if !needs_check {
            return;
        }
        let owner_coll: Collection<Document> = self.db().collection("owner");
        let Ok(mut cursor) = owner_coll.find(doc! {}).await else {
            return;
        };
        let mut bot_to_owner: HashMap<i64, i64> = HashMap::new();
        let mut owner_to_bots: HashMap<i64, Vec<i64>> = HashMap::new();
        while let Ok(Some(d)) = cursor.try_next().await {
            if let (Some(bid), Some(oid)) = (get_i64_flex(&d, "bot_id"), get_i64_flex(&d, "owner_id"))
            {
                if bid > 0 && oid > 0 {
                    bot_to_owner.insert(bid, oid);
                    owner_to_bots.entry(oid).or_default().push(bid);
                }
            }
        }
        for bots in owner_to_bots.values_mut() {
            bots.sort_unstable();
            bots.dedup();
        }

        // Track bots already assigned to grant transactions so we don't double-assign on multi-bot buyers
        let mut assigned_grant_bots: std::collections::HashSet<i64> = txs
            .iter()
            .filter(|t| matches!(t.command.as_str(), "fsub" | "fsubpro"))
            .filter_map(|t| t.bot_id.filter(|&b| b > 0))
            .collect();

        for tx in txs.iter_mut() {
            let mut changed_db = false;
            if matches!(tx.command.as_str(), "exfsub" | "upgrade") {
                if tx.bot_id.unwrap_or(0) <= 0 && tx.target_user_id > 0 {
                    // Legacy record: `target_user_id` held the `bot_id`
                    let bid = tx.target_user_id;
                    tx.bot_id = Some(bid);
                    if let Some(&oid) = bot_to_owner.get(&bid) {
                        tx.target_user_id = oid;
                    } else {
                        tx.target_user_id = 0;
                    }
                    changed_db = true;
                } else if let Some(bid) = tx.bot_id.filter(|&b| b > 0) {
                    if tx.target_user_id <= 0 {
                        if let Some(&oid) = bot_to_owner.get(&bid) {
                            tx.target_user_id = oid;
                            changed_db = true;
                        }
                    }
                }
            } else if matches!(tx.command.as_str(), "fsub" | "fsubpro")
                && tx.bot_id.unwrap_or(0) <= 0
                && tx.target_user_id > 0
                && tx.status == "Success"
            {
                if let Some(bots) = owner_to_bots.get(&tx.target_user_id) {
                    // Prefer an unassigned bot owned by this buyer; if only 1 bot exists & user has no pending akses, attach it
                    let pick = bots
                        .iter()
                        .rev()
                        .copied()
                        .find(|b| !assigned_grant_bots.contains(b));
                    if let Some(bid) = pick {
                        if !self.has_akses(tx.target_user_id).await.unwrap_or(false) {
                            tx.bot_id = Some(bid);
                            assigned_grant_bots.insert(bid);
                            changed_db = true;
                        }
                    }
                }
            }

            if changed_db && !tx.transaction_id.is_empty() {
                let mut set_doc = doc! { "target_user_id": tx.target_user_id };
                if let Some(bid) = tx.bot_id.filter(|&b| b > 0) {
                    set_doc.insert("bot_id", bid);
                }
                let _ = self
                    .coll_transactions()
                    .update_one(
                        doc! { "transaction_id": &tx.transaction_id },
                        doc! { "$set": set_doc },
                    )
                    .await;
            }
        }
    }

    pub async fn list_transactions(&self, limit: i64) -> Result<Vec<SellerTransaction>> {
        let opts = FindOptions::builder()
            .sort(doc! { "created_ts": -1 })
            .limit(limit.max(1))
            .build();
        let mut cursor = self.coll_transactions().find(doc! {}).with_options(opts).await?;
        let mut out = Vec::new();
        while let Some(d) = cursor.try_next().await? {
            out.push(parse_tx_doc(&d));
        }
        self.enrich_transactions_buyer_and_bot(&mut out).await;
        Ok(out)
    }

    pub async fn list_activities(&self, limit: i64) -> Result<Vec<SellerActivity>> {
        let opts = FindOptions::builder()
            .sort(doc! { "created_ts": -1 })
            .limit(limit.max(1))
            .build();
        let mut cursor = self.coll_activities().find(doc! {}).with_options(opts).await?;
        let mut out = Vec::new();
        while let Some(d) = cursor.try_next().await? {
            out.push(parse_activity_doc(&d));
        }
        Ok(out)
    }

    pub async fn set_transaction_status(&self, tx_id: &str, status: &str) -> Result<SellerTransaction> {
        let Some(mut tx) = self.get_transaction(tx_id).await? else {
            return Err(anyhow!("Transaksi {tx_id} tidak ditemukan"));
        };
        self.coll_transactions()
            .update_one(
                doc! { "transaction_id": tx_id },
                doc! { "$set": { "status": status } },
            )
            .await?;
        tx.status = status.to_string();
        let _ = self.recompute_seller_totals(tx.seller_telegram_id).await;
        Ok(tx)
    }

    pub async fn edit_transaction_months(&self, tx_id: &str, new_months: i64) -> Result<SellerTransaction> {
        let clamped = new_months.clamp(1, 24);
        let Some(mut tx) = self.get_transaction(tx_id).await? else {
            return Err(anyhow!("Transaksi {tx_id} tidak ditemukan"));
        };
        let new_price = tx.unit_price * clamped;
        self.coll_transactions()
            .update_one(
                doc! { "transaction_id": tx_id },
                doc! { "$set": { "months": clamped, "price": new_price } },
            )
            .await?;
        tx.months = clamped;
        tx.price = new_price;

        // Also update the target's expiry proportionally (prefer live `bot_id` if deployed/extended)!
        let exp_target = tx.bot_id.filter(|&b| b > 0).unwrap_or(tx.target_user_id);
        let base_ts = tx.prev_date_end_ts.unwrap_or(tx.created_ts);
        let new_exp = Utc
            .timestamp_opt(base_ts, 0)
            .single()
            .unwrap_or_else(Utc::now)
            + Duration::days(clamped * 30);
        if exp_target > 0 {
            let _ = self.add_expired(exp_target, new_exp).await;
        }
        let _ = self.recompute_seller_totals(tx.seller_telegram_id).await;
        Ok(tx)
    }

    // ==================== SETTLEMENTS (`/setor` + Web Approval) ====================

    pub async fn create_settlement_request(&self, seller_tg_id: i64) -> Result<SellerSettlement> {
        let Some(seller) = self.get_seller_by_tg_id(seller_tg_id).await? else {
            return Err(anyhow!("Belum ada data penjualan atas nama akun kamu."));
        };
        if let Some(pending) = self.get_pending_settlement(seller_tg_id).await? {
            return Err(anyhow!(
                "Masih ada permintaan setoran {} ({}) yang menunggu konfirmasi Owner.",
                pending.settlement_id,
                format_idr(pending.amount)
            ));
        }

        let mut cursor = self
            .coll_transactions()
            .find(doc! {
                "seller_telegram_id": seller_tg_id,
                "status": "Success",
                "settlement_status": "Unpaid"
            })
            .sort(doc! { "created_ts": 1 })
            .await?;

        let mut txs = Vec::new();
        while let Some(d) = cursor.try_next().await? {
            txs.push(parse_tx_doc(&d));
        }
        if txs.is_empty() {
            return Err(anyhow!("Semua tagihan kamu sudah lunas (Rp 0)!"));
        }

        let amount: i64 = txs.iter().map(|t| t.price).sum();
        let tx_ids: Vec<String> = txs.iter().map(|t| t.transaction_id.clone()).collect();
        let period_start = txs.first().map(|t| t.date_wib.clone()).unwrap_or_default();
        let period_end = txs.last().map(|t| t.date_wib.clone()).unwrap_or_default();

        let seq = self.next_seq("stl_seq").await;
        let stl_id = format!("STL-{seq:04}");
        let now = Utc::now();
        let req_at = now
            .with_timezone(&Jakarta)
            .format("%Y-%m-%d %H:%M:%S WIB")
            .to_string();

        let stl = SellerSettlement {
            settlement_id: stl_id.clone(),
            seller_id: seller.seller_id.clone(),
            seller_name: seller.name.clone(),
            seller_telegram_id: seller_tg_id,
            period_start,
            period_end,
            tx_count: txs.len() as i64,
            tx_ids: tx_ids.clone(),
            amount,
            status: "Pending".to_string(),
            requested_at: req_at,
            confirmed_at: String::new(),
            created_ts: now.timestamp(),
        };

        self.coll_settlements()
            .insert_one(doc! {
                "settlement_id": &stl.settlement_id,
                "seller_id": &stl.seller_id,
                "seller_name": &stl.seller_name,
                "seller_telegram_id": stl.seller_telegram_id,
                "period_start": &stl.period_start,
                "period_end": &stl.period_end,
                "tx_count": stl.tx_count,
                "tx_ids": &stl.tx_ids,
                "amount": stl.amount,
                "status": "Pending",
                "requested_at": &stl.requested_at,
                "confirmed_at": "",
                "created_ts": stl.created_ts,
            })
            .await?;

        self.coll_transactions()
            .update_many(
                doc! { "transaction_id": { "$in": &tx_ids } },
                doc! { "$set": { "settlement_id": &stl_id, "settlement_status": "Pending" } },
            )
            .await?;

        Ok(stl)
    }

    pub async fn get_pending_settlement(&self, seller_tg_id: i64) -> Result<Option<SellerSettlement>> {
        let d_opt = self
            .coll_settlements()
            .find_one(doc! { "seller_telegram_id": seller_tg_id, "status": "Pending" })
            .await?;
        Ok(d_opt.as_ref().map(parse_settlement_doc))
    }

    pub async fn list_settlements(&self, limit: i64) -> Result<Vec<SellerSettlement>> {
        let opts = FindOptions::builder()
            .sort(doc! { "created_ts": -1 })
            .limit(limit.max(1))
            .build();
        let mut cursor = self.coll_settlements().find(doc! {}).with_options(opts).await?;
        let mut out = Vec::new();
        while let Some(d) = cursor.try_next().await? {
            out.push(parse_settlement_doc(&d));
        }
        Ok(out)
    }

    pub async fn resolve_settlement(&self, settlement_id: &str, approve: bool) -> Result<SellerSettlement> {
        let Some(d) = self
            .coll_settlements()
            .find_one(doc! { "settlement_id": settlement_id })
            .await?
        else {
            return Err(anyhow!("Settlement {settlement_id} tidak ditemukan"));
        };
        let mut stl = parse_settlement_doc(&d);
        if stl.status != "Pending" {
            return Err(anyhow!("Settlement {settlement_id} sudah berstatus {}", stl.status));
        }

        let confirmed_at = Utc::now()
            .with_timezone(&Jakarta)
            .format("%Y-%m-%d %H:%M:%S WIB")
            .to_string();
        let new_status = if approve { "Approved" } else { "Rejected" };

        self.coll_settlements()
            .update_one(
                doc! { "settlement_id": settlement_id },
                doc! { "$set": { "status": new_status, "confirmed_at": &confirmed_at } },
            )
            .await?;

        if approve {
            self.coll_transactions()
                .update_many(
                    doc! { "transaction_id": { "$in": &stl.tx_ids } },
                    doc! { "$set": { "settlement_status": "Settled" } },
                )
                .await?;
        } else {
            self.coll_transactions()
                .update_many(
                    doc! { "transaction_id": { "$in": &stl.tx_ids } },
                    doc! { "$set": { "settlement_status": "Unpaid", "settlement_id": "" } },
                )
                .await?;
        }

        let _ = self.recompute_seller_totals(stl.seller_telegram_id).await;
        stl.status = new_status.to_string();
        stl.confirmed_at = confirmed_at;
        Ok(stl)
    }

    // ==================== ADJUSTMENTS (`✏️ Koreksi / Batal`) ====================

    #[allow(clippy::too_many_arguments)]
    pub async fn create_adjustment(
        &self,
        tx: &SellerTransaction,
        kind: &str,
        new_months: i64,
        reason: &str,
        status: &str,
        origin_chat_id: i64,
        origin_message_id: i64,
    ) -> Result<SellerAdjustment> {
        let seq = self.next_seq("adj_seq").await;
        let adj_id = format!("ADJ-{seq:04}");
        let now = Utc::now();
        let now_str = now
            .with_timezone(&Jakarta)
            .format("%Y-%m-%d %H:%M:%S WIB")
            .to_string();
        let new_price = if kind == "cancel" {
            0
        } else {
            tx.unit_price * new_months.max(1)
        };
        let resolved_at = if status == "Pending" {
            String::new()
        } else {
            now_str.clone()
        };

        let adj = SellerAdjustment {
            adjustment_id: adj_id.clone(),
            transaction_id: tx.transaction_id.clone(),
            seller_id: tx.seller_id.clone(),
            seller_name: tx.seller_name.clone(),
            seller_telegram_id: tx.seller_telegram_id,
            target_user_id: tx.target_user_id,
            target_username: tx.target_username.clone(),
            plan: tx.plan.clone(),
            kind: kind.to_string(),
            old_months: tx.months,
            new_months,
            old_price: tx.price,
            new_price,
            reason: reason.to_string(),
            status: status.to_string(),
            requested_at: now_str,
            resolved_at,
            created_ts: now.timestamp(),
            origin_chat_id,
            origin_message_id,
        };

        self.coll_adjustments()
            .insert_one(doc! {
                "adjustment_id": &adj.adjustment_id,
                "transaction_id": &adj.transaction_id,
                "seller_id": &adj.seller_id,
                "seller_name": &adj.seller_name,
                "seller_telegram_id": adj.seller_telegram_id,
                "target_user_id": adj.target_user_id,
                "target_username": &adj.target_username,
                "plan": &adj.plan,
                "kind": &adj.kind,
                "old_months": adj.old_months,
                "new_months": adj.new_months,
                "old_price": adj.old_price,
                "new_price": adj.new_price,
                "reason": &adj.reason,
                "status": &adj.status,
                "requested_at": &adj.requested_at,
                "resolved_at": &adj.resolved_at,
                "created_ts": adj.created_ts,
                "origin_chat_id": adj.origin_chat_id,
                "origin_message_id": adj.origin_message_id,
            })
            .await?;

        Ok(adj)
    }

    pub async fn list_adjustments(&self, limit: i64) -> Result<Vec<SellerAdjustment>> {
        let opts = FindOptions::builder()
            .sort(doc! { "created_ts": -1 })
            .limit(limit.max(1))
            .build();
        let mut cursor = self.coll_adjustments().find(doc! {}).with_options(opts).await?;
        let mut out = Vec::new();
        while let Some(d) = cursor.try_next().await? {
            out.push(parse_adjustment_doc(&d));
        }
        Ok(out)
    }

    pub async fn resolve_adjustment(&self, adjustment_id: &str, approve: bool) -> Result<SellerAdjustment> {
        let Some(d) = self
            .coll_adjustments()
            .find_one(doc! { "adjustment_id": adjustment_id })
            .await?
        else {
            return Err(anyhow!("Adjustment {adjustment_id} tidak ditemukan"));
        };
        let mut adj = parse_adjustment_doc(&d);
        if adj.status != "Pending" {
            return Err(anyhow!("Adjustment {adjustment_id} sudah diproses ({})", adj.status));
        }
        let resolved_at = Utc::now()
            .with_timezone(&Jakarta)
            .format("%Y-%m-%d %H:%M:%S WIB")
            .to_string();
        let new_status = if approve { "Approved" } else { "Rejected" };

        if approve {
            if let Some(tx) = self.get_transaction(&adj.transaction_id).await? {
                if adj.kind == "cancel" {
                    let _ = self.set_transaction_status(&tx.transaction_id, "Cancelled").await;
                    let exp_target = tx.bot_id.filter(|&b| b > 0).unwrap_or(tx.target_user_id);
                    // Rollback target expiry / akses
                    if exp_target > 0 {
                        if let Some(prev_ts) = tx.prev_date_end_ts {
                            if let Some(dt) = Utc.timestamp_opt(prev_ts, 0).single() {
                                let _ = self.add_expired(exp_target, dt).await;
                            }
                        } else {
                            let _ = self.remove_expired(exp_target).await;
                        }
                    }
                    if !tx.had_akses_before && (tx.command == "fsub" || tx.command == "fsubpro") {
                        let _ = self.remove_akses(tx.target_user_id).await;
                    }
                } else {
                    let _ = self
                        .edit_transaction_months(&tx.transaction_id, adj.new_months)
                        .await;
                }
            }
        }

        self.coll_adjustments()
            .update_one(
                doc! { "adjustment_id": adjustment_id },
                doc! { "$set": { "status": new_status, "resolved_at": &resolved_at } },
            )
            .await?;
        adj.status = new_status.to_string();
        adj.resolved_at = resolved_at;
        Ok(adj)
    }

    // ==================== ANALYTICS & REPORTS ====================

    pub async fn get_sales_overview(&self) -> Result<SalesOverviewStats> {
        let sellers = self.list_sellers().await?;
        let txs = self.list_transactions(5000).await?;

        let now_wib = Utc::now().with_timezone(&Jakarta);
        let today_str = now_wib.format("%Y-%m-%d").to_string();
        let cur_year = now_wib.year();
        let cur_month = now_wib.month();

        let total_sellers = sellers.len() as i64;
        let active_sellers = sellers.iter().filter(|s| s.status == "Active").count() as i64;

        let mut total_tx = 0_i64;
        let mut total_rev = 0_i64;
        let mut today_rev = 0_i64;
        let mut month_rev = 0_i64;
        let mut month_tx = 0_i64;
        let mut fsub_sold = 0_i64;
        let mut fsubpro_sold = 0_i64;
        let mut fsub_rev = 0_i64;
        let mut fsubpro_rev = 0_i64;

        let mut daily_map: HashMap<String, (i64, i64)> = HashMap::new();
        let mut monthly_map: HashMap<u32, MonthlyPoint> = (1..=12)
            .map(|m| {
                (
                    m,
                    MonthlyPoint {
                        month: m,
                        label: month_label(m).to_string(),
                        revenue: 0,
                        transactions: 0,
                        failed: 0,
                        fsub_sold: 0,
                        fsubpro_sold: 0,
                    },
                )
            })
            .collect();
        let mut seller_agg: HashMap<i64, (String, String, String, i64, i64, i64, i64)> =
            HashMap::new();
        for s in &sellers {
            seller_agg.insert(
                s.telegram_user_id,
                (
                    s.seller_id.clone(),
                    s.name.clone(),
                    s.username.clone(),
                    0,
                    0,
                    0,
                    0,
                ),
            );
        }

        for tx in &txs {
            if tx.status != "Success" {
                if tx.year == cur_year {
                    if let Some(mp) = monthly_map.get_mut(&tx.month) {
                        mp.failed += 1;
                    }
                }
                continue;
            }
            total_tx += 1;
            total_rev += tx.price;
            if tx.date_wib == today_str {
                today_rev += tx.price;
            }
            if tx.year == cur_year && tx.month == cur_month {
                month_rev += tx.price;
                month_tx += 1;
            }
            if tx.plan == "fsubpro" {
                fsubpro_sold += 1;
                fsubpro_rev += tx.price;
            } else {
                fsub_sold += 1;
                fsub_rev += tx.price;
            }

            let d_ent = daily_map.entry(tx.date_wib.clone()).or_insert((0, 0));
            d_ent.0 += tx.price;
            d_ent.1 += 1;

            if tx.year == cur_year {
                if let Some(mp) = monthly_map.get_mut(&tx.month) {
                    mp.revenue += tx.price;
                    mp.transactions += 1;
                    if tx.plan == "fsubpro" {
                        mp.fsubpro_sold += 1;
                    } else {
                        mp.fsub_sold += 1;
                    }
                }
            }

            let s_ent = seller_agg.entry(tx.seller_telegram_id).or_insert((
                tx.seller_id.clone(),
                tx.seller_name.clone(),
                String::new(),
                0,
                0,
                0,
                0,
            ));
            s_ent.3 += 1;
            if tx.plan == "fsubpro" {
                s_ent.5 += 1;
            } else {
                s_ent.4 += 1;
            }
            s_ent.6 += tx.price;
        }

        // Last 14 days daily series
        let mut daily_series = Vec::with_capacity(14);
        for offset in (0..14).rev() {
            let d = (now_wib - Duration::days(offset))
                .format("%Y-%m-%d")
                .to_string();
            let (rev, cnt) = daily_map.get(&d).copied().unwrap_or((0, 0));
            daily_series.push(DailyRevenuePoint {
                date: d,
                revenue: rev,
                transactions: cnt,
            });
        }

        let mut monthly_series: Vec<MonthlyPoint> = monthly_map.into_values().collect();
        monthly_series.sort_by_key(|m| m.month);

        let mut perf: Vec<SellerRankingRow> = seller_agg
            .into_iter()
            .map(|(tg, (sid, sname, uname, cnt, fs, fp, rev))| SellerRankingRow {
                rank: 0,
                seller_id: sid,
                seller_name: sname,
                username: uname,
                telegram_user_id: tg,
                total_transactions: cnt,
                fsub_sold: fs,
                fsubpro_sold: fp,
                total_revenue: rev,
            })
            .collect();
        perf.sort_by(|a, b| b.total_revenue.cmp(&a.total_revenue));
        for (idx, row) in perf.iter_mut().enumerate() {
            row.rank = idx + 1;
        }

        let (top_name, top_id, top_rev) = perf
            .first()
            .map(|r| (r.seller_name.clone(), r.seller_id.clone(), r.total_revenue))
            .unwrap_or_else(|| ("-".to_string(), "-".to_string(), 0));

        Ok(SalesOverviewStats {
            total_sellers,
            active_sellers,
            total_transactions: total_tx,
            total_revenue: total_rev,
            today_revenue: today_rev,
            month_revenue: month_rev,
            month_transactions: month_tx,
            top_seller_name: top_name,
            top_seller_id: top_id,
            top_seller_revenue: top_rev,
            fsub_sold,
            fsubpro_sold,
            fsub_revenue: fsub_rev,
            fsubpro_revenue: fsubpro_rev,
            daily_series,
            monthly_series,
            seller_performance: perf,
        })
    }

    pub async fn get_monthly_sales_report(&self, year: i32, month: u32) -> Result<MonthlySalesReport> {
        let txs = self.list_transactions(5000).await?;
        let sellers = self.list_sellers().await?;
        let uname_map: HashMap<i64, String> = sellers
            .into_iter()
            .map(|s| (s.telegram_user_id, s.username))
            .collect();

        let mut yearly_map: HashMap<u32, MonthlyPoint> = (1..=12)
            .map(|m| {
                (
                    m,
                    MonthlyPoint {
                        month: m,
                        label: month_label(m).to_string(),
                        revenue: 0,
                        transactions: 0,
                        failed: 0,
                        fsub_sold: 0,
                        fsubpro_sold: 0,
                    },
                )
            })
            .collect();

        let (prev_y, prev_m) = if month <= 1 {
            (year - 1, 12)
        } else {
            (year, month - 1)
        };

        let mut cur_rev = 0_i64;
        let mut prev_rev = 0_i64;
        let mut yoy_rev = 0_i64;
        let mut ytd_rev = 0_i64;
        let mut total_success = 0_i64;
        let mut total_failed = 0_i64;
        let mut fsub_sold = 0_i64;
        let mut fsubpro_sold = 0_i64;
        let mut month_txs = Vec::new();
        let mut rank_map: HashMap<i64, SellerRankingRow> = HashMap::new();

        for tx in txs {
            if tx.year == year {
                if let Some(mp) = yearly_map.get_mut(&tx.month) {
                    if tx.status == "Success" {
                        mp.revenue += tx.price;
                        mp.transactions += 1;
                        if tx.plan == "fsubpro" {
                            mp.fsubpro_sold += 1;
                        } else {
                            mp.fsub_sold += 1;
                        }
                        if tx.month <= month {
                            ytd_rev += tx.price;
                        }
                    } else {
                        mp.failed += 1;
                    }
                }
            }
            if tx.year == prev_y && tx.month == prev_m && tx.status == "Success" {
                prev_rev += tx.price;
            }
            if tx.year == year - 1 && tx.month == month && tx.status == "Success" {
                yoy_rev += tx.price;
            }
            if tx.year == year && tx.month == month {
                if tx.status == "Success" {
                    cur_rev += tx.price;
                    total_success += 1;
                    if tx.plan == "fsubpro" {
                        fsubpro_sold += 1;
                    } else {
                        fsub_sold += 1;
                    }
                    let row = rank_map
                        .entry(tx.seller_telegram_id)
                        .or_insert_with(|| SellerRankingRow {
                            rank: 0,
                            seller_id: tx.seller_id.clone(),
                            seller_name: tx.seller_name.clone(),
                            username: uname_map
                                .get(&tx.seller_telegram_id)
                                .cloned()
                                .unwrap_or_default(),
                            telegram_user_id: tx.seller_telegram_id,
                            total_transactions: 0,
                            fsub_sold: 0,
                            fsubpro_sold: 0,
                            total_revenue: 0,
                        });
                    row.total_transactions += 1;
                    row.total_revenue += tx.price;
                    if tx.plan == "fsubpro" {
                        row.fsubpro_sold += 1;
                    } else {
                        row.fsub_sold += 1;
                    }
                } else {
                    total_failed += 1;
                }
                month_txs.push(tx);
            }
        }

        let mut yearly_series: Vec<MonthlyPoint> = yearly_map.into_values().collect();
        yearly_series.sort_by_key(|m| m.month);

        let mut ranking: Vec<SellerRankingRow> = rank_map.into_values().collect();
        ranking.sort_by(|a, b| b.total_revenue.cmp(&a.total_revenue));
        for (idx, r) in ranking.iter_mut().enumerate() {
            r.rank = idx + 1;
        }

        let highest_rev = yearly_series
            .iter()
            .max_by_key(|m| m.revenue)
            .cloned()
            .unwrap_or(MonthlyPoint {
                month: 1,
                label: "-".into(),
                revenue: 0,
                transactions: 0,
                failed: 0,
                fsub_sold: 0,
                fsubpro_sold: 0,
            });
        let highest_tx = yearly_series
            .iter()
            .max_by_key(|m| m.transactions)
            .cloned()
            .unwrap_or(highest_rev.clone());

        let pct = |cur: i64, prev: i64| -> f64 {
            if prev <= 0 {
                if cur > 0 { 100.0 } else { 0.0 }
            } else {
                (((cur - prev) as f64 / prev as f64) * 1000.0).round() / 10.0
            }
        };

        Ok(MonthlySalesReport {
            year,
            month,
            month_name: month_label(month).to_string(),
            total_revenue: cur_rev,
            total_success,
            total_failed,
            active_sellers_count: ranking.len() as i64,
            avg_transaction_value: if total_success > 0 {
                cur_rev / total_success
            } else {
                0
            },
            fsub_sold,
            fsubpro_sold,
            yearly_series,
            ranking,
            comparison: MonthlyComparison {
                current_month_revenue: cur_rev,
                prev_month_revenue: prev_rev,
                mom_growth_pct: pct(cur_rev, prev_rev),
                same_month_prev_year_revenue: yoy_rev,
                yoy_growth_pct: pct(cur_rev, yoy_rev),
                ytd_revenue: ytd_rev,
                highest_revenue_month: highest_rev.label,
                highest_revenue_amount: highest_rev.revenue,
                highest_tx_month: highest_tx.label,
                highest_tx_count: highest_tx.transactions,
            },
            transactions: month_txs,
        })
    }

    pub async fn get_seller_detail_by_tg_id(&self, seller_tg_id: i64) -> Result<Option<SellerDetailReport>> {
        let Some(seller) = self.get_seller_by_tg_id(seller_tg_id).await? else {
            return Ok(None);
        };
        self.build_seller_detail(seller).await.map(Some)
    }

    pub async fn get_seller_detail_by_id(&self, seller_id: &str) -> Result<Option<SellerDetailReport>> {
        let Some(seller) = self.get_seller_by_id(seller_id).await? else {
            return Ok(None);
        };
        self.build_seller_detail(seller).await.map(Some)
    }

    async fn build_seller_detail(&self, seller: SellerRecord) -> Result<SellerDetailReport> {
        let now_wib = Utc::now().with_timezone(&Jakarta);
        let today_str = now_wib.format("%Y-%m-%d").to_string();
        let cur_year = now_wib.year();
        let cur_month = now_wib.month();

        let mut tx_cursor = self
            .coll_transactions()
            .find(doc! { "seller_telegram_id": seller.telegram_user_id })
            .sort(doc! { "created_ts": -1 })
            .await?;
        let mut transactions = Vec::new();
        while let Some(d) = tx_cursor.try_next().await? {
            transactions.push(parse_tx_doc(&d));
        }
        self.enrich_transactions_buyer_and_bot(&mut transactions).await;

        let mut act_cursor = self
            .coll_activities()
            .find(doc! { "seller_telegram_id": seller.telegram_user_id })
            .sort(doc! { "created_ts": -1 })
            .limit(100)
            .await?;
        let mut activities = Vec::new();
        while let Some(d) = act_cursor.try_next().await? {
            activities.push(parse_activity_doc(&d));
        }

        let mut stl_cursor = self
            .coll_settlements()
            .find(doc! { "seller_telegram_id": seller.telegram_user_id })
            .sort(doc! { "created_ts": -1 })
            .limit(50)
            .await?;
        let mut settlements = Vec::new();
        while let Some(d) = stl_cursor.try_next().await? {
            settlements.push(parse_settlement_doc(&d));
        }
        let pending_settlement = settlements.iter().find(|s| s.status == "Pending").cloned();

        let mut success_count = 0_i64;
        let mut failed_count = 0_i64;
        let mut total_revenue = 0_i64;
        let mut fsub_sold = 0_i64;
        let mut fsubpro_sold = 0_i64;
        let mut today_revenue = 0_i64;
        let mut month_revenue = 0_i64;
        let mut month_transactions = 0_i64;
        let mut unpaid_tx_count = 0_i64;
        let mut unpaid_amount = 0_i64;
        let mut unpaid_dates: Vec<String> = Vec::new();

        let mut m_map: HashMap<u32, MonthlyPoint> = (1..=12)
            .map(|m| {
                (
                    m,
                    MonthlyPoint {
                        month: m,
                        label: month_label(m).to_string(),
                        revenue: 0,
                        transactions: 0,
                        failed: 0,
                        fsub_sold: 0,
                        fsubpro_sold: 0,
                    },
                )
            })
            .collect();

        for tx in &transactions {
            if tx.status == "Success" {
                success_count += 1;
                total_revenue += tx.price;
                if tx.plan == "fsubpro" {
                    fsubpro_sold += 1;
                } else {
                    fsub_sold += 1;
                }
                if tx.date_wib == today_str {
                    today_revenue += tx.price;
                }
                if tx.year == cur_year && tx.month == cur_month {
                    month_revenue += tx.price;
                    month_transactions += 1;
                }
                if tx.settlement_status == "Unpaid" {
                    unpaid_tx_count += 1;
                    unpaid_amount += tx.price;
                    unpaid_dates.push(tx.date_wib.clone());
                }
                if tx.year == cur_year {
                    if let Some(mp) = m_map.get_mut(&tx.month) {
                        mp.revenue += tx.price;
                        mp.transactions += 1;
                        if tx.plan == "fsubpro" {
                            mp.fsubpro_sold += 1;
                        } else {
                            mp.fsub_sold += 1;
                        }
                    }
                }
            } else {
                failed_count += 1;
            }
        }

        unpaid_dates.sort();
        let unpaid_period_start = unpaid_dates.first().cloned();
        let unpaid_period_end = unpaid_dates.last().cloned();

        let mut monthly_performance: Vec<MonthlyPoint> = m_map.into_values().collect();
        monthly_performance.sort_by_key(|m| m.month);

        Ok(SellerDetailReport {
            seller,
            success_count,
            failed_count,
            total_revenue,
            avg_transaction: if success_count > 0 {
                total_revenue / success_count
            } else {
                0
            },
            fsub_sold,
            fsubpro_sold,
            today_revenue,
            month_revenue,
            month_transactions,
            unpaid_period_start,
            unpaid_period_end,
            unpaid_tx_count,
            unpaid_amount,
            pending_settlement,
            settlements,
            monthly_performance,
            activities,
            transactions,
        })
    }

    pub async fn reset_all_sales_data(&self) -> Result<()> {
        self.coll_sellers().delete_many(doc! {}).await?;
        self.coll_activities().delete_many(doc! {}).await?;
        self.coll_transactions().delete_many(doc! {}).await?;
        self.coll_settlements().delete_many(doc! {}).await?;
        self.coll_adjustments().delete_many(doc! {}).await?;
        self.coll_counters().delete_many(doc! {}).await?;
        Ok(())
    }
}

fn parse_seller_doc(d: &Document) -> SellerRecord {
    SellerRecord {
        seller_id: d.get_str("seller_id").unwrap_or("").to_string(),
        telegram_user_id: get_i64_flex(d, "telegram_user_id").unwrap_or(0),
        username: d.get_str("username").unwrap_or("").to_string(),
        name: d.get_str("name").unwrap_or("Seller").to_string(),
        registered_at: d.get_str("registered_at").unwrap_or("-").to_string(),
        registered_ts: get_i64_flex(d, "registered_ts").unwrap_or(0),
        total_transactions: get_i64_flex(d, "total_transactions").unwrap_or(0),
        total_revenue: get_i64_flex(d, "total_revenue").unwrap_or(0),
        paid_amount: get_i64_flex(d, "paid_amount").unwrap_or(0),
        amount_due: get_i64_flex(d, "amount_due").unwrap_or(0),
        status: d.get_str("status").unwrap_or("Active").to_string(),
    }
}

fn parse_activity_doc(d: &Document) -> SellerActivity {
    SellerActivity {
        activity_id: d.get_str("activity_id").unwrap_or("").to_string(),
        seller_id: d.get_str("seller_id").unwrap_or("").to_string(),
        seller_name: d.get_str("seller_name").unwrap_or("").to_string(),
        seller_telegram_id: get_i64_flex(d, "seller_telegram_id").unwrap_or(0),
        command: d.get_str("command").unwrap_or("").to_string(),
        target_user_id: get_i64_flex(d, "target_user_id").unwrap_or(0),
        target_username: d.get_str("target_username").unwrap_or("").to_string(),
        target_name: d.get_str("target_name").unwrap_or("").to_string(),
        plan: d.get_str("plan").unwrap_or("fsub").to_string(),
        months: get_i64_flex(d, "months").unwrap_or(1),
        date_wib: d.get_str("date_wib").unwrap_or("").to_string(),
        time_wib: d.get_str("time_wib").unwrap_or("").to_string(),
        created_ts: get_i64_flex(d, "created_ts").unwrap_or(0),
        status: d.get_str("status").unwrap_or("Success").to_string(),
        note: d.get_str("note").unwrap_or("").to_string(),
    }
}

fn parse_tx_doc(d: &Document) -> SellerTransaction {
    SellerTransaction {
        transaction_id: d.get_str("transaction_id").unwrap_or("").to_string(),
        source_key: d.get_str("source_key").unwrap_or("").to_string(),
        seller_id: d.get_str("seller_id").unwrap_or("").to_string(),
        seller_name: d.get_str("seller_name").unwrap_or("").to_string(),
        seller_telegram_id: get_i64_flex(d, "seller_telegram_id").unwrap_or(0),
        target_user_id: get_i64_flex(d, "target_user_id").unwrap_or(0),
        bot_id: get_i64_flex(d, "bot_id").filter(|&b| b > 0),
        target_username: d.get_str("target_username").unwrap_or("").to_string(),
        target_name: d.get_str("target_name").unwrap_or("").to_string(),
        plan: d.get_str("plan").unwrap_or("fsub").to_string(),
        command: d.get_str("command").unwrap_or("fsub").to_string(),
        months: get_i64_flex(d, "months").unwrap_or(1),
        unit_price: get_i64_flex(d, "unit_price").unwrap_or(0),
        price: get_i64_flex(d, "price").unwrap_or(0),
        date_wib: d.get_str("date_wib").unwrap_or("").to_string(),
        time_wib: d.get_str("time_wib").unwrap_or("").to_string(),
        year: get_i64_flex(d, "year").unwrap_or(2026) as i32,
        month: get_i64_flex(d, "month").unwrap_or(1).clamp(1, 12) as u32,
        created_ts: get_i64_flex(d, "created_ts").unwrap_or(0),
        status: d.get_str("status").unwrap_or("Success").to_string(),
        settlement_id: d.get_str("settlement_id").unwrap_or("").to_string(),
        settlement_status: d.get_str("settlement_status").unwrap_or("Unpaid").to_string(),
        prev_date_end_ts: get_i64_flex(d, "prev_date_end_ts"),
        had_akses_before: d.get_bool("had_akses_before").unwrap_or(false),
    }
}

fn parse_settlement_doc(d: &Document) -> SellerSettlement {
    let tx_ids = d
        .get_array("tx_ids")
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    SellerSettlement {
        settlement_id: d.get_str("settlement_id").unwrap_or("").to_string(),
        seller_id: d.get_str("seller_id").unwrap_or("").to_string(),
        seller_name: d.get_str("seller_name").unwrap_or("").to_string(),
        seller_telegram_id: get_i64_flex(d, "seller_telegram_id").unwrap_or(0),
        period_start: d.get_str("period_start").unwrap_or("").to_string(),
        period_end: d.get_str("period_end").unwrap_or("").to_string(),
        tx_count: get_i64_flex(d, "tx_count").unwrap_or(0),
        tx_ids,
        amount: get_i64_flex(d, "amount").unwrap_or(0),
        status: d.get_str("status").unwrap_or("Pending").to_string(),
        requested_at: d.get_str("requested_at").unwrap_or("").to_string(),
        confirmed_at: d.get_str("confirmed_at").unwrap_or("").to_string(),
        created_ts: get_i64_flex(d, "created_ts").unwrap_or(0),
    }
}

fn parse_adjustment_doc(d: &Document) -> SellerAdjustment {
    SellerAdjustment {
        adjustment_id: d.get_str("adjustment_id").unwrap_or("").to_string(),
        transaction_id: d.get_str("transaction_id").unwrap_or("").to_string(),
        seller_id: d.get_str("seller_id").unwrap_or("").to_string(),
        seller_name: d.get_str("seller_name").unwrap_or("").to_string(),
        seller_telegram_id: get_i64_flex(d, "seller_telegram_id").unwrap_or(0),
        target_user_id: get_i64_flex(d, "target_user_id").unwrap_or(0),
        target_username: d.get_str("target_username").unwrap_or("").to_string(),
        plan: d.get_str("plan").unwrap_or("fsub").to_string(),
        kind: d.get_str("kind").unwrap_or("cancel").to_string(),
        old_months: get_i64_flex(d, "old_months").unwrap_or(1),
        new_months: get_i64_flex(d, "new_months").unwrap_or(0),
        old_price: get_i64_flex(d, "old_price").unwrap_or(0),
        new_price: get_i64_flex(d, "new_price").unwrap_or(0),
        reason: d.get_str("reason").unwrap_or("").to_string(),
        status: d.get_str("status").unwrap_or("Pending").to_string(),
        requested_at: d.get_str("requested_at").unwrap_or("").to_string(),
        resolved_at: d.get_str("resolved_at").unwrap_or("").to_string(),
        created_ts: get_i64_flex(d, "created_ts").unwrap_or(0),
        origin_chat_id: get_i64_flex(d, "origin_chat_id").unwrap_or(0),
        origin_message_id: get_i64_flex(d, "origin_message_id").unwrap_or(0),
    }
}
