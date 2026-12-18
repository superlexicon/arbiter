use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};
use arbiter_protocol::*;
use serde::{Deserialize, Serialize};

static NEXT_ENGINE_ORDER_ID: AtomicU64 = AtomicU64::new(100_000);
static NEXT_GROUP_SEQ: AtomicU64 = AtomicU64::new(1);

pub fn next_engine_order_id() -> u64 {
    NEXT_ENGINE_ORDER_ID.fetch_add(1, Ordering::Relaxed)
}

#[derive(Debug, Clone)]
pub struct StrategyRiskLimits {
    pub max_order_notional_usd: f64,
    pub max_position_notional_usd: f64,
    pub max_daily_drawdown_usd: f64,
    pub max_orders_per_sec: u32,
    pub max_quote_age_ms: u64,
}

impl Default for StrategyRiskLimits {
    fn default() -> Self {
        Self {
            max_order_notional_usd: 50_000.0,
            max_position_notional_usd: 150_000.0,
            max_daily_drawdown_usd: 5_000.0,
            max_orders_per_sec: 25,
            max_quote_age_ms: 5_000,
        }
    }
}

const MAX_PERIOD_RETURNS_WINDOW: usize = 20_000;
const MAX_RETAINED_CLOSED_TRADES: usize = 500;
const EQUITY_CURVE_COMPACT_TRIGGER: usize = 400;
const BUCKET_MIN_ADVANCE_MS: u64 = 5_000;

fn default_alloc_cap() -> f64 {
    100_000.0
}
fn default_stride_one() -> u64 {
    1
}
fn round2(v: f64) -> f64 {
    if v.is_finite() {
        (v * 100.0).round() / 100.0
    } else {
        0.0
    }
}
fn round3(v: f64) -> f64 {
    if v.is_finite() {
        (v * 1_000.0).round() / 1_000.0
    } else {
        0.0
    }
}
fn round4(v: f64) -> f64 {
    if v.is_finite() {
        (v * 10_000.0).round() / 10_000.0
    } else {
        0.0
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyAccountLedger {
    #[serde(default = "default_alloc_cap")]
    pub allocated_capital_usd: f64,
    #[serde(default)]
    pub subscribed_contracts: Vec<u32>,
    #[serde(default)]
    pub model_id: String,
    #[serde(default)]
    pub model_version: String,
    #[serde(default)]
    pub model_sha256: String,
    pub positions_by_contract: HashMap<u32, f64>,
    pub cost_basis_by_contract: HashMap<u32, f64>,
    #[serde(default)]
    pub open_entry_ts_by_contract: HashMap<u32, u64>,
    #[serde(default)]
    pub open_entry_fee_by_contract: HashMap<u32, f64>,
    #[serde(default)]
    pub benchmark_anchor_prices: HashMap<u32, f64>,
    pub realized_gross_pnl_usd: f64,
    #[serde(default)]
    pub realized_closed_fees_usd: f64,
    pub total_fees_usd: f64,
    #[serde(default)]
    pub total_ticket_commissions_usd: f64,
    #[serde(default)]
    pub total_traded_notional_usd: f64,
    #[serde(default)]
    pub peak_deployed_notional_usd: f64,
    pub peak_net_pnl_usd: f64,
    #[serde(default = "default_alloc_cap")]
    pub high_water_mark_equity_usd: f64,
    #[serde(default)]
    pub max_drawdown_usd: f64,
    #[serde(default)]
    pub max_drawdown_pct: f64,
    pub killed_by_drawdown: bool,
    pub filled_orders: u64,
    pub rejected_orders: u64,
    #[serde(default)]
    pub atomic_groups_executed: u64,
    #[serde(default)]
    pub closed_round_trips: u64,
    #[serde(default)]
    pub winning_trades: u64,
    #[serde(default)]
    pub losing_trades: u64,
    #[serde(default)]
    pub gross_win_pnl_usd: f64,
    #[serde(default)]
    pub gross_loss_pnl_usd: f64,
    #[serde(default)]
    pub sum_trade_net_pnl_usd: f64,
    #[serde(default)]
    pub sum_trade_net_bps: f64,
    #[serde(default)]
    pub sum_hold_duration_ms: u64,
    #[serde(default)]
    pub inception_ts_ms: u64,
    #[serde(default)]
    pub last_update_ts_ms: u64,
    #[serde(default)]
    pub current_bucket_ts_ms: u64,
    #[serde(default = "default_alloc_cap")]
    pub last_committed_equity_usd: f64,
    #[serde(default)]
    pub active_buckets_total: u64,
    #[serde(default)]
    pub active_buckets_in_position: u64,
    #[serde(default)]
    pub period_returns: VecDeque<f64>,
    #[serde(default)]
    pub closed_trades: VecDeque<ClosedRoundTripTrade>,
    #[serde(default)]
    pub equity_curve: Vec<EquityCurvePointSnapshot>,
    #[serde(default = "default_stride_one")]
    pub curve_stride: u64,
    #[serde(default)]
    pub curve_obs_counter: u64,
    #[serde(default)]
    pub custom_telemetry: BTreeMap<String, f64>,
    #[serde(skip)]
    pub order_timestamps_ms: VecDeque<u64>,
}

impl Default for StrategyAccountLedger {
    fn default() -> Self {
        Self::with_allocated_capital(100_000.0)
    }
}

impl StrategyAccountLedger {
    pub fn with_allocated_capital(capital_usd: f64) -> Self {
        let cap = if capital_usd.is_finite() && capital_usd > 0.0 {
            capital_usd
        } else {
            100_000.0
        };
        Self {
            allocated_capital_usd: cap,
            subscribed_contracts: Vec::new(),
            model_id: String::new(),
            model_version: String::new(),
            model_sha256: String::new(),
            positions_by_contract: HashMap::new(),
            cost_basis_by_contract: HashMap::new(),
            open_entry_ts_by_contract: HashMap::new(),
            open_entry_fee_by_contract: HashMap::new(),
            benchmark_anchor_prices: HashMap::new(),
            realized_gross_pnl_usd: 0.0,
            realized_closed_fees_usd: 0.0,
            total_fees_usd: 0.0,
            total_ticket_commissions_usd: 0.0,
            total_traded_notional_usd: 0.0,
            peak_deployed_notional_usd: 0.0,
            peak_net_pnl_usd: 0.0,
            high_water_mark_equity_usd: cap,
            max_drawdown_usd: 0.0,
            max_drawdown_pct: 0.0,
            killed_by_drawdown: false,
            filled_orders: 0,
            rejected_orders: 0,
            atomic_groups_executed: 0,
            closed_round_trips: 0,
            winning_trades: 0,
            losing_trades: 0,
            gross_win_pnl_usd: 0.0,
            gross_loss_pnl_usd: 0.0,
            sum_trade_net_pnl_usd: 0.0,
            sum_trade_net_bps: 0.0,
            sum_hold_duration_ms: 0,
            inception_ts_ms: 0,
            last_update_ts_ms: 0,
            current_bucket_ts_ms: 0,
            last_committed_equity_usd: cap,
            active_buckets_total: 0,
            active_buckets_in_position: 0,
            period_returns: VecDeque::new(),
            closed_trades: VecDeque::new(),
            equity_curve: Vec::new(),
            curve_stride: 1,
            curve_obs_counter: 0,
            custom_telemetry: BTreeMap::new(),
            order_timestamps_ms: VecDeque::new(),
        }
    }

    pub fn set_allocated_capital(&mut self, capital_usd: f64) {
        if !capital_usd.is_finite() || capital_usd <= 0.0 {
            return;
        }
        if self.filled_orders == 0 && self.active_buckets_total == 0 {
            self.allocated_capital_usd = capital_usd;
            self.high_water_mark_equity_usd = capital_usd;
            self.last_committed_equity_usd = capital_usd;
        } else if (self.allocated_capital_usd - capital_usd).abs() > 1e-6 {
            let delta = capital_usd - self.allocated_capital_usd;
            self.allocated_capital_usd = capital_usd;
            self.high_water_mark_equity_usd = (self.high_water_mark_equity_usd + delta).max(capital_usd);
            self.last_committed_equity_usd = (self.last_committed_equity_usd + delta).max(1.0);
        }
    }

    /// Resets live forward accounting strictly to `$0.00` PnL at `anchor_ts_ms` (e.g. right after historical Shadow warmup).
    pub fn anchor_forward_inception(&mut self, anchor_ts_ms: u64, books: &HashMap<u32, OrderBookSnapshot>, contracts: &HashMap<u32, ContractSpec>) {
        let cap = self.allocated_capital_usd.max(1_000.0);
        self.positions_by_contract.clear();
        self.cost_basis_by_contract.clear();
        self.open_entry_ts_by_contract.clear();
        self.open_entry_fee_by_contract.clear();
        self.benchmark_anchor_prices.clear();
        for cid in self.benchmark_contract_ids(contracts) {
            if let Some(mid) = books.get(&cid).and_then(|b| b.mid_price()) {
                if mid > 0.0 {
                    self.benchmark_anchor_prices.insert(cid, mid);
                }
            }
        }
        self.realized_gross_pnl_usd = 0.0;
        self.realized_closed_fees_usd = 0.0;
        self.total_fees_usd = 0.0;
        self.total_ticket_commissions_usd = 0.0;
        self.total_traded_notional_usd = 0.0;
        self.peak_deployed_notional_usd = 0.0;
        self.peak_net_pnl_usd = 0.0;
        self.high_water_mark_equity_usd = cap;
        self.max_drawdown_usd = 0.0;
        self.max_drawdown_pct = 0.0;
        self.killed_by_drawdown = false;
        self.filled_orders = 0;
        self.rejected_orders = 0;
        self.atomic_groups_executed = 0;
        self.closed_round_trips = 0;
        self.winning_trades = 0;
        self.losing_trades = 0;
        self.gross_win_pnl_usd = 0.0;
        self.gross_loss_pnl_usd = 0.0;
        self.sum_trade_net_pnl_usd = 0.0;
        self.sum_trade_net_bps = 0.0;
        self.sum_hold_duration_ms = 0;
        self.inception_ts_ms = anchor_ts_ms;
        self.last_update_ts_ms = anchor_ts_ms;
        self.current_bucket_ts_ms = anchor_ts_ms;
        self.last_committed_equity_usd = cap;
        self.active_buckets_total = 0;
        self.active_buckets_in_position = 0;
        self.period_returns.clear();
        self.closed_trades.clear();
        self.equity_curve.clear();
        self.curve_stride = 1;
        self.curve_obs_counter = 0;
        self.order_timestamps_ms.clear();
    }

    pub fn benchmark_contract_ids(&self, contracts: &HashMap<u32, ContractSpec>) -> Vec<u32> {
        let base: Vec<u32> = if !self.subscribed_contracts.is_empty() {
            self.subscribed_contracts.clone()
        } else {
            let mut k: Vec<u32> = contracts.keys().copied().collect();
            k.sort();
            k
        };
        let non_options: Vec<u32> = base
            .iter()
            .copied()
            .filter(|cid| {
                contracts
                    .get(cid)
                    .map(|c| !matches!(c.sec_type, SecurityType::Option))
                    .unwrap_or(true)
            })
            .collect();
        if non_options.is_empty() {
            base
        } else {
            non_options
        }
    }

    pub fn buy_and_hold_pnl_usd(&self, books: &HashMap<u32, OrderBookSnapshot>, contracts: &HashMap<u32, ContractSpec>) -> f64 {
        let bench_cids = self.benchmark_contract_ids(contracts);
        if bench_cids.is_empty() || self.benchmark_anchor_prices.is_empty() {
            return 0.0;
        }
        let sleeve_cap = self.allocated_capital_usd / (bench_cids.len() as f64);
        let mut total_bh_pnl = 0.0;
        for cid in bench_cids {
            let Some(&anchor_px) = self.benchmark_anchor_prices.get(&cid) else {
                continue;
            };
            if anchor_px <= 0.0 {
                continue;
            }
            let mult = contracts.get(&cid).map(|c| c.multiplier).unwrap_or(1.0).max(1e-9);
            let fee_rate = contracts
                .get(&cid)
                .map(|c| c.taker_fee_bps / 10_000.0)
                .unwrap_or(0.0)
                .clamp(0.0, 0.05);
            let cur_mid = books.get(&cid).and_then(|b| b.mid_price()).unwrap_or(anchor_px);
            let units = (sleeve_cap * (1.0 - fee_rate)) / (anchor_px * mult);
            total_bh_pnl += units * cur_mid * mult - sleeve_cap;
        }
        total_bh_pnl
    }

    pub fn exposures_usd(&self, books: &HashMap<u32, OrderBookSnapshot>, contracts: &HashMap<u32, ContractSpec>) -> (f64, f64) {
        let mut gross = 0.0;
        let mut net = 0.0;
        for (cid, &pos) in &self.positions_by_contract {
            if pos.abs() < 1e-10 {
                continue;
            }
            let mult = contracts.get(cid).map(|c| c.multiplier).unwrap_or(1.0);
            let px = books
                .get(cid)
                .and_then(|b| b.mid_price())
                .or_else(|| self.cost_basis_by_contract.get(cid).copied())
                .unwrap_or(0.0);
            let signed_notional = pos * px * mult;
            gross += signed_notional.abs();
            net += signed_notional;
        }
        (gross, net)
    }

    pub fn has_open_inventory(&self) -> bool {
        self.positions_by_contract.values().any(|&q| q.abs() > 1e-10)
    }

    pub fn unrealized_pnl_usd(&self, books: &HashMap<u32, OrderBookSnapshot>, contracts: &HashMap<u32, ContractSpec>) -> f64 {
        let mut unreal = 0.0;
        for (cid, &pos) in &self.positions_by_contract {
            if pos.abs() < 1e-10 {
                continue;
            }
            let mult = contracts.get(cid).map(|c| c.multiplier).unwrap_or(1.0);
            if let Some(mid) = books.get(cid).and_then(|b| b.mid_price()) {
                let avg_entry = self.cost_basis_by_contract.get(cid).copied().unwrap_or(mid);
                unreal += pos * (mid - avg_entry) * mult;
            }
        }
        unreal
    }

    pub fn running_net_pnl_usd(&self, books: &HashMap<u32, OrderBookSnapshot>, contracts: &HashMap<u32, ContractSpec>) -> f64 {
        self.realized_gross_pnl_usd + self.unrealized_pnl_usd(books, contracts) - self.total_fees_usd
    }

    pub fn current_equity_usd(&self, books: &HashMap<u32, OrderBookSnapshot>, contracts: &HashMap<u32, ContractSpec>) -> f64 {
        self.allocated_capital_usd + self.running_net_pnl_usd(books, contracts)
    }

    pub fn refresh_drawdown_and_exposure(
        &mut self,
        books: &HashMap<u32, OrderBookSnapshot>,
        contracts: &HashMap<u32, ContractSpec>,
    ) -> f64 {
        let net_now = self.running_net_pnl_usd(books, contracts);
        if net_now > self.peak_net_pnl_usd {
            self.peak_net_pnl_usd = net_now;
        }
        let eq_now = self.allocated_capital_usd + net_now;
        if eq_now > self.high_water_mark_equity_usd {
            self.high_water_mark_equity_usd = eq_now;
        }
        let dd_usd = (self.high_water_mark_equity_usd - eq_now).max(0.0);
        let dd_pct = if self.high_water_mark_equity_usd > 1e-8 {
            (dd_usd / self.high_water_mark_equity_usd) * 100.0
        } else {
            0.0
        };
        if dd_usd > self.max_drawdown_usd {
            self.max_drawdown_usd = dd_usd;
        }
        if dd_pct > self.max_drawdown_pct {
            self.max_drawdown_pct = dd_pct;
        }
        let (gross_exp, _) = self.exposures_usd(books, contracts);
        if gross_exp > self.peak_deployed_notional_usd {
            self.peak_deployed_notional_usd = gross_exp;
        }
        net_now
    }

    /// Commits the completed time bucket (`self.current_bucket_ts_ms`) into periodic returns,
    /// time-in-market counters, and the streaming-decimated MTM equity curve.
    pub fn finalize_bucket(
        &mut self,
        bucket_ts_ms: u64,
        books: &HashMap<u32, OrderBookSnapshot>,
        contracts: &HashMap<u32, ContractSpec>,
    ) {
        let net_pnl = self.refresh_drawdown_and_exposure(books, contracts);
        let eq_now = (self.allocated_capital_usd + net_pnl).max(1.0);
        let prev_eq = self.last_committed_equity_usd.max(1.0);
        let step_ret = (eq_now - prev_eq) / prev_eq;

        if self.period_returns.len() >= MAX_PERIOD_RETURNS_WINDOW {
            self.period_returns.pop_front();
        }
        self.period_returns.push_back(step_ret);
        self.last_committed_equity_usd = eq_now;

        self.active_buckets_total += 1;
        if self.has_open_inventory() {
            self.active_buckets_in_position += 1;
        }

        self.curve_obs_counter += 1;
        let stride = self.curve_stride.max(1);
        if self.equity_curve.is_empty() || self.curve_obs_counter % stride == 0 {
            let (gross_exp, _) = self.exposures_usd(books, contracts);
            let dd_pct = if self.high_water_mark_equity_usd > 1e-8 {
                ((self.high_water_mark_equity_usd - eq_now).max(0.0) / self.high_water_mark_equity_usd) * 100.0
            } else {
                0.0
            };
            let bh_pnl = self.buy_and_hold_pnl_usd(books, contracts);
            self.equity_curve.push(EquityCurvePointSnapshot {
                sample_index: self.curve_obs_counter,
                ts_ms: bucket_ts_ms,
                net_equity_usd: round2(eq_now),
                running_net_pnl_usd: round2(net_pnl),
                buy_and_hold_pnl_usd: round2(bh_pnl),
                drawdown_pct: round3(dd_pct),
                gross_exposure_usd: round2(gross_exp),
                exposure_alloc_pct: round2((gross_exp / eq_now) * 100.0),
            });

            if self.equity_curve.len() >= EQUITY_CURVE_COMPACT_TRIGGER {
                let mut compacted = Vec::with_capacity(EQUITY_CURVE_COMPACT_TRIGGER / 2 + 2);
                let last_idx = self.equity_curve.len() - 1;
                for (i, pt) in self.equity_curve.iter().enumerate() {
                    if i == 0 || i == last_idx || i % 2 == 0 {
                        compacted.push(pt.clone());
                    }
                }
                self.equity_curve = compacted;
                self.curve_stride = stride.saturating_mul(2);
            }
        }
    }

    pub fn apply_fill(
        &mut self,
        contract_id: u32,
        side: Side,
        fill_qty: f64,
        fill_price: f64,
        fee_usd: f64,
        multiplier: f64,
    ) {
        self.apply_fill_with_context(contract_id, "", side, fill_qty, fill_price, fee_usd, 0.0, multiplier, 0, None);
    }

    #[allow(clippy::too_many_arguments)]
    pub fn apply_fill_with_context(
        &mut self,
        contract_id: u32,
        symbol: &str,
        side: Side,
        fill_qty: f64,
        fill_price: f64,
        fee_usd: f64,
        ticket_comm_usd: f64,
        multiplier: f64,
        ts_ms: u64,
        mtm_unrealized_after_hint: Option<f64>,
    ) {
        if fill_qty <= 0.0 || !fill_qty.is_finite() {
            return;
        }
        if self.inception_ts_ms == 0 && ts_ms > 0 {
            self.inception_ts_ms = ts_ms;
        }
        if ts_ms > self.last_update_ts_ms {
            self.last_update_ts_ms = ts_ms;
        }

        self.total_fees_usd += fee_usd;
        self.total_ticket_commissions_usd += ticket_comm_usd;
        self.total_traded_notional_usd += fill_qty * fill_price * multiplier;
        self.filled_orders += 1;

        let signed_fill = match side {
            Side::Buy => fill_qty,
            Side::Sell => -fill_qty,
        };
        let prev_pos = self.positions_by_contract.get(&contract_id).copied().unwrap_or(0.0);
        let prev_avg = self.cost_basis_by_contract.get(&contract_id).copied().unwrap_or(fill_price);

        if prev_pos.abs() < 1e-12 || (prev_pos > 0.0 && signed_fill > 0.0) || (prev_pos < 0.0 && signed_fill < 0.0) {
            let new_pos = prev_pos + signed_fill;
            let new_avg = if new_pos.abs() > 1e-12 {
                (prev_pos.abs() * prev_avg + fill_qty * fill_price) / new_pos.abs()
            } else {
                0.0
            };
            if prev_pos.abs() < 1e-12 && ts_ms > 0 {
                self.open_entry_ts_by_contract.insert(contract_id, ts_ms);
            }
            *self.open_entry_fee_by_contract.entry(contract_id).or_insert(0.0) += fee_usd;
            self.positions_by_contract.insert(contract_id, new_pos);
            self.cost_basis_by_contract.insert(contract_id, new_avg);
        } else {
            // Closing or flipping existing position
            let prev_abs = prev_pos.abs();
            let closed_qty = prev_abs.min(fill_qty);
            let close_fraction_of_open = (closed_qty / prev_abs).clamp(0.0, 1.0);
            let close_fraction_of_fill = (closed_qty / fill_qty).clamp(0.0, 1.0);

            let stored_entry_fee = self.open_entry_fee_by_contract.get(&contract_id).copied().unwrap_or(0.0);
            let entry_fee_share = stored_entry_fee * close_fraction_of_open;
            let remaining_open_fee = (stored_entry_fee - entry_fee_share).max(0.0);
            let exit_fee_share = fee_usd * close_fraction_of_fill;
            let flip_open_fee_share = (fee_usd - exit_fee_share).max(0.0);

            let pnl_per_unit = if prev_pos > 0.0 {
                fill_price - prev_avg
            } else {
                prev_avg - fill_price
            };
            let trade_gross_pnl = closed_qty * pnl_per_unit * multiplier;
            let trade_fees = entry_fee_share + exit_fee_share;
            let trade_net_pnl = trade_gross_pnl - trade_fees;
            self.realized_gross_pnl_usd += trade_gross_pnl;
            self.realized_closed_fees_usd += trade_fees;

            let entry_ts = self
                .open_entry_ts_by_contract
                .get(&contract_id)
                .copied()
                .unwrap_or(ts_ms);
            let hold_ms = ts_ms.saturating_sub(entry_ts);
            let entry_notional = (closed_qty * prev_avg * multiplier).max(1e-8);
            let net_bps = (trade_net_pnl / entry_notional) * 10_000.0;

            let new_pos = prev_pos + signed_fill;
            self.positions_by_contract.insert(contract_id, new_pos);
            if new_pos.abs() < 1e-12 {
                self.cost_basis_by_contract.insert(contract_id, 0.0);
                self.open_entry_fee_by_contract.insert(contract_id, 0.0);
                self.open_entry_ts_by_contract.remove(&contract_id);
            } else if new_pos.signum() != prev_pos.signum() {
                // Flipped side: remainder opens at current fill_price with remaining share of this fill's fee
                self.cost_basis_by_contract.insert(contract_id, fill_price);
                self.open_entry_fee_by_contract.insert(contract_id, flip_open_fee_share);
                if ts_ms > 0 {
                    self.open_entry_ts_by_contract.insert(contract_id, ts_ms);
                }
            } else {
                // Partial close of existing position
                self.open_entry_fee_by_contract.insert(contract_id, remaining_open_fee);
            }

            self.closed_round_trips += 1;
            if trade_net_pnl > 0.0 {
                self.winning_trades += 1;
                self.gross_win_pnl_usd += trade_net_pnl;
            } else {
                self.losing_trades += 1;
                self.gross_loss_pnl_usd += trade_net_pnl.abs();
            }
            self.sum_trade_net_pnl_usd += trade_net_pnl;
            self.sum_trade_net_bps += net_bps;
            self.sum_hold_duration_ms = self.sum_hold_duration_ms.saturating_add(hold_ms);

            let eq_after = self.allocated_capital_usd
                + self.realized_gross_pnl_usd
                + mtm_unrealized_after_hint.unwrap_or(0.0)
                - self.total_fees_usd;
            let rec = ClosedRoundTripTrade {
                trade_id: self.closed_round_trips,
                contract_id,
                symbol: if symbol.is_empty() {
                    format!("CID_{contract_id}")
                } else {
                    symbol.to_string()
                },
                side: if prev_pos > 0.0 {
                    "LONG".to_string()
                } else {
                    "SHORT".to_string()
                },
                entry_ts_ms: entry_ts,
                exit_ts_ms: ts_ms,
                hold_duration_ms: hold_ms,
                qty: round4(closed_qty),
                entry_avg_price: round4(prev_avg),
                exit_avg_price: round4(fill_price),
                gross_pnl_usd: round2(trade_gross_pnl),
                fees_usd: round2(trade_fees),
                net_pnl_usd: round2(trade_net_pnl),
                net_return_bps: round2(net_bps),
                equity_after_usd: round2(eq_after),
            };
            if self.closed_trades.len() >= MAX_RETAINED_CLOSED_TRADES {
                self.closed_trades.pop_front();
            }
            self.closed_trades.push_back(rec);
        }
    }

    pub fn build_investment_report(
        &self,
        strategy_id: &str,
        mode: ExecutionMode,
        books: &HashMap<u32, OrderBookSnapshot>,
        contracts: &HashMap<u32, ContractSpec>,
        now_ts_ms: u64,
    ) -> StrategyInvestmentReport {
        let alloc_cap = self.allocated_capital_usd.max(1.0);
        let unreal_gross = self.unrealized_pnl_usd(books, contracts);
        let open_entry_fees: f64 = self.open_entry_fee_by_contract.values().sum();
        let unreal_net = unreal_gross - open_entry_fees;
        let realized_net = self.realized_gross_pnl_usd - self.realized_closed_fees_usd;
        let running_gross = self.realized_gross_pnl_usd + unreal_gross;
        let running_net = self.realized_gross_pnl_usd + unreal_gross - self.total_fees_usd;
        let eq_now = alloc_cap + running_net;
        let hwm_eq = self.high_water_mark_equity_usd.max(eq_now);

        let cur_dd_usd = (hwm_eq - eq_now).max(0.0);
        let cur_dd_pct = if hwm_eq > 1e-8 {
            (cur_dd_usd / hwm_eq) * 100.0
        } else {
            0.0
        };
        let max_dd_usd = self.max_drawdown_usd.max(cur_dd_usd);
        let max_dd_pct = self.max_drawdown_pct.max(cur_dd_pct);

        let bh_pnl = self.buy_and_hold_pnl_usd(books, contracts);
        let bh_ret_pct = (bh_pnl / alloc_cap) * 100.0;
        let net_ret_pct = (running_net / alloc_cap) * 100.0;
        let alpha_usd = running_net - bh_pnl;
        let alpha_pct = net_ret_pct - bh_ret_pct;

        // Include any unfinalized live bucket return when computing Sharpe / Sortino
        let mut all_rets: Vec<f64> = self.period_returns.iter().copied().collect();
        if self.current_bucket_ts_ms > 0 {
            let prev_eq = self.last_committed_equity_usd.max(1.0);
            let live_ret = (eq_now - prev_eq) / prev_eq;
            if live_ret.abs() > 1e-15 || all_rets.is_empty() {
                all_rets.push(live_ret);
            }
        }

        let last_ts = self.last_update_ts_ms.max(now_ts_ms);
        let elapsed_ms = if self.inception_ts_ms > 0 && last_ts > self.inception_ts_ms {
            last_ts - self.inception_ts_ms
        } else {
            0
        };
        let year_ms = 365.25 * 86_400_000.0;
        let effective_bars_per_year = if elapsed_ms >= 60_000 && all_rets.len() >= 5 {
            ((all_rets.len() as f64) * (year_ms / (elapsed_ms as f64))).clamp(12.0, 252.0 * 23_400.0)
        } else {
            252.0 * 78.0
        };

        let (sharpe, sortino) = if all_rets.len() >= 5 {
            let n = all_rets.len() as f64;
            let mean_r = all_rets.iter().sum::<f64>() / n;
            let var_r = all_rets.iter().map(|r| (r - mean_r).powi(2)).sum::<f64>() / n;
            let sd_r = var_r.sqrt();
            let sh = if sd_r > 1e-12 {
                (mean_r / sd_r) * effective_bars_per_year.sqrt()
            } else {
                0.0
            };
            let down_var = all_rets
                .iter()
                .map(|&r| if r < 0.0 { r * r } else { 0.0 })
                .sum::<f64>()
                / n;
            let down_sd = down_var.sqrt();
            let so = if down_sd > 1e-12 {
                (mean_r / down_sd) * effective_bars_per_year.sqrt()
            } else if mean_r > 0.0 && sh > 0.0 {
                (sh * 1.5).min(99.99)
            } else {
                0.0
            };
            (sh.clamp(-99.99, 99.99), so.clamp(-99.99, 99.99))
        } else {
            (0.0, 0.0)
        };

        let calmar = if max_dd_pct > 1e-4 && elapsed_ms >= 60_000 {
            let elapsed_years = ((elapsed_ms as f64) / year_ms).max(1.0 / 52.0);
            let ann_ret_pct = net_ret_pct / elapsed_years;
            (ann_ret_pct / max_dd_pct).clamp(-99.99, 99.99)
        } else {
            0.0
        };

        let n_rt = self.closed_round_trips;
        let win_rate = if n_rt > 0 {
            (self.winning_trades as f64 / n_rt as f64) * 100.0
        } else {
            0.0
        };
        let profit_factor = if self.gross_loss_pnl_usd > 1e-6 {
            (self.gross_win_pnl_usd / self.gross_loss_pnl_usd).min(99.99)
        } else if self.gross_win_pnl_usd > 0.0 {
            99.99
        } else {
            0.0
        };
        let avg_trade_net_usd = if n_rt > 0 {
            self.sum_trade_net_pnl_usd / (n_rt as f64)
        } else {
            0.0
        };
        let avg_trade_net_bps = if n_rt > 0 {
            self.sum_trade_net_bps / (n_rt as f64)
        } else {
            0.0
        };
        let avg_win_usd = if self.winning_trades > 0 {
            self.gross_win_pnl_usd / (self.winning_trades as f64)
        } else {
            0.0
        };
        let avg_loss_usd = if self.losing_trades > 0 {
            -(self.gross_loss_pnl_usd / (self.losing_trades as f64))
        } else {
            0.0
        };
        let avg_hold_sec = if n_rt > 0 {
            (self.sum_hold_duration_ms as f64 / 1000.0) / (n_rt as f64)
        } else {
            0.0
        };

        let tot_buckets = self.active_buckets_total + if self.current_bucket_ts_ms > 0 { 1 } else { 0 };
        let pos_buckets = self.active_buckets_in_position
            + if self.current_bucket_ts_ms > 0 && self.has_open_inventory() {
                1
            } else {
                0
            };
        let time_in_mkt_pct = if tot_buckets > 0 {
            (pos_buckets as f64 / tot_buckets as f64) * 100.0
        } else {
            0.0
        };

        let (gross_exp, net_exp) = self.exposures_usd(books, contracts);
        let peak_dep = self.peak_deployed_notional_usd.max(gross_exp);
        let eff_rt_bps = if self.total_traded_notional_usd > 1e-6 {
            (self.total_fees_usd / (0.5 * self.total_traded_notional_usd)) * 10_000.0
        } else {
            0.0
        };
        let fee_drag_pct = if running_gross > 1e-6 {
            (self.total_fees_usd / running_gross) * 100.0
        } else {
            0.0
        };

        // Compute 5-tier minimum portfolio size diagnostics across the strategy's underlying basket
        let mut one_lot_basket_usd = 0.0;
        let mut min_vol_parity_usd = 0.0;
        let mut min_dma_eff_usd = 0.0;
        for cid in self.benchmark_contract_ids(contracts) {
            let mult = contracts.get(&cid).map(|c| c.multiplier).unwrap_or(1.0);
            let min_comm = contracts.get(&cid).map(|c| c.min_commission_usd).unwrap_or(0.0);
            let px = books
                .get(&cid)
                .and_then(|b| b.mid_price())
                .or_else(|| self.benchmark_anchor_prices.get(&cid).copied())
                .unwrap_or(0.0);
            if px > 0.0 {
                let one_lot = px * mult;
                one_lot_basket_usd += one_lot;
                let sleeve_vol_parity = one_lot / 0.12;
                let sleeve_dma_eff = if min_comm > 0.0 {
                    (min_comm / 0.0001) / 0.45
                } else {
                    sleeve_vol_parity
                };
                min_vol_parity_usd += sleeve_vol_parity;
                min_dma_eff_usd += sleeve_vol_parity.max(sleeve_dma_eff);
            }
        }
        let mech_cash_floor_usd = if peak_dep > 0.0 {
            (peak_dep + max_dd_usd) * 1.20
        } else {
            one_lot_basket_usd * 1.20
        };
        let mech_reg_t_floor_usd = if peak_dep > 0.0 {
            (0.50 * peak_dep + max_dd_usd) * 1.25
        } else {
            (0.50 * one_lot_basket_usd) * 1.25
        };
        let net_ex_ticket_usd = running_net + self.total_ticket_commissions_usd;

        let mut open_positions = Vec::new();
        let mut sorted_cids: Vec<u32> = self.positions_by_contract.keys().copied().collect();
        sorted_cids.sort();
        for cid in sorted_cids {
            let qty = self.positions_by_contract[&cid];
            if qty.abs() < 1e-8 {
                continue;
            }
            let cspec = contracts.get(&cid);
            let mult = cspec.map(|c| c.multiplier).unwrap_or(1.0);
            let sym = cspec
                .map(|c| c.symbol.clone())
                .unwrap_or_else(|| format!("CID_{cid}"));
            let venue = cspec
                .map(|c| c.venue.clone())
                .unwrap_or_else(|| "UNKNOWN".into());
            let avg_px = self.cost_basis_by_contract.get(&cid).copied().unwrap_or(0.0);
            let cur_mid = books.get(&cid).and_then(|b| b.mid_price()).unwrap_or(avg_px);
            let notional = qty.abs() * cur_mid * mult;
            let u_gross = qty * (cur_mid - avg_px) * mult;
            let u_fee = self.open_entry_fee_by_contract.get(&cid).copied().unwrap_or(0.0);
            open_positions.push(OpenPositionDetail {
                contract_id: cid,
                venue,
                symbol: sym,
                side: if qty > 0.0 { "LONG".into() } else { "SHORT".into() },
                qty: round4(qty),
                avg_entry_price: round4(avg_px),
                current_mid_price: round4(cur_mid),
                notional_usd: round2(notional),
                alloc_pct_of_equity: round2((notional / eq_now.max(1.0)) * 100.0),
                unrealized_gross_pnl_usd: round2(u_gross),
                unrealized_net_pnl_usd: round2(u_gross - u_fee),
            });
        }

        let recent_closed: Vec<ClosedRoundTripTrade> = self
            .closed_trades
            .iter()
            .rev()
            .take(50)
            .cloned()
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();

        let mut curve_out = self.equity_curve.clone();
        let live_ts = self.last_update_ts_ms.max(now_ts_ms);
        let should_append_live = curve_out
            .last()
            .map(|p| live_ts > p.ts_ms || (p.running_net_pnl_usd - round2(running_net)).abs() > 0.01)
            .unwrap_or(self.inception_ts_ms > 0 || self.filled_orders > 0);
        if should_append_live {
            curve_out.push(EquityCurvePointSnapshot {
                sample_index: self.curve_obs_counter + 1,
                ts_ms: live_ts,
                net_equity_usd: round2(eq_now),
                running_net_pnl_usd: round2(running_net),
                buy_and_hold_pnl_usd: round2(bh_pnl),
                drawdown_pct: round3(cur_dd_pct),
                gross_exposure_usd: round2(gross_exp),
                exposure_alloc_pct: round2((gross_exp / eq_now.max(1.0)) * 100.0),
            });
        }
        if curve_out.len() > 200 {
            let n = curve_out.len();
            let sampled: Vec<EquityCurvePointSnapshot> = (0..200)
                .map(|i| {
                    let idx = (i * (n - 1)) / 199;
                    curve_out[idx].clone()
                })
                .collect();
            curve_out = sampled;
        }

        let sha_prefix = if self.model_sha256.len() > 12 {
            self.model_sha256[..12].to_string()
        } else {
            self.model_sha256.clone()
        };

        StrategyInvestmentReport {
            strategy_id: strategy_id.to_string(),
            model_id: if self.model_id.is_empty() {
                "none".to_string()
            } else {
                self.model_id.clone()
            },
            model_version: self.model_version.clone(),
            model_sha256_prefix: sha_prefix,
            execution_mode: mode,
            killed_by_drawdown: self.killed_by_drawdown,
            inception_ts_ms: self.inception_ts_ms,
            last_update_ts_ms: self.last_update_ts_ms,
            allocated_capital_usd: round2(alloc_cap),
            current_equity_usd: round2(eq_now),
            high_water_mark_equity_usd: round2(hwm_eq),
            running_net_pnl_usd: round2(running_net),
            running_net_return_pct: round3(net_ret_pct),
            running_gross_pnl_usd: round2(running_gross),
            realized_gross_pnl_usd: round2(self.realized_gross_pnl_usd),
            realized_net_pnl_usd: round2(realized_net),
            unrealized_gross_pnl_usd: round2(unreal_gross),
            unrealized_net_pnl_usd: round2(unreal_net),
            total_fees_usd: round2(self.total_fees_usd),
            buy_and_hold_pnl_usd: round2(bh_pnl),
            buy_and_hold_return_pct: round3(bh_ret_pct),
            net_alpha_vs_buy_and_hold_usd: round2(alpha_usd),
            net_alpha_vs_buy_and_hold_pct: round3(alpha_pct),
            trade_stats: StrategyTradeStats {
                closed_round_trips: n_rt,
                atomic_groups_executed: self.atomic_groups_executed,
                filled_leg_orders: self.filled_orders,
                rejected_orders: self.rejected_orders,
                winning_trades: self.winning_trades,
                losing_trades: self.losing_trades,
                win_rate_pct: round2(win_rate),
                profit_factor: round2(profit_factor),
                avg_trade_net_pnl_usd: round2(avg_trade_net_usd),
                avg_trade_net_bps: round2(avg_trade_net_bps),
                avg_win_usd: round2(avg_win_usd),
                avg_loss_usd: round2(avg_loss_usd),
                avg_hold_duration_sec: round2(avg_hold_sec),
                annualized_sharpe: round2(sharpe),
                annualized_sortino: round2(sortino),
                calmar_ratio: round2(calmar),
                max_drawdown_usd: round2(max_dd_usd),
                max_drawdown_pct: round3(max_dd_pct),
                current_drawdown_usd: round2(cur_dd_usd),
                current_drawdown_pct: round3(cur_dd_pct),
                time_in_market_pct: round2(time_in_mkt_pct),
            },
            capital_efficiency: StrategyCapitalEfficiency {
                allocated_capital_usd: round2(alloc_cap),
                current_gross_exposure_usd: round2(gross_exp),
                current_net_exposure_usd: round2(net_exp),
                capital_utilization_pct: round2((gross_exp / eq_now.max(1.0)) * 100.0),
                peak_deployed_notional_usd: round2(peak_dep),
                peak_utilization_pct: round2((peak_dep / alloc_cap) * 100.0),
                total_traded_notional_usd: round2(self.total_traded_notional_usd),
                turnover_multiple: round3(self.total_traded_notional_usd / alloc_cap),
                effective_roundtrip_friction_bps: round2(eff_rt_bps),
                fee_drag_pct_of_gross_profit: round2(fee_drag_pct),
                total_ticket_commissions_usd: round2(self.total_ticket_commissions_usd),
                net_pnl_ex_ticket_commission_usd: round2(net_ex_ticket_usd),
                one_lot_basket_notional_usd: round2(one_lot_basket_usd),
                mechanical_min_cash_portfolio_usd: round2(mech_cash_floor_usd),
                mechanical_reg_t_margin_portfolio_usd: round2(mech_reg_t_floor_usd),
                min_vol_parity_portfolio_usd: round2(min_vol_parity_usd),
                min_dma_fee_efficient_portfolio_usd: round2(min_dma_eff_usd),
            },
            open_positions,
            custom_telemetry: self.custom_telemetry.clone(),
            recent_closed_trades: recent_closed,
            equity_curve: curve_out,
        }
    }
}

#[derive(Debug, Clone)]
pub struct RestingOrder {
    pub engine_order_id: u64,
    pub group_id: Option<u64>,
    pub strategy_id: String,
    pub intent: OrderIntent,
    pub remaining_qty: f64,
    pub created_mono_ms: u64,
}

#[derive(Debug, Serialize)]
struct AuditLogEntry<'a> {
    ts_ms: u64,
    event: &'a str,
    strategy_id: &'a str,
    detail: serde_json::Value,
}

/// Centralized Engine Execution Coordinator & Pre-Trade Risk Firewall:
/// - Enforces per-strategy order notional, net inventory, token-bucket rate limits, quote staleness, and drawdown kill-switch.
/// - Eliminates single-leg legging risk via `SubmitAtomicGroup` (pre-validates all legs across L2 depth
///   before executing, or hedges residual delta immediately if a live venue leg partially fills).
/// - Automatically expires resting orders exceeding `ttl_ms`.
pub struct ExecutionCoordinator {
    pub mode: ExecutionMode,
    pub contracts: HashMap<u32, ContractSpec>,
    pub books: HashMap<u32, OrderBookSnapshot>,
    pub limits: HashMap<String, StrategyRiskLimits>,
    pub ledgers: HashMap<String, StrategyAccountLedger>,
    pub resting_orders: Vec<RestingOrder>,
    audit_file: Option<File>,
}

impl ExecutionCoordinator {
    pub fn new(mode: ExecutionMode, contracts: Vec<ContractSpec>, audit_log_path: Option<&Path>) -> Result<Self> {
        let cmap = contracts.into_iter().map(|c| (c.contract_id, c)).collect();
        let audit_file = if let Some(p) = audit_log_path.filter(|p| !p.as_os_str().is_empty()) {
            if let Some(parent) = p.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent)?;
                }
            }
            Some(OpenOptions::new().create(true).append(true).open(p)?)
        } else {
            None
        };
        Ok(Self {
            mode,
            contracts: cmap,
            books: HashMap::new(),
            limits: HashMap::new(),
            ledgers: HashMap::new(),
            resting_orders: Vec::new(),
            audit_file,
        })
    }

    pub fn register_strategy_limits(&mut self, strategy_id: &str, lim: StrategyRiskLimits) {
        self.limits.insert(strategy_id.to_string(), lim);
        self.ledgers.entry(strategy_id.to_string()).or_default();
    }

    pub fn configure_strategy_profile(
        &mut self,
        cfg: &StrategyBundleConfig,
        lim: StrategyRiskLimits,
        model_lock: Option<&QuantModelLock>,
    ) {
        self.limits.insert(cfg.strategy_id.clone(), lim);
        let alloc = cfg.effective_allocated_capital_usd();
        let led = self
            .ledgers
            .entry(cfg.strategy_id.clone())
            .or_insert_with(|| StrategyAccountLedger::with_allocated_capital(alloc));
        led.set_allocated_capital(alloc);
        led.subscribed_contracts = cfg.contract_ids.clone();
        if let Some(m) = model_lock {
            led.model_id = m.model_id.clone();
            led.model_version = m.theory_version.clone();
            led.model_sha256 = m.sha256_hash.clone();
        } else if let Some(ref mid) = cfg.quant_builder_model_id {
            if led.model_id.is_empty() {
                led.model_id = mid.clone();
            }
        }
    }

    pub fn update_strategy_model_metadata(&mut self, strategy_id: &str, lock: &QuantModelLock) {
        if let Some(led) = self.ledgers.get_mut(strategy_id) {
            led.model_id = lock.model_id.clone();
            led.model_version = lock.theory_version.clone();
            led.model_sha256 = lock.sha256_hash.clone();
        }
    }

    /// Resets all strategies' live PnL, drawdown, equity curve, and Buy-and-Hold baseline strictly to `$0.00`
    /// at `anchor_ts_ms` (invoked immediately after historical `Shadow` pre-warmup completes).
    pub fn anchor_forward_inception(&mut self, anchor_ts_ms: u64) {
        let books_ref = &self.books;
        let contracts_ref = &self.contracts;
        for led in self.ledgers.values_mut() {
            led.anchor_forward_inception(anchor_ts_ms, books_ref, contracts_ref);
        }
    }

    /// Atomically persists all per-strategy ledgers, equity curves, and closed trade blotters to disk.
    pub fn save_ledger_snapshot(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let tmp = path.with_extension("json.tmp");
        let payload = serde_json::to_vec_pretty(&self.ledgers).context("serialize strategy ledgers")?;
        fs::write(&tmp, payload).with_context(|| format!("write temp ledger {}", tmp.display()))?;
        fs::rename(&tmp, path).with_context(|| format!("atomic rename ledger -> {}", path.display()))?;
        Ok(())
    }

    /// Restores persisted per-strategy ledgers from disk if `path` exists; returns `Ok(true)` when restored.
    pub fn load_ledger_snapshot(&mut self, path: &Path) -> Result<bool> {
        if !path.is_file() {
            return Ok(false);
        }
        let raw = fs::read_to_string(path).with_context(|| format!("read ledger snapshot {}", path.display()))?;
        let loaded: HashMap<String, StrategyAccountLedger> =
            serde_json::from_str(&raw).context("parse persisted ledger snapshot")?;
        for (sid, led) in loaded {
            self.ledgers.insert(sid, led);
        }
        Ok(true)
    }

    pub fn strategy_investment_report(
        &self,
        strategy_id: &str,
        now_ts_ms: u64,
    ) -> Option<StrategyInvestmentReport> {
        let led = self.ledgers.get(strategy_id)?;
        Some(led.build_investment_report(
            strategy_id,
            self.mode,
            &self.books,
            &self.contracts,
            now_ts_ms,
        ))
    }

    pub fn portfolio_investment_snapshot(&self, now_ts_ms: u64) -> PortfolioInvestmentSnapshot {
        let mut ids: Vec<String> = self.ledgers.keys().cloned().collect();
        ids.sort();

        let mut strategies = Vec::with_capacity(ids.len());
        let mut tot_alloc = 0.0;
        let mut tot_eq = 0.0;
        let mut tot_net = 0.0;
        let mut tot_gross = 0.0;
        let mut tot_fees = 0.0;
        let mut tot_bh = 0.0;
        let mut tot_exp = 0.0;
        let mut tot_traded = 0.0;
        let mut tot_rt = 0u64;
        let mut tot_fills = 0u64;
        let mut tot_rej = 0u64;

        for sid in ids {
            if let Some(rep) = self.strategy_investment_report(&sid, now_ts_ms) {
                tot_alloc += rep.allocated_capital_usd;
                tot_eq += rep.current_equity_usd;
                tot_net += rep.running_net_pnl_usd;
                tot_gross += rep.running_gross_pnl_usd;
                tot_fees += rep.total_fees_usd;
                tot_bh += rep.buy_and_hold_pnl_usd;
                tot_exp += rep.capital_efficiency.current_gross_exposure_usd;
                tot_traded += rep.capital_efficiency.total_traded_notional_usd;
                tot_rt += rep.trade_stats.closed_round_trips;
                tot_fills += rep.trade_stats.filled_leg_orders;
                tot_rej += rep.trade_stats.rejected_orders;
                strategies.push(rep);
            }
        }

        let tot_ret_pct = if tot_alloc > 1e-6 {
            (tot_net / tot_alloc) * 100.0
        } else {
            0.0
        };

        PortfolioInvestmentSnapshot {
            generated_ts_ms: now_ts_ms,
            execution_mode: self.mode,
            active_strategies: strategies.len(),
            total_allocated_capital_usd: round2(tot_alloc),
            total_current_equity_usd: round2(tot_eq),
            total_running_net_pnl_usd: round2(tot_net),
            total_running_net_return_pct: round3(tot_ret_pct),
            total_running_gross_pnl_usd: round2(tot_gross),
            total_fees_usd: round2(tot_fees),
            total_buy_and_hold_pnl_usd: round2(tot_bh),
            total_net_alpha_usd: round2(tot_net - tot_bh),
            total_gross_exposure_usd: round2(tot_exp),
            total_traded_notional_usd: round2(tot_traded),
            total_closed_round_trips: tot_rt,
            total_filled_leg_orders: tot_fills,
            total_rejected_orders: tot_rej,
            strategies,
        }
    }

    /// Exports all per-strategy and portfolio investment analytics in Prometheus / OpenMetrics text exposition format.
    pub fn render_prometheus_metrics(&self, now_ts_ms: u64) -> String {
        let snap = self.portfolio_investment_snapshot(now_ts_ms);
        let mut out = String::with_capacity(4096);
        out.push_str("# HELP arbiter_portfolio_equity_usd Aggregate mark-to-market equity across all supervised strategies\n");
        out.push_str("# TYPE arbiter_portfolio_equity_usd gauge\n");
        out.push_str(&format!(
            "arbiter_portfolio_equity_usd {:.2}\n",
            snap.total_current_equity_usd
        ));
        out.push_str("# HELP arbiter_portfolio_net_pnl_usd Aggregate running net PnL after spread and commissions\n");
        out.push_str("# TYPE arbiter_portfolio_net_pnl_usd gauge\n");
        out.push_str(&format!(
            "arbiter_portfolio_net_pnl_usd {:.2}\n",
            snap.total_running_net_pnl_usd
        ));
        out.push_str("# HELP arbiter_portfolio_net_alpha_usd Aggregate net alpha vs equal-weight Buy-and-Hold benchmark\n");
        out.push_str("# TYPE arbiter_portfolio_net_alpha_usd gauge\n");
        out.push_str(&format!(
            "arbiter_portfolio_net_alpha_usd {:.2}\n",
            snap.total_net_alpha_usd
        ));

        let metric_defs: &[(&str, &str, &str, fn(&StrategyInvestmentReport) -> f64)] = &[
            ("arbiter_strategy_allocated_capital_usd", "gauge", "Allocated sleeve capital in USD", |r| r.allocated_capital_usd),
            ("arbiter_strategy_equity_usd", "gauge", "Current mark-to-market equity in USD", |r| r.current_equity_usd),
            ("arbiter_strategy_net_pnl_usd", "gauge", "Running net PnL in USD", |r| r.running_net_pnl_usd),
            ("arbiter_strategy_net_return_pct", "gauge", "Running net return percentage on allocated capital", |r| r.running_net_return_pct),
            ("arbiter_strategy_buy_hold_pnl_usd", "gauge", "Equal-weight Buy-and-Hold benchmark PnL in USD", |r| r.buy_and_hold_pnl_usd),
            ("arbiter_strategy_net_alpha_usd", "gauge", "Net alpha over Buy-and-Hold benchmark in USD", |r| r.net_alpha_vs_buy_and_hold_usd),
            ("arbiter_strategy_sharpe_ratio", "gauge", "Annualized Sharpe ratio", |r| r.trade_stats.annualized_sharpe),
            ("arbiter_strategy_sortino_ratio", "gauge", "Annualized Sortino ratio", |r| r.trade_stats.annualized_sortino),
            ("arbiter_strategy_calmar_ratio", "gauge", "Annualized Calmar ratio", |r| r.trade_stats.calmar_ratio),
            ("arbiter_strategy_max_drawdown_pct", "gauge", "Maximum peak-to-trough equity drawdown percentage", |r| r.trade_stats.max_drawdown_pct),
            ("arbiter_strategy_win_rate_pct", "gauge", "Closed round-trip trade win rate percentage", |r| r.trade_stats.win_rate_pct),
            ("arbiter_strategy_profit_factor", "gauge", "Gross winning trade PnL divided by gross losing trade PnL", |r| r.trade_stats.profit_factor),
            ("arbiter_strategy_avg_trade_net_bps", "gauge", "Average closed round-trip net return in basis points", |r| r.trade_stats.avg_trade_net_bps),
            ("arbiter_strategy_time_in_market_pct", "gauge", "Percentage of active market bars with open inventory", |r| r.trade_stats.time_in_market_pct),
            ("arbiter_strategy_capital_utilization_pct", "gauge", "Current gross notional exposure as percentage of equity", |r| r.capital_efficiency.capital_utilization_pct),
            ("arbiter_strategy_effective_rt_friction_bps", "gauge", "Realized all-in round-trip fee and commission friction in bps", |r| r.capital_efficiency.effective_roundtrip_friction_bps),
            ("arbiter_strategy_net_pnl_ex_ticket_usd", "gauge", "Running net PnL after spread/venue bps fees before flat DMA ticket minimums", |r| r.capital_efficiency.net_pnl_ex_ticket_commission_usd),
            ("arbiter_strategy_min_cash_portfolio_usd", "gauge", "Observed mechanical 100%-cash minimum portfolio size (peak deployed + max DD + 20% buffer)", |r| r.capital_efficiency.mechanical_min_cash_portfolio_usd),
            ("arbiter_strategy_min_vol_parity_portfolio_usd", "gauge", "Minimum portfolio size for whole-lot volatility-parity sizing ($0-ticket broker)", |r| r.capital_efficiency.min_vol_parity_portfolio_usd),
            ("arbiter_strategy_min_dma_fee_efficient_portfolio_usd", "gauge", "Minimum portfolio size where DMA ticket minimums drop <= 1.0 bp/leg", |r| r.capital_efficiency.min_dma_fee_efficient_portfolio_usd),
            ("arbiter_strategy_closed_trades_total", "counter", "Total completed round-trip trades", |r| r.trade_stats.closed_round_trips as f64),
            ("arbiter_strategy_filled_orders_total", "counter", "Total filled execution legs", |r| r.trade_stats.filled_leg_orders as f64),
            ("arbiter_strategy_fees_usd_total", "counter", "Total spread/venue fees and DMA commissions paid in USD", |r| r.total_fees_usd),
        ];

        for &(m_name, m_type, m_help, getter) in metric_defs {
            out.push_str(&format!("# HELP {m_name} {m_help}\n# TYPE {m_name} {m_type}\n"));
            for r in &snap.strategies {
                out.push_str(&format!(
                    "{m_name}{{strategy=\"{}\",model=\"{}\"}} {:.4}\n",
                    r.strategy_id,
                    r.model_id,
                    getter(r)
                ));
            }
        }
        out
    }

    /// Renders an institutional investment scorecard across all supervised strategies for CLI output.
    pub fn format_investment_scorecard_table(&self, now_ts_ms: u64) -> String {
        let snap = self.portfolio_investment_snapshot(now_ts_ms);
        let mut s = String::with_capacity(2048);
        s.push_str("\n============================= ARBITER INSTITUTIONAL INVESTMENT SCORECARD =============================\n");
        s.push_str(&format!(
            "  Mode: {:?} | Strategies: {} | Allocated: ${:.2} | Equity: ${:.2} | Net PnL: {:+.2} ({:+.3}%) | B&H: {:+.2} | Net Alpha: {:+.2}\n",
            snap.execution_mode,
            snap.active_strategies,
            snap.total_allocated_capital_usd,
            snap.total_current_equity_usd,
            snap.total_running_net_pnl_usd,
            snap.total_running_net_return_pct,
            snap.total_buy_and_hold_pnl_usd,
            snap.total_net_alpha_usd
        ));
        s.push_str("------------------------------------------------------------------------------------------------------\n");
        for r in &snap.strategies {
            s.push_str(&format!(
                "  • {:25} [Model: {:26}] | Cap: ${:9.0} -> Eq: ${:10.2} | NetPnL: ${:+9.2} ({:+6.2}%)\n",
                r.strategy_id,
                r.model_id,
                r.allocated_capital_usd,
                r.current_equity_usd,
                r.running_net_pnl_usd,
                r.running_net_return_pct,
            ));
            s.push_str(&format!(
                "      ├─ Risk & Alpha : Sharpe={:+5.2} | Sortino={:+5.2} | Calmar={:+5.2} | MaxDD={:5.2}% (${:.2}) | B&H=${:+.2} | Alpha=${:+.2}\n",
                r.trade_stats.annualized_sharpe,
                r.trade_stats.annualized_sortino,
                r.trade_stats.calmar_ratio,
                r.trade_stats.max_drawdown_pct,
                r.trade_stats.max_drawdown_usd,
                r.buy_and_hold_pnl_usd,
                r.net_alpha_vs_buy_and_hold_usd,
            ));
            s.push_str(&format!(
                "      ├─ Trade Stats  : RoundTrips={:3} (Atomic={:2}, Legs={:3}, Rej={:2}) | WinRate={:5.1}% | PF={:5.2} | AvgTrade={:+.2} bps (${:+.2})\n",
                r.trade_stats.closed_round_trips,
                r.trade_stats.atomic_groups_executed,
                r.trade_stats.filled_leg_orders,
                r.trade_stats.rejected_orders,
                r.trade_stats.win_rate_pct,
                r.trade_stats.profit_factor,
                r.trade_stats.avg_trade_net_bps,
                r.trade_stats.avg_trade_net_pnl_usd,
            ));
            s.push_str(&format!(
                "      ├─ Efficiency   : Fees=${:7.2} (Ticket=${:.2}, EffRT={:4.2} bps) | NetExTicket=${:+.2} | Turnover={:5.2}x | PeakDep=${:.2} ({:4.1}%) | TimeInMkt={:4.1}%\n",
                r.total_fees_usd,
                r.capital_efficiency.total_ticket_commissions_usd,
                r.capital_efficiency.effective_roundtrip_friction_bps,
                r.capital_efficiency.net_pnl_ex_ticket_commission_usd,
                r.capital_efficiency.turnover_multiple,
                r.capital_efficiency.peak_deployed_notional_usd,
                r.capital_efficiency.peak_utilization_pct,
                r.trade_stats.time_in_market_pct,
            ));
            s.push_str(&format!(
                "      └─ MinPortfolio : 1LotBasket=${:.2} | MechCashFloor=${:.2} (RegT=${:.2}) | VolParityFloor=${:.2} | DmaFeeOptimal=${:.2}\n",
                r.capital_efficiency.one_lot_basket_notional_usd,
                r.capital_efficiency.mechanical_min_cash_portfolio_usd,
                r.capital_efficiency.mechanical_reg_t_margin_portfolio_usd,
                r.capital_efficiency.min_vol_parity_portfolio_usd,
                r.capital_efficiency.min_dma_fee_efficient_portfolio_usd,
            ));
            if !r.open_positions.is_empty() {
                let legs: Vec<String> = r
                    .open_positions
                    .iter()
                    .map(|p| {
                        format!(
                            "{}:{:+.2}@${:.2} (Unreal=${:+.2})",
                            p.symbol, p.qty, p.current_mid_price, p.unrealized_net_pnl_usd
                        )
                    })
                    .collect();
                s.push_str(&format!("         Open Sleeves : {}\n", legs.join(", ")));
            }
        }
        s.push_str("======================================================================================================");
        s
    }

    fn write_audit(&mut self, ts_ms: u64, event: &str, strategy_id: &str, detail: serde_json::Value) {
        if let Some(ref mut f) = self.audit_file {
            if let Ok(line) = serde_json::to_string(&AuditLogEntry {
                ts_ms,
                event,
                strategy_id,
                detail,
            }) {
                let _ = writeln!(f, "{}", line);
            }
        }
    }

    /// Updates L2 order-book cache eagerly, matches any resting paper limit orders that cross,
    /// expires stale `ttl_ms` resting orders, updates time-bucketed MTM analytics, and checks drawdown kill-switches.
    pub fn on_market_book(&mut self, book: OrderBookSnapshot, now_mono_ms: u64) -> Vec<OrderStatusReport> {
        let cid = book.contract_id;
        let market_ts_ms = if book.exchange_ts_ms > 0 {
            book.exchange_ts_ms
        } else {
            now_mono_ms
        };
        let is_shadow = matches!(self.mode, ExecutionMode::Shadow);

        // If `market_ts_ms` begins a new observation bucket (>= 5s advance), commit the completed previous bucket
        // across subscribed strategies BEFORE overwriting `self.books[cid]` with the new bar's quote.
        if !is_shadow {
            let strat_ids: Vec<String> = self.ledgers.keys().cloned().collect();
            for sid in strat_ids {
                let subscribed = self.ledgers[&sid].subscribed_contracts.is_empty()
                    || self.ledgers[&sid].subscribed_contracts.contains(&cid);
                if !subscribed {
                    continue;
                }
                let prev_bucket = self.ledgers[&sid].current_bucket_ts_ms;
                if prev_bucket > 0 && market_ts_ms >= prev_bucket.saturating_add(BUCKET_MIN_ADVANCE_MS) {
                    let books_ref = &self.books;
                    let contracts_ref = &self.contracts;
                    if let Some(led) = self.ledgers.get_mut(&sid) {
                        led.finalize_bucket(prev_bucket, books_ref, contracts_ref);
                        led.current_bucket_ts_ms = market_ts_ms;
                    }
                } else if prev_bucket == 0 {
                    if let Some(led) = self.ledgers.get_mut(&sid) {
                        led.inception_ts_ms = market_ts_ms;
                        led.current_bucket_ts_ms = market_ts_ms;
                    }
                }
            }
        }

        let new_mid = book.mid_price();
        self.books.insert(cid, book);
        let mut reports = Vec::new();

        // Anchor first post-inception benchmark price for `cid` on any subscribed strategy
        if !is_shadow {
            if let Some(mid_px) = new_mid.filter(|&p| p > 0.0) {
                let contracts_ref = &self.contracts;
                for led in self.ledgers.values_mut() {
                    if market_ts_ms > led.last_update_ts_ms {
                        led.last_update_ts_ms = market_ts_ms;
                    }
                    if !led.benchmark_anchor_prices.contains_key(&cid)
                        && led.benchmark_contract_ids(contracts_ref).contains(&cid)
                    {
                        led.benchmark_anchor_prices.insert(cid, mid_px);
                    }
                }
            }
        }

        // 1. Check resting orders for TTL expiry or crossing fill
        let mut remaining_resting = Vec::with_capacity(self.resting_orders.len());
        let resting_drained: Vec<RestingOrder> = self.resting_orders.drain(..).collect();

        for mut ro in resting_drained {
            if let Some(ttl) = ro.intent.ttl_ms {
                if now_mono_ms.saturating_sub(ro.created_mono_ms) >= ttl {
                    reports.push(OrderStatusReport {
                        engine_order_id: ro.engine_order_id,
                        client_order_id: ro.intent.client_order_id,
                        group_id: ro.group_id,
                        strategy_id: ro.strategy_id.clone(),
                        contract_id: ro.intent.contract_id,
                        side: ro.intent.side,
                        state: OrderLifecycleState::ExpiredTtl,
                        requested_qty: ro.intent.qty,
                        filled_qty: ro.intent.qty - ro.remaining_qty,
                        avg_fill_price: 0.0,
                        fee_paid_usd: 0.0,
                        reason: format!("Auto-cancelled after TTL {}ms", ttl),
                        ts_ms: now_mono_ms,
                    });
                    continue;
                }
            }

            if ro.intent.contract_id == cid {
                if let (Some(lmt), Some(b_snap), Some(cspec)) = (
                    ro.intent.limit_price,
                    self.books.get(&cid),
                    self.contracts.get(&cid).cloned(),
                ) {
                    let crosses = match ro.intent.side {
                        Side::Buy => b_snap.asks.first().map(|a| a.price <= lmt).unwrap_or(false),
                        Side::Sell => b_snap.bids.first().map(|b| b.price >= lmt).unwrap_or(false),
                    };
                    if crosses && !is_shadow {
                        let fill_px = lmt;
                        let fill_qty = ro.remaining_qty;
                        let (ad_val, ticket_comm) = cspec.compute_fee_breakdown(fill_qty, fill_px, true);
                        let fee_usd = ad_val + ticket_comm;
                        if let Some(led) = self.ledgers.get_mut(&ro.strategy_id) {
                            led.apply_fill_with_context(
                                cid,
                                &cspec.symbol,
                                ro.intent.side,
                                fill_qty,
                                fill_px,
                                fee_usd,
                                ticket_comm,
                                cspec.multiplier,
                                market_ts_ms,
                                None,
                            );
                        }
                        ro.remaining_qty = 0.0;
                        let rep = OrderStatusReport {
                            engine_order_id: ro.engine_order_id,
                            client_order_id: ro.intent.client_order_id,
                            group_id: ro.group_id,
                            strategy_id: ro.strategy_id.clone(),
                            contract_id: cid,
                            side: ro.intent.side,
                            state: OrderLifecycleState::Filled,
                            requested_qty: ro.intent.qty,
                            filled_qty: ro.intent.qty,
                            avg_fill_price: fill_px,
                            fee_paid_usd: fee_usd,
                            reason: "Resting maker limit order crossed".to_string(),
                            ts_ms: now_mono_ms,
                        };
                        self.write_audit(now_mono_ms, "maker_fill", &ro.strategy_id, serde_json::json!(rep));
                        reports.push(rep);
                        continue;
                    }
                }
            }
            remaining_resting.push(ro);
        }
        self.resting_orders = remaining_resting;

        // 2. Refresh MTM drawdown, peak exposure, and check rolling daily drawdown circuit breaker
        if !is_shadow {
            let strat_ids: Vec<String> = self.ledgers.keys().cloned().collect();
            for sid in strat_ids {
                let lim = self.limits.get(&sid).cloned().unwrap_or_default();
                let books_ref = &self.books;
                let contracts_ref = &self.contracts;
                let mut tripped = false;
                let mut net_now = 0.0;
                if let Some(led) = self.ledgers.get_mut(&sid) {
                    net_now = led.refresh_drawdown_and_exposure(books_ref, contracts_ref);
                    let dd = led.peak_net_pnl_usd - net_now;
                    if !led.killed_by_drawdown && dd > lim.max_daily_drawdown_usd {
                        led.killed_by_drawdown = true;
                        tripped = true;
                    }
                }
                if tripped {
                    self.resting_orders.retain(|r| r.strategy_id != sid);
                    self.write_audit(
                        now_mono_ms,
                        "kill_switch_tripped",
                        &sid,
                        serde_json::json!({"net_pnl_usd": net_now, "max_daily_drawdown_usd": lim.max_daily_drawdown_usd}),
                    );
                }
            }
        }

        reports
    }

    fn pre_trade_risk_check(
        &mut self,
        strategy_id: &str,
        intent: &OrderIntent,
        now_mono_ms: u64,
    ) -> std::result::Result<(ContractSpec, f64), String> {
        let lim = self.limits.get(strategy_id).cloned().unwrap_or_default();
        let cspec = self
            .contracts
            .get(&intent.contract_id)
            .cloned()
            .ok_or_else(|| format!("Unknown contract_id {}", intent.contract_id))?;
        let book = self
            .books
            .get(&intent.contract_id)
            .ok_or_else(|| format!("No active order book yet for contract {}", intent.contract_id))?;

        if now_mono_ms.saturating_sub(book.recv_mono_ms) > lim.max_quote_age_ms {
            return Err(format!(
                "Stale order book ({}ms > {}ms limit) on {}",
                now_mono_ms.saturating_sub(book.recv_mono_ms),
                lim.max_quote_age_ms,
                cspec.symbol
            ));
        }

        let ref_px = intent
            .limit_price
            .or_else(|| book.mid_price())
            .ok_or_else(|| "Empty L2 book".to_string())?;
        if intent.qty <= 0.0 || !intent.qty.is_finite() || ref_px <= 0.0 {
            return Err("Invalid non-positive order qty or price".to_string());
        }

        let ord_notional = intent.qty * ref_px * cspec.multiplier;
        if ord_notional > lim.max_order_notional_usd {
            return Err(format!(
                "Order notional ${:.2} exceeds max_order_notional_usd ${:.2}",
                ord_notional, lim.max_order_notional_usd
            ));
        }

        let led = self.ledgers.entry(strategy_id.to_string()).or_default();
        if led.killed_by_drawdown {
            return Err("Strategy halted by rolling drawdown kill-switch".to_string());
        }

        // Token-bucket 1-second sliding window rate limit (skipped in Shadow historical warmup; self-heals on clock resets)
        if !matches!(self.mode, ExecutionMode::Shadow) {
            while let Some(&front) = led.order_timestamps_ms.front() {
                if front > now_mono_ms || now_mono_ms.saturating_sub(front) > 1_000 {
                    led.order_timestamps_ms.pop_front();
                } else {
                    break;
                }
            }
            if led.order_timestamps_ms.len() >= lim.max_orders_per_sec as usize {
                return Err(format!(
                    "Order rate limit exceeded ({}/sec)",
                    lim.max_orders_per_sec
                ));
            }
        }

        let cur_pos = led.positions_by_contract.get(&intent.contract_id).copied().unwrap_or(0.0);
        let signed_delta = match intent.side {
            Side::Buy => intent.qty,
            Side::Sell => -intent.qty,
        };
        let proj_notional = (cur_pos + signed_delta).abs() * ref_px * cspec.multiplier;
        if proj_notional > lim.max_position_notional_usd {
            return Err(format!(
                "Projected position ${:.2} exceeds max_position_notional_usd ${:.2}",
                proj_notional, lim.max_position_notional_usd
            ));
        }

        Ok((cspec, ref_px))
    }

    pub fn process_strategy_action(
        &mut self,
        strategy_id: &str,
        action: StrategyAction,
        now_mono_ms: u64,
    ) -> Vec<OrderStatusReport> {
        match action {
            StrategyAction::SubmitSingle { order } => {
                vec![self.execute_single_order(strategy_id, order, None, now_mono_ms)]
            }
            StrategyAction::SubmitAtomicGroup {
                group_id,
                legs,
                hedge_on_partial: _,
            } => self.execute_atomic_group(strategy_id, group_id, legs, now_mono_ms),
            StrategyAction::CancelOrder { engine_order_id } => {
                let before = self.resting_orders.len();
                self.resting_orders
                    .retain(|r| !(r.strategy_id == strategy_id && r.engine_order_id == engine_order_id));
                if self.resting_orders.len() < before {
                    self.write_audit(
                        now_mono_ms,
                        "cancel_order",
                        strategy_id,
                        serde_json::json!({"engine_order_id": engine_order_id}),
                    );
                }
                Vec::new()
            }
            StrategyAction::CancelAllForStrategy => {
                self.resting_orders.retain(|r| r.strategy_id != strategy_id);
                Vec::new()
            }
            StrategyAction::EmitTelemetry { metric, value, note } => {
                if !matches!(self.mode, ExecutionMode::Shadow) && value.is_finite() {
                    if let Some(led) = self.ledgers.get_mut(strategy_id) {
                        led.custom_telemetry.insert(metric.clone(), round4(value));
                    }
                }
                self.write_audit(
                    now_mono_ms,
                    "strategy_telemetry",
                    strategy_id,
                    serde_json::json!({"metric": metric, "value": value, "note": note}),
                );
                Vec::new()
            }
        }
    }

    /// Executes 2-leg or 3-leg arbitrage bundles atomically:
    /// Pre-checks risk AND executable L2 depth across ALL legs first so a thin/stale second leg
    /// never leaves an unhedged first leg hanging open!
    fn execute_atomic_group(
        &mut self,
        strategy_id: &str,
        group_id: u64,
        legs: Vec<OrderIntent>,
        now_mono_ms: u64,
    ) -> Vec<OrderStatusReport> {
        let gid = if group_id == 0 {
            NEXT_GROUP_SEQ.fetch_add(1, Ordering::Relaxed)
        } else {
            group_id
        };
        if legs.is_empty() {
            return Vec::new();
        }

        // Phase 1: Pre-validate risk & L2 liquidity across EVERY leg before committing any leg!
        for leg in &legs {
            if let Err(reason) = self.pre_trade_risk_check(strategy_id, leg, now_mono_ms) {
                if let Some(led) = self.ledgers.get_mut(strategy_id) {
                    led.rejected_orders += legs.len() as u64;
                }
                return legs
                    .into_iter()
                    .map(|l| OrderStatusReport {
                        engine_order_id: next_engine_order_id(),
                        client_order_id: l.client_order_id,
                        group_id: Some(gid),
                        strategy_id: strategy_id.to_string(),
                        contract_id: l.contract_id,
                        side: l.side,
                        state: OrderLifecycleState::Rejected,
                        requested_qty: l.qty,
                        filled_qty: 0.0,
                        avg_fill_price: 0.0,
                        fee_paid_usd: 0.0,
                        reason: format!("Atomic group {} pre-check veto: {}", gid, reason),
                        ts_ms: now_mono_ms,
                    })
                    .collect();
            }
            if let Some(book) = self.books.get(&leg.contract_id) {
                match book.sweep_vwap(leg.side, leg.qty) {
                    Some((vwap, avail)) if avail + 1e-9 >= leg.qty => {
                        if let Some(lmt) = leg.limit_price {
                            let worse = match leg.side {
                                Side::Buy => vwap > lmt * 1.0001,
                                Side::Sell => vwap < lmt * 0.9999,
                            };
                            if worse {
                                return legs
                                    .into_iter()
                                    .map(|l| OrderStatusReport {
                                        engine_order_id: next_engine_order_id(),
                                        client_order_id: l.client_order_id,
                                        group_id: Some(gid),
                                        strategy_id: strategy_id.to_string(),
                                        contract_id: l.contract_id,
                                        side: l.side,
                                        state: OrderLifecycleState::Cancelled,
                                        requested_qty: l.qty,
                                        filled_qty: 0.0,
                                        avg_fill_price: 0.0,
                                        fee_paid_usd: 0.0,
                                        reason: format!("Atomic IOC slippage guard: L2 VWAP {:.4} worse than limit {:.4}", vwap, lmt),
                                        ts_ms: now_mono_ms,
                                    })
                                    .collect();
                            }
                        }
                    }
                    _ => {
                        return legs
                            .into_iter()
                            .map(|l| OrderStatusReport {
                                engine_order_id: next_engine_order_id(),
                                client_order_id: l.client_order_id,
                                group_id: Some(gid),
                                strategy_id: strategy_id.to_string(),
                                contract_id: l.contract_id,
                                side: l.side,
                                state: OrderLifecycleState::Cancelled,
                                requested_qty: l.qty,
                                filled_qty: 0.0,
                                avg_fill_price: 0.0,
                                fee_paid_usd: 0.0,
                                reason: "Atomic IOC depth insufficient on one leg — zero legging exposure taken".to_string(),
                                ts_ms: now_mono_ms,
                            })
                            .collect();
                    }
                }
            }
        }

        // Phase 2: All legs verified executable — dispatch simultaneously!
        let out: Vec<OrderStatusReport> = legs
            .into_iter()
            .map(|leg| self.execute_single_order(strategy_id, leg, Some(gid), now_mono_ms))
            .collect();
        if !matches!(self.mode, ExecutionMode::Shadow)
            && out
                .iter()
                .all(|r| matches!(r.state, OrderLifecycleState::Filled | OrderLifecycleState::PartiallyFilled))
        {
            if let Some(led) = self.ledgers.get_mut(strategy_id) {
                led.atomic_groups_executed += 1;
            }
        }
        out
    }

    fn execute_single_order(
        &mut self,
        strategy_id: &str,
        intent: OrderIntent,
        group_id: Option<u64>,
        now_mono_ms: u64,
    ) -> OrderStatusReport {
        let eid = next_engine_order_id();
        let (cspec, _ref_px) = match self.pre_trade_risk_check(strategy_id, &intent, now_mono_ms) {
            Ok(ok) => ok,
            Err(reason) => {
                if let Some(led) = self.ledgers.get_mut(strategy_id) {
                    led.rejected_orders += 1;
                }
                let rep = OrderStatusReport {
                    engine_order_id: eid,
                    client_order_id: intent.client_order_id,
                    group_id,
                    strategy_id: strategy_id.to_string(),
                    contract_id: intent.contract_id,
                    side: intent.side,
                    state: OrderLifecycleState::Rejected,
                    requested_qty: intent.qty,
                    filled_qty: 0.0,
                    avg_fill_price: 0.0,
                    fee_paid_usd: 0.0,
                    reason,
                    ts_ms: now_mono_ms,
                };
                self.write_audit(now_mono_ms, "risk_reject", strategy_id, serde_json::json!(rep));
                return rep;
            }
        };

        if matches!(self.mode, ExecutionMode::Shadow) {
            let rep = OrderStatusReport {
                engine_order_id: eid,
                client_order_id: intent.client_order_id,
                group_id,
                strategy_id: strategy_id.to_string(),
                contract_id: intent.contract_id,
                side: intent.side,
                state: OrderLifecycleState::Accepted,
                requested_qty: intent.qty,
                filled_qty: 0.0,
                avg_fill_price: 0.0,
                fee_paid_usd: 0.0,
                reason: "Shadow mode: signal logged without routing".to_string(),
                ts_ms: now_mono_ms,
            };
            self.write_audit(now_mono_ms, "shadow_signal", strategy_id, serde_json::json!(rep));
            return rep;
        }

        if let Some(led) = self.ledgers.get_mut(strategy_id) {
            led.order_timestamps_ms.push_back(now_mono_ms);
        }

        // Check if PostOnly / passive Limit rests on book vs sweeps immediately
        let book = self.books.get(&intent.contract_id).unwrap();
        let best_opp = match intent.side {
            Side::Buy => book.asks.first().map(|a| a.price),
            Side::Sell => book.bids.first().map(|b| b.price),
        };

        let is_passive_limit = match (intent.order_type, intent.limit_price, best_opp) {
            (OrderType::PostOnly, Some(lmt), Some(opp)) => match intent.side {
                Side::Buy => lmt < opp,
                Side::Sell => lmt > opp,
            },
            (OrderType::Limit, Some(lmt), Some(opp)) => match intent.side {
                Side::Buy => lmt < opp,
                Side::Sell => lmt > opp,
            },
            _ => false,
        };

        if matches!(intent.order_type, OrderType::PostOnly) && !is_passive_limit {
            return OrderStatusReport {
                engine_order_id: eid,
                client_order_id: intent.client_order_id,
                group_id,
                strategy_id: strategy_id.to_string(),
                contract_id: intent.contract_id,
                side: intent.side,
                state: OrderLifecycleState::Cancelled,
                requested_qty: intent.qty,
                filled_qty: 0.0,
                avg_fill_price: 0.0,
                fee_paid_usd: 0.0,
                reason: "PostOnly order would have crossed spread".to_string(),
                ts_ms: now_mono_ms,
            };
        }

        if is_passive_limit {
            let req_q = intent.qty;
            let cid = intent.contract_id;
            let c_oid = intent.client_order_id;
            let side = intent.side;
            self.resting_orders.push(RestingOrder {
                engine_order_id: eid,
                group_id,
                strategy_id: strategy_id.to_string(),
                intent,
                remaining_qty: req_q,
                created_mono_ms: now_mono_ms,
            });
            return OrderStatusReport {
                engine_order_id: eid,
                client_order_id: c_oid,
                group_id,
                strategy_id: strategy_id.to_string(),
                contract_id: cid,
                side,
                state: OrderLifecycleState::Accepted,
                requested_qty: req_q,
                filled_qty: 0.0,
                avg_fill_price: 0.0,
                fee_paid_usd: 0.0,
                reason: "Resting on book".to_string(),
                ts_ms: now_mono_ms,
            };
        }

        // Immediate L2 depth-swept execution
        if let Some((vwap, filled_q)) = book.sweep_vwap(intent.side, intent.qty) {
            if let Some(lmt) = intent.limit_price {
                let worse = match intent.side {
                    Side::Buy => vwap > lmt * 1.0001,
                    Side::Sell => vwap < lmt * 0.9999,
                };
                if worse {
                    return OrderStatusReport {
                        engine_order_id: eid,
                        client_order_id: intent.client_order_id,
                        group_id,
                        strategy_id: strategy_id.to_string(),
                        contract_id: intent.contract_id,
                        side: intent.side,
                        state: OrderLifecycleState::Cancelled,
                        requested_qty: intent.qty,
                        filled_qty: 0.0,
                        avg_fill_price: 0.0,
                        fee_paid_usd: 0.0,
                        reason: "IOC limit price protection".to_string(),
                        ts_ms: now_mono_ms,
                    };
                }
            }
            let (ad_val, ticket_comm) = cspec.compute_fee_breakdown(filled_q, vwap, false);
            let fee_usd = ad_val + ticket_comm;
            let market_ts_ms = if book.exchange_ts_ms > 0 {
                book.exchange_ts_ms
            } else {
                now_mono_ms
            };
            let books_ref = &self.books;
            let contracts_ref = &self.contracts;
            if let Some(led) = self.ledgers.get_mut(strategy_id) {
                led.apply_fill_with_context(
                    intent.contract_id,
                    &cspec.symbol,
                    intent.side,
                    filled_q,
                    vwap,
                    fee_usd,
                    ticket_comm,
                    cspec.multiplier,
                    market_ts_ms,
                    None,
                );
                led.refresh_drawdown_and_exposure(books_ref, contracts_ref);
            }
            let st = if filled_q + 1e-9 >= intent.qty {
                OrderLifecycleState::Filled
            } else {
                OrderLifecycleState::PartiallyFilled
            };
            let rep = OrderStatusReport {
                engine_order_id: eid,
                client_order_id: intent.client_order_id,
                group_id,
                strategy_id: strategy_id.to_string(),
                contract_id: intent.contract_id,
                side: intent.side,
                state: st,
                requested_qty: intent.qty,
                filled_qty: filled_q,
                avg_fill_price: vwap,
                fee_paid_usd: fee_usd,
                reason: format!("L2 VWAP taker fill ({:?} mode)", self.mode),
                ts_ms: now_mono_ms,
            };
            self.write_audit(now_mono_ms, "taker_fill", strategy_id, serde_json::json!(rep));
            rep
        } else {
            OrderStatusReport {
                engine_order_id: eid,
                client_order_id: intent.client_order_id,
                group_id,
                strategy_id: strategy_id.to_string(),
                contract_id: intent.contract_id,
                side: intent.side,
                state: OrderLifecycleState::Cancelled,
                requested_qty: intent.qty,
                filled_qty: 0.0,
                avg_fill_price: 0.0,
                fee_paid_usd: 0.0,
                reason: "No opposing L2 liquidity".to_string(),
                ts_ms: now_mono_ms,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn sample_contracts() -> Vec<ContractSpec> {
        vec![
            ContractSpec {
                contract_id: 101,
                venue: "KRAKEN".into(),
                symbol: "XXBTZUSD".into(),
                sec_type: SecurityType::Spot,
                currency: "USD".into(),
                expiry: None,
                strike: None,
                option_right: None,
                multiplier: 1.0,
                taker_fee_bps: 10.0,
                maker_fee_bps: 4.0,
                min_commission_usd: 0.0,
                per_share_commission_usd: 0.0,
            },
            ContractSpec {
                contract_id: 102,
                venue: "BITSTAMP".into(),
                symbol: "BTCUSD".into(),
                sec_type: SecurityType::Spot,
                currency: "USD".into(),
                expiry: None,
                strike: None,
                option_right: None,
                multiplier: 1.0,
                taker_fee_bps: 10.0,
                maker_fee_bps: 4.0,
                min_commission_usd: 0.0,
                per_share_commission_usd: 0.0,
            },
        ]
    }

    fn make_book(cid: u32, bid: f64, bid_sz: f64, ask: f64, ask_sz: f64, mono_ms: u64) -> OrderBookSnapshot {
        OrderBookSnapshot {
            contract_id: cid,
            venue: "TEST".into(),
            symbol: "BTCUSD".into(),
            exchange_ts_ms: 1_700_000_000_000,
            recv_mono_ms: mono_ms,
            bids: vec![
                BookLevel { price: bid, size: bid_sz },
                BookLevel { price: bid - 10.0, size: bid_sz * 2.0 },
            ],
            asks: vec![
                BookLevel { price: ask, size: ask_sz },
                BookLevel { price: ask + 10.0, size: ask_sz * 2.0 },
            ],
            bar_ohlc: None,
        }
    }

    #[test]
    fn test_l2_sweep_vwap_independent_sides() {
        let book = make_book(101, 95_000.0, 0.5, 95_020.0, 1.0, 10);
        // Sweeping 1.5 BTC on Buy takes 1.0 @ 95020 + 0.5 @ 95030 = 142535 / 1.5 = 95023.333333
        let (buy_vwap, buy_qty) = book.sweep_vwap(Side::Buy, 1.5).unwrap();
        assert!((buy_qty - 1.5).abs() < 1e-9);
        assert!((buy_vwap - 95_023.33333333).abs() < 1e-4);

        // Selling 1.0 BTC sweeps independent bid depth (0.5 @ 95000 + 0.5 @ 94990 = 94995.0)
        let (sell_vwap, sell_qty) = book.sweep_vwap(Side::Sell, 1.0).unwrap();
        assert!((sell_qty - 1.0).abs() < 1e-9);
        assert!((sell_vwap - 94_995.0).abs() < 1e-6);
    }

    #[test]
    fn test_atomic_group_eliminates_legging_risk_when_second_leg_thin() {
        let mut coord = ExecutionCoordinator::new(ExecutionMode::Paper, sample_contracts(), None).unwrap();
        coord.register_strategy_limits("arb", StrategyRiskLimits::default());
        coord.on_market_book(make_book(101, 94_900.0, 1.0, 94_920.0, 1.0, 100), 100);
        // Second venue has tiny bid liquidity (0.05 + 0.10 = 0.15 BTC < requested 0.40 BTC)
        coord.on_market_book(make_book(102, 95_200.0, 0.05, 95_220.0, 0.05, 100), 100);

        let reps = coord.process_strategy_action(
            "arb",
            StrategyAction::SubmitAtomicGroup {
                group_id: 42,
                hedge_on_partial: true,
                legs: vec![
                    OrderIntent {
                        client_order_id: 1,
                        contract_id: 101,
                        side: Side::Buy,
                        order_type: OrderType::Ioc,
                        qty: 0.40,
                        limit_price: Some(94_950.0),
                        ttl_ms: None,
                        tag: "leg1".into(),
                    },
                    OrderIntent {
                        client_order_id: 2,
                        contract_id: 102,
                        side: Side::Sell,
                        order_type: OrderType::Ioc,
                        qty: 0.40,
                        limit_price: Some(95_150.0),
                        ttl_ms: None,
                        tag: "leg2".into(),
                    },
                ],
            },
            105,
        );

        assert_eq!(reps.len(), 2);
        assert_eq!(reps[0].filled_qty, 0.0);
        assert_eq!(reps[1].filled_qty, 0.0);
        // Zero unhedged leg exposure on contract 101!
        let pos_101 = coord.ledgers["arb"].positions_by_contract.get(&101).copied().unwrap_or(0.0);
        assert_eq!(pos_101, 0.0);
    }

    #[test]
    fn test_pre_trade_risk_gate_and_ttl_auto_expiry() {
        let mut coord = ExecutionCoordinator::new(ExecutionMode::Paper, sample_contracts(), None).unwrap();
        coord.register_strategy_limits(
            "mm",
            StrategyRiskLimits {
                max_order_notional_usd: 10_000.0,
                max_position_notional_usd: 20_000.0,
                max_daily_drawdown_usd: 1_000.0,
                max_orders_per_sec: 5,
                max_quote_age_ms: 1_000,
            },
        );
        coord.on_market_book(make_book(101, 95_000.0, 1.0, 95_020.0, 1.0, 100), 100);

        // 1. Oversized order ($47,500 > $10,000 cap) is vetoed
        let r_big = coord.process_strategy_action(
            "mm",
            StrategyAction::SubmitSingle {
                order: OrderIntent {
                    client_order_id: 10,
                    contract_id: 101,
                    side: Side::Buy,
                    order_type: OrderType::Ioc,
                    qty: 0.50,
                    limit_price: Some(95_050.0),
                    ttl_ms: None,
                    tag: "oversized".into(),
                },
            },
            110,
        );
        assert_eq!(r_big[0].state, OrderLifecycleState::Rejected);

        // 2. Passive PostOnly order rests, then auto-expires after ttl_ms = 250ms
        let r_rest = coord.process_strategy_action(
            "mm",
            StrategyAction::SubmitSingle {
                order: OrderIntent {
                    client_order_id: 11,
                    contract_id: 101,
                    side: Side::Buy,
                    order_type: OrderType::PostOnly,
                    qty: 0.05,
                    limit_price: Some(94_990.0),
                    ttl_ms: Some(250),
                    tag: "maker_quote".into(),
                },
            },
            120,
        );
        assert_eq!(r_rest[0].state, OrderLifecycleState::Accepted);
        assert_eq!(coord.resting_orders.len(), 1);

        let expired = coord.on_market_book(make_book(101, 95_000.0, 1.0, 95_020.0, 1.0, 400), 400);
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].state, OrderLifecycleState::ExpiredTtl);
        assert!(coord.resting_orders.is_empty());
    }

    #[test]
    fn test_quant_model_lock_tamper_and_bound_detection() {
        let mut params = BTreeMap::new();
        params.insert("min_net_edge_bps".to_string(), 8.0);
        let mut bounds = BTreeMap::new();
        bounds.insert("min_net_edge_bps".to_string(), [1.0, 80.0]);

        let mut lock = QuantModelLock {
            schema_version: 1,
            source_repository: "quant-builder".into(),
            exported_utc: "2026-12-17 00:00:00Z".into(),
            sha256_hash: "invalid_hash".into(),
            model_id: "MDL-FIN-CROSS-EXG-ARB".into(),
            problem_id: "PS-FIN-03".into(),
            theory_version: "v1.0".into(),
            title: "Test".into(),
            archetype_id: "ito_levy_jump_diffusion".into(),
            memory_regime: "markov".into(),
            lifecycle_status: "calibrated_empirical".into(),
            parameters: params,
            parameter_bounds: bounds,
        };
        // Bad SHA-256 must fail
        assert!(lock.verify_integrity().is_err());

        // Out-of-bounds parameter must fail even before hash check
        lock.parameters.insert("min_net_edge_bps".into(), 999.0);
        assert!(lock.verify_integrity().is_err());
    }

    #[test]
    fn test_investment_analytics_round_trip_blotter_sharpe_alpha_and_persistence() {
        let contracts = vec![ContractSpec {
            contract_id: 201,
            venue: "YAHOO235".into(),
            symbol: "SPY".into(),
            sec_type: SecurityType::Equity,
            currency: "USD".into(),
            expiry: None,
            strike: None,
            option_right: None,
            multiplier: 1.0,
            taker_fee_bps: 1.5,
            maker_fee_bps: 0.5,
            min_commission_usd: 1.0,
            per_share_commission_usd: 0.005,
        }];
        let mut coord = ExecutionCoordinator::new(ExecutionMode::Paper, contracts, None).unwrap();
        let cfg = StrategyBundleConfig {
            strategy_id: "test_eq_sleeve".into(),
            binary_name: "test_eq_sleeve".into(),
            enabled: true,
            contract_ids: vec![201],
            quant_builder_model_id: Some("MDL-FIN-235-PORTFOLIO".into()),
            allocated_capital_usd: 100_000.0,
            max_order_notional_usd: 50_000.0,
            max_position_notional_usd: 80_000.0,
            max_daily_drawdown_usd: 10_000.0,
            max_orders_per_sec: 25,
            params: serde_json::json!({}),
        };
        coord.configure_strategy_profile(&cfg, StrategyRiskLimits::default(), None);

        let base_ts: u64 = 1_765_000_000_000;
        let emit_bar = |coord: &mut ExecutionCoordinator, bar_idx: u64, mid: f64| {
            let ts = base_ts + bar_idx * 300_000; // 5m bars
            coord.on_market_book(
                OrderBookSnapshot {
                    contract_id: 201,
                    venue: "YAHOO235".into(),
                    symbol: "SPY".into(),
                    exchange_ts_ms: ts,
                    recv_mono_ms: ts,
                    bids: vec![BookLevel { price: mid - 0.02, size: 10_000.0 }],
                    asks: vec![BookLevel { price: mid + 0.02, size: 10_000.0 }],
                    bar_ohlc: Some([mid, mid + 0.1, mid - 0.1, mid]),
                },
                ts,
            );
            ts
        };

        // Bar 0: SPY @ $500.00 -> Buy 50 shares
        let t0 = emit_bar(&mut coord, 0, 500.0);
        coord.process_strategy_action(
            "test_eq_sleeve",
            StrategyAction::SubmitSingle {
                order: OrderIntent {
                    client_order_id: 1,
                    contract_id: 201,
                    side: Side::Buy,
                    order_type: OrderType::Ioc,
                    qty: 50.0,
                    limit_price: Some(500.50),
                    ttl_ms: None,
                    tag: "open_long".into(),
                },
            },
            t0,
        );

        // Bars 1..6: SPY climbs to $510.00 -> Sell 50 shares (winning round-trip)
        for k in 1..6 {
            emit_bar(&mut coord, k, 500.0 + (k as f64) * 2.0);
        }
        let t6 = emit_bar(&mut coord, 6, 512.0);
        coord.process_strategy_action(
            "test_eq_sleeve",
            StrategyAction::SubmitSingle {
                order: OrderIntent {
                    client_order_id: 2,
                    contract_id: 201,
                    side: Side::Sell,
                    order_type: OrderType::Ioc,
                    qty: 50.0,
                    limit_price: Some(511.50),
                    ttl_ms: None,
                    tag: "close_long".into(),
                },
            },
            t6,
        );

        // Bars 7..10: SPY drops heavily to $480.00 while strategy sits flat -> Strategy beats Buy & Hold!
        for k in 7..=10 {
            emit_bar(&mut coord, k, 512.0 - ((k - 6) as f64) * 8.0);
        }

        let rep = coord
            .strategy_investment_report("test_eq_sleeve", base_ts + 10 * 300_000)
            .unwrap();
        assert_eq!(rep.trade_stats.closed_round_trips, 1);
        assert_eq!(rep.trade_stats.winning_trades, 1);
        assert!((rep.trade_stats.win_rate_pct - 100.0).abs() < 1e-6);
        assert!(rep.running_net_pnl_usd > 550.0);
        assert!(rep.buy_and_hold_pnl_usd < -3_500.0);
        assert!(rep.net_alpha_vs_buy_and_hold_usd > 4_000.0);
        assert!(rep.trade_stats.annualized_sharpe > 0.0);
        assert!(!rep.equity_curve.is_empty());
        assert_eq!(rep.recent_closed_trades.len(), 1);
        assert_eq!(rep.recent_closed_trades[0].hold_duration_ms, 6 * 300_000);

        // Verify Prometheus rendering and atomic JSON persistence round-trip
        let prom = coord.render_prometheus_metrics(base_ts + 10 * 300_000);
        assert!(prom.contains("arbiter_strategy_sharpe_ratio{strategy=\"test_eq_sleeve\""));

        let tmp_ledger = std::env::temp_dir().join(format!("arbiter_ledger_test_{}.json", std::process::id()));
        coord.save_ledger_snapshot(&tmp_ledger).unwrap();
        let mut coord2 = ExecutionCoordinator::new(ExecutionMode::Paper, Vec::new(), None).unwrap();
        assert!(coord2.load_ledger_snapshot(&tmp_ledger).unwrap());
        let _ = fs::remove_file(&tmp_ledger);
        assert_eq!(coord2.ledgers["test_eq_sleeve"].closed_round_trips, 1);
        assert!(rep.capital_efficiency.mechanical_min_cash_portfolio_usd > 450.0);
        assert!(rep.capital_efficiency.min_dma_fee_efficient_portfolio_usd > 20_000.0);
    }

    #[test]
    fn test_shadow_warmup_epoch_timestamps_never_poison_live_rate_limiter() {
        let mut coord = ExecutionCoordinator::new(ExecutionMode::Shadow, sample_contracts(), None).unwrap();
        coord.register_strategy_limits(
            "eq_live",
            StrategyRiskLimits {
                max_order_notional_usd: 50_000.0,
                max_position_notional_usd: 150_000.0,
                max_daily_drawdown_usd: 10_000.0,
                max_orders_per_sec: 3,
                max_quote_age_ms: 8_000,
            },
        );
        // 1. Historical Shadow warmup with 1.8e12 UTC epoch timestamps
        for k in 0..20u64 {
            let epoch_ms = 1_797_500_000_000 + k * 300_000;
            coord.on_market_book(make_book(101, 95_000.0, 2.0, 95_020.0, 2.0, epoch_ms), epoch_ms);
            let reps = coord.process_strategy_action(
                "eq_live",
                StrategyAction::SubmitSingle {
                    order: OrderIntent {
                        client_order_id: k + 1,
                        contract_id: 101,
                        side: Side::Buy,
                        order_type: OrderType::Ioc,
                        qty: 0.01,
                        limit_price: None,
                        ttl_ms: None,
                        tag: "warmup_sig".into(),
                    },
                },
                epoch_ms,
            );
            assert_eq!(reps[0].state, OrderLifecycleState::Accepted);
        }

        // 2. Transition to live Paper mode with small Instant::elapsed() monotonic timestamps (1_500..25_000 ms)
        coord.mode = ExecutionMode::Paper;
        coord.anchor_forward_inception(1_797_600_000_000);
        for step in 0..10u64 {
            let mono_ms = 1_500 + step * 2_000; // 1 order every 2 seconds (well under 3/sec cap)
            coord.on_market_book(make_book(101, 95_000.0, 2.0, 95_020.0, 2.0, mono_ms), mono_ms);
            let side = if step % 2 == 0 { Side::Buy } else { Side::Sell };
            let reps = coord.process_strategy_action(
                "eq_live",
                StrategyAction::SubmitSingle {
                    order: OrderIntent {
                        client_order_id: 100 + step,
                        contract_id: 101,
                        side,
                        order_type: OrderType::Ioc,
                        qty: 0.01,
                        limit_price: None,
                        ttl_ms: None,
                        tag: "live_sig".into(),
                    },
                },
                mono_ms,
            );
            assert_eq!(reps[0].state, OrderLifecycleState::Filled, "step {step} falsely vetoed");
        }
        assert_eq!(coord.ledgers["eq_live"].rejected_orders, 0);
    }
}
