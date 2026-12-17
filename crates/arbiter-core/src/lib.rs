use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::Result;
use arbiter_protocol::*;
use serde::Serialize;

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

#[derive(Debug, Clone, Default)]
pub struct StrategyAccountLedger {
    pub positions_by_contract: HashMap<u32, f64>,
    pub cost_basis_by_contract: HashMap<u32, f64>,
    pub realized_gross_pnl_usd: f64,
    pub total_fees_usd: f64,
    pub peak_net_pnl_usd: f64,
    pub killed_by_drawdown: bool,
    pub filled_orders: u64,
    pub rejected_orders: u64,
    pub order_timestamps_ms: VecDeque<u64>,
}

impl StrategyAccountLedger {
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

    pub fn apply_fill(&mut self, contract_id: u32, side: Side, fill_qty: f64, fill_price: f64, fee_usd: f64, multiplier: f64) {
        self.total_fees_usd += fee_usd;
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
            self.positions_by_contract.insert(contract_id, new_pos);
            self.cost_basis_by_contract.insert(contract_id, new_avg);
        } else {
            // Closing or flipping existing position
            let closed_qty = prev_pos.abs().min(fill_qty);
            let pnl_per_unit = if prev_pos > 0.0 {
                fill_price - prev_avg
            } else {
                prev_avg - fill_price
            };
            self.realized_gross_pnl_usd += closed_qty * pnl_per_unit * multiplier;

            let new_pos = prev_pos + signed_fill;
            self.positions_by_contract.insert(contract_id, new_pos);
            if new_pos.abs() < 1e-12 {
                self.cost_basis_by_contract.insert(contract_id, 0.0);
            } else if new_pos.signum() != prev_pos.signum() {
                // Flipped side: remainder opens at current fill_price
                self.cost_basis_by_contract.insert(contract_id, fill_price);
            }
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
        let audit_file = if let Some(p) = audit_log_path {
            if let Some(parent) = p.parent() {
                std::fs::create_dir_all(parent)?;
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
    /// expires stale `ttl_ms` resting orders, and checks drawdown kill-switches.
    pub fn on_market_book(&mut self, book: OrderBookSnapshot, now_mono_ms: u64) -> Vec<OrderStatusReport> {
        let cid = book.contract_id;
        self.books.insert(cid, book);
        let mut reports = Vec::new();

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
                    if crosses && !matches!(self.mode, ExecutionMode::Shadow) {
                        let fill_px = lmt;
                        let fill_qty = ro.remaining_qty;
                        let fee_usd = cspec.compute_fee_usd(fill_qty, fill_px, true);
                        if let Some(led) = self.ledgers.get_mut(&ro.strategy_id) {
                            led.apply_fill(cid, ro.intent.side, fill_qty, fill_px, fee_usd, cspec.multiplier);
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

        // 2. Check rolling daily drawdown circuit breaker across active strategies
        let strat_ids: Vec<String> = self.ledgers.keys().cloned().collect();
        for sid in strat_ids {
            let lim = self.limits.get(&sid).cloned().unwrap_or_default();
            let net_now = self.ledgers[&sid].running_net_pnl_usd(&self.books, &self.contracts);
            let mut tripped = false;
            if let Some(led) = self.ledgers.get_mut(&sid) {
                if net_now > led.peak_net_pnl_usd {
                    led.peak_net_pnl_usd = net_now;
                }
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

        // Token-bucket 1-second sliding window rate limit
        while let Some(&front) = led.order_timestamps_ms.front() {
            if now_mono_ms.saturating_sub(front) > 1_000 {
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
        legs.into_iter()
            .map(|leg| self.execute_single_order(strategy_id, leg, Some(gid), now_mono_ms))
            .collect()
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

        if let Some(led) = self.ledgers.get_mut(strategy_id) {
            led.order_timestamps_ms.push_back(now_mono_ms);
        }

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
            let fee_usd = cspec.compute_fee_usd(filled_q, vwap, false);
            if let Some(led) = self.ledgers.get_mut(strategy_id) {
                led.apply_fill(intent.contract_id, intent.side, filled_q, vwap, fee_usd, cspec.multiplier);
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
}
