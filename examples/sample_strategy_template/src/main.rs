//! Reference Sample Strategy Template for Arbiter (`sample_strategy_template`)
//!
//! This open-source example contains ZERO proprietary trading alpha. Its purpose is to demonstrate
//! every single feature of `arbiter-sdk` and `arbiter-protocol` in one self-contained binary:
//!
//! 1. Lifecycle & Configuration (`on_init`, `on_model_hot_reload`, `on_shutdown`):
//!    - Reading `ContractSpec` metadata, `[params]` from `strategy.toml`, and optional SHA-256-locked
//!      model parameters (`QuantModelLock`) with hot-reload support.
//! 2. Market Data & Microstructure Helpers (`on_order_book`, `on_trade`):
//!    - `book.mid_price()`, `book.spread_bps()`, and L2 depth-swept `book.sweep_vwap(Side, qty)`.
//!    - Signed trade-flow tracking on `TradeTick` prints.
//! 3. Full Action & Order-Type Coverage:
//!    - `StrategyAction::EmitTelemetry` (structured metrics logged to Arbiter's JSONL audit stream)
//!    - `StrategyAction::SubmitSingle` with `OrderType::PostOnly` + `ttl_ms` auto-expiry
//!    - `StrategyAction::CancelOrder` (targeted cancel by `engine_order_id` when mid-price drifts)
//!    - `StrategyAction::SubmitSingle` with `OrderType::Ioc` (inventory flattening sweep)
//!    - `StrategyAction::SubmitAtomicGroup` (simultaneous 2-leg L2-verified atomic IOC execution)
//!    - `StrategyAction::CancelAllForStrategy` (account-balance circuit guard)
//! 4. Execution & Balance Feedback (`on_order_update`, `on_account_update`):
//!    - Handling `Accepted`, `PartiallyFilled`, `Filled`, `Cancelled`, `Rejected`, and `ExpiredTtl`.

use std::collections::HashMap;

use anyhow::Result;
use arbiter_sdk::*;

struct FullFeatureSampleStrategy {
    // Configured contracts (primary contract for maker/IOC demo; optional secondary contract for 2-leg atomic group demo)
    primary_cid: Option<u32>,
    secondary_cid: Option<u32>,
    contracts: HashMap<u32, ContractSpec>,
    books: HashMap<u32, OrderBookSnapshot>,

    // Tunable toy parameters (from `strategy.toml` `[params]` or optional `model_lock.json`)
    maker_offset_bps: f64,
    maker_clip_qty: f64,
    maker_ttl_ms: u64,
    atomic_demo_spread_bps: f64,
    min_available_cash_usd: f64,
    telemetry_interval_ticks: u64,

    // Runtime state tracked across callbacks
    ticks_seen: u64,
    signed_trade_flow: f64,
    local_positions: HashMap<u32, f64>,
    resting_bid_engine_id: Option<(u64, f64)>,
    available_cash_usd: f64,
    next_client_order_id: u64,
    next_atomic_group_id: u64,
}

impl Default for FullFeatureSampleStrategy {
    fn default() -> Self {
        Self {
            primary_cid: None,
            secondary_cid: None,
            contracts: HashMap::new(),
            books: HashMap::new(),
            maker_offset_bps: 18.0,
            maker_clip_qty: 0.05,
            maker_ttl_ms: 250,
            atomic_demo_spread_bps: 35.0,
            min_available_cash_usd: 1_000.0,
            telemetry_interval_ticks: 10,
            ticks_seen: 0,
            signed_trade_flow: 0.0,
            local_positions: HashMap::new(),
            resting_bid_engine_id: None,
            available_cash_usd: 100_000.0,
            next_client_order_id: 1,
            next_atomic_group_id: 1,
        }
    }
}

impl FullFeatureSampleStrategy {
    fn apply_model_parameters(&mut self, lock: &QuantModelLock) {
        self.maker_offset_bps = lock.param_or("maker_offset_bps", self.maker_offset_bps);
        self.atomic_demo_spread_bps =
            lock.param_or("atomic_demo_spread_bps", self.atomic_demo_spread_bps);
    }

    fn alloc_client_oid(&mut self) -> u64 {
        let id = self.next_client_order_id;
        self.next_client_order_id += 1;
        id
    }
}

impl StrategyKernel for FullFeatureSampleStrategy {
    fn version(&self) -> &'static str {
        "2.0.0-sample-template"
    }

    fn on_init(&mut self, ctx: &StrategyInitContext) -> Result<()> {
        for (idx, c) in ctx.contracts.iter().enumerate() {
            if idx == 0 {
                self.primary_cid = Some(c.contract_id);
            } else if idx == 1 {
                self.secondary_cid = Some(c.contract_id);
            }
            self.contracts.insert(c.contract_id, c.clone());
        }

        // 1. Load custom parameters from `[params]` in `strategy.toml`
        if let Some(v) = ctx.params.get("maker_offset_bps").and_then(|x| x.as_f64()) {
            self.maker_offset_bps = v.max(1.0);
        }
        if let Some(v) = ctx.params.get("maker_clip_qty").and_then(|x| x.as_f64()) {
            self.maker_clip_qty = v.max(0.0001);
        }
        if let Some(v) = ctx.params.get("maker_ttl_ms").and_then(|x| x.as_u64()) {
            self.maker_ttl_ms = v.max(50);
        }
        if let Some(v) = ctx.params.get("atomic_demo_spread_bps").and_then(|x| x.as_f64()) {
            self.atomic_demo_spread_bps = v.max(5.0);
        }
        if let Some(v) = ctx.params.get("telemetry_interval_ticks").and_then(|x| x.as_u64()) {
            self.telemetry_interval_ticks = v.max(1);
        }

        // 2. Optionally override parameters from a SHA-256-verified `model_lock.json`
        if let Some(ref lock) = ctx.model_lock {
            self.apply_model_parameters(lock);
        }

        Ok(())
    }

    fn on_model_hot_reload(&mut self, model_lock: &QuantModelLock) -> Result<()> {
        // Triggered live with zero process downtime whenever `model_lock.json` is updated on disk
        self.apply_model_parameters(model_lock);
        Ok(())
    }

    fn on_account_update(&mut self, account: &AccountBalanceSnapshot) {
        if account.currency == "USD" {
            self.available_cash_usd = account.available;
        }
    }

    fn on_trade(&mut self, trade: &TradeTick, _actions: &mut Vec<StrategyAction>) {
        // Exponentially decaying signed aggressor volume imbalance
        let signed_vol = match trade.aggressor_side {
            Side::Buy => trade.size,
            Side::Sell => -trade.size,
        };
        self.signed_trade_flow = 0.90 * self.signed_trade_flow + 0.10 * signed_vol;
    }

    fn on_order_update(&mut self, report: &OrderStatusReport, _actions: &mut Vec<StrategyAction>) {
        match report.state {
            OrderLifecycleState::Accepted => {
                // Track resting PostOnly bid so we can demonstrate targeted `CancelOrder` if price moves
                if Some(report.contract_id) == self.primary_cid && report.side == Side::Buy {
                    if let Some(mid) = self.books.get(&report.contract_id).and_then(|b| b.mid_price()) {
                        self.resting_bid_engine_id = Some((report.engine_order_id, mid));
                    }
                }
            }
            OrderLifecycleState::PartiallyFilled | OrderLifecycleState::Filled => {
                let delta = match report.side {
                    Side::Buy => report.filled_qty,
                    Side::Sell => -report.filled_qty,
                };
                *self.local_positions.entry(report.contract_id).or_insert(0.0) += delta;
                if matches!(report.state, OrderLifecycleState::Filled) {
                    if let Some((eid, _)) = self.resting_bid_engine_id {
                        if eid == report.engine_order_id {
                            self.resting_bid_engine_id = None;
                        }
                    }
                }
            }
            OrderLifecycleState::Cancelled
            | OrderLifecycleState::Rejected
            | OrderLifecycleState::ExpiredTtl => {
                if let Some((eid, _)) = self.resting_bid_engine_id {
                    if eid == report.engine_order_id {
                        self.resting_bid_engine_id = None;
                    }
                }
            }
        }
    }

    fn on_order_book(&mut self, book: &OrderBookSnapshot, actions: &mut Vec<StrategyAction>) {
        self.ticks_seen += 1;
        self.books.insert(book.contract_id, book.clone());

        // Guard: if available cash falls below safety floor, flush resting orders via `CancelAllForStrategy`
        if self.available_cash_usd < self.min_available_cash_usd {
            actions.push(StrategyAction::CancelAllForStrategy);
            return;
        }

        let Some(mid) = book.mid_price() else {
            return;
        };

        // Feature A: Structured telemetry (`StrategyAction::EmitTelemetry`)
        if self.ticks_seen % self.telemetry_interval_ticks == 0 {
            let spread_bps = book.spread_bps().unwrap_or(0.0);
            let pos = self.local_positions.get(&book.contract_id).copied().unwrap_or(0.0);
            actions.push(StrategyAction::EmitTelemetry {
                metric: format!("sample.spread_bps.{}", book.symbol),
                value: spread_bps,
                note: format!(
                    "mid={:.4} pos={:.4} flow={:+.4}",
                    mid, pos, self.signed_trade_flow
                ),
            });
        }

        // Feature B: Single-contract passive `PostOnly` maker quote + targeted `CancelOrder` + `Ioc` flatten
        if Some(book.contract_id) == self.primary_cid {
            let cur_pos = self.local_positions.get(&book.contract_id).copied().unwrap_or(0.0);

            // 1. If a resting demo bid exists and mid-price drifted > 10 bps, cancel it explicitly by `engine_order_id`
            if let Some((engine_order_id, ref_mid)) = self.resting_bid_engine_id {
                let drift_bps = ((mid - ref_mid).abs() / ref_mid) * 10_000.0;
                if drift_bps > 10.0 {
                    actions.push(StrategyAction::CancelOrder { engine_order_id });
                    self.resting_bid_engine_id = None;
                }
            }

            // 2. If holding positive demo inventory, flatten via an immediate-or-cancel (`OrderType::Ioc`) sell
            if cur_pos >= self.maker_clip_qty {
                if let Some((bid_vwap, _)) = book.sweep_vwap(Side::Sell, cur_pos) {
                    let cid = self.alloc_client_oid();
                    actions.push(StrategyAction::SubmitSingle {
                        order: OrderIntent {
                            client_order_id: cid,
                            contract_id: book.contract_id,
                            side: Side::Sell,
                            order_type: OrderType::Ioc,
                            qty: cur_pos,
                            limit_price: Some(bid_vwap * 0.999),
                            ttl_ms: None,
                            tag: "sample_ioc_flatten".to_string(),
                        },
                    });
                }
            } else if self.resting_bid_engine_id.is_none() && self.ticks_seen % 5 == 0 {
                // 3. Otherwise post a passive `PostOnly` maker bid with automatic `ttl_ms` expiry
                let bid_px = mid * (1.0 - self.maker_offset_bps / 10_000.0);
                let cid = self.alloc_client_oid();
                actions.push(StrategyAction::SubmitSingle {
                    order: OrderIntent {
                        client_order_id: cid,
                        contract_id: book.contract_id,
                        side: Side::Buy,
                        order_type: OrderType::PostOnly,
                        qty: self.maker_clip_qty,
                        limit_price: Some((bid_px * 100.0).round() / 100.0),
                        ttl_ms: Some(self.maker_ttl_ms),
                        tag: "sample_post_only_ttl".to_string(),
                    },
                });
            }
        }

        // Feature C: Simultaneous 2-Leg `SubmitAtomicGroup` using symmetric L2 `sweep_vwap` depth verification
        if let (Some(c1), Some(c2)) = (self.primary_cid, self.secondary_cid) {
            if book.contract_id == c2 {
                if let (Some(b1), Some(b2)) = (self.books.get(&c1), self.books.get(&c2)) {
                    let leg_pair = match (
                        b1.sweep_vwap(Side::Buy, self.maker_clip_qty),
                        b2.sweep_vwap(Side::Sell, self.maker_clip_qty),
                        b2.sweep_vwap(Side::Buy, self.maker_clip_qty),
                        b1.sweep_vwap(Side::Sell, self.maker_clip_qty),
                    ) {
                        (Some((ask_1, q1)), Some((bid_2, q2)), _, _)
                            if q1 >= self.maker_clip_qty
                                && q2 >= self.maker_clip_qty
                                && ((bid_2 - ask_1) / (0.5 * (ask_1 + bid_2))) * 10_000.0
                                    > self.atomic_demo_spread_bps =>
                        {
                            Some((c1, ask_1, c2, bid_2))
                        }
                        (_, _, Some((ask_2, q2)), Some((bid_1, q1)))
                            if q1 >= self.maker_clip_qty
                                && q2 >= self.maker_clip_qty
                                && ((bid_1 - ask_2) / (0.5 * (ask_2 + bid_1))) * 10_000.0
                                    > self.atomic_demo_spread_bps =>
                        {
                            Some((c2, ask_2, c1, bid_1))
                        }
                        _ => None,
                    };

                    if let Some((buy_cid, buy_px, sell_cid, sell_px)) = leg_pair {
                        let gid = self.next_atomic_group_id;
                        self.next_atomic_group_id += 1;
                        let oid1 = self.alloc_client_oid();
                        let oid2 = self.alloc_client_oid();
                        actions.push(StrategyAction::SubmitAtomicGroup {
                            group_id: gid,
                            hedge_on_partial: true,
                            legs: vec![
                                OrderIntent {
                                    client_order_id: oid1,
                                    contract_id: buy_cid,
                                    side: Side::Buy,
                                    order_type: OrderType::Ioc,
                                    qty: self.maker_clip_qty,
                                    limit_price: Some(buy_px * 1.0005),
                                    ttl_ms: None,
                                    tag: "sample_atomic_leg1_buy".to_string(),
                                },
                                OrderIntent {
                                    client_order_id: oid2,
                                    contract_id: sell_cid,
                                    side: Side::Sell,
                                    order_type: OrderType::Ioc,
                                    qty: self.maker_clip_qty,
                                    limit_price: Some(sell_px * 0.9995),
                                    ttl_ms: None,
                                    tag: "sample_atomic_leg2_sell".to_string(),
                                },
                            ],
                        });
                    }
                }
            }
        }
    }

    fn on_shutdown(&mut self) {
        // Optional clean teardown hook before the child process exits
    }
}

fn main() -> Result<()> {
    run_strategy_binary(FullFeatureSampleStrategy::default())
}
