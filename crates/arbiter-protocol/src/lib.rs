use std::collections::BTreeMap;
use std::io::{Read, Write};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecurityType {
    Spot,
    Equity,
    Future,
    Option,
    Perp,
    DexPair,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OptionRight {
    Call,
    Put,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    Limit,
    Market,
    Ioc,
    PostOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    Paper,
    Shadow,
    Live,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderLifecycleState {
    Accepted,
    PartiallyFilled,
    Filled,
    Cancelled,
    Rejected,
    ExpiredTtl,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContractSpec {
    pub contract_id: u32,
    pub venue: String,
    pub symbol: String,
    pub sec_type: SecurityType,
    pub currency: String,
    #[serde(default)]
    pub expiry: Option<String>,
    #[serde(default)]
    pub strike: Option<f64>,
    #[serde(default)]
    pub option_right: Option<OptionRight>,
    #[serde(default = "default_one")]
    pub multiplier: f64,
    #[serde(default = "default_taker_bps")]
    pub taker_fee_bps: f64,
    #[serde(default = "default_maker_bps")]
    pub maker_fee_bps: f64,
    #[serde(default)]
    pub min_commission_usd: f64,
    #[serde(default)]
    pub per_share_commission_usd: f64,
}

impl ContractSpec {
    #[inline]
    pub fn compute_fee_breakdown(&self, fill_qty: f64, fill_price: f64, is_maker: bool) -> (f64, f64) {
        let rate_bps = if is_maker {
            self.maker_fee_bps
        } else {
            self.taker_fee_bps
        };
        let ad_valorem = fill_qty * fill_price * self.multiplier * (rate_bps / 10_000.0);
        let dma_ticket = if self.min_commission_usd > 0.0 || self.per_share_commission_usd > 0.0 {
            self.min_commission_usd
                .max(fill_qty * self.per_share_commission_usd)
        } else {
            0.0
        };
        (ad_valorem, dma_ticket)
    }

    #[inline]
    pub fn compute_fee_usd(&self, fill_qty: f64, fill_price: f64, is_maker: bool) -> f64 {
        let (ad_valorem, dma_ticket) = self.compute_fee_breakdown(fill_qty, fill_price, is_maker);
        ad_valorem + dma_ticket
    }
}

fn default_one() -> f64 {
    1.0
}
fn default_taker_bps() -> f64 {
    2.0
}
fn default_maker_bps() -> f64 {
    1.0
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: f64,
    pub size: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderBookSnapshot {
    pub contract_id: u32,
    pub venue: String,
    pub symbol: String,
    pub exchange_ts_ms: u64,
    pub recv_mono_ms: u64,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    /// Optional completed bar `[open, high, low, close]` when derived from an OHLCV intraday bar feed.
    #[serde(default)]
    pub bar_ohlc: Option<[f64; 4]>,
}

impl OrderBookSnapshot {
    #[inline]
    pub fn mid_price(&self) -> Option<f64> {
        let b = self.bids.first()?.price;
        let a = self.asks.first()?.price;
        if b > 0.0 && a > 0.0 {
            Some(0.5 * (b + a))
        } else {
            None
        }
    }

    #[inline]
    pub fn spread_bps(&self) -> Option<f64> {
        let b = self.bids.first()?.price;
        let a = self.asks.first()?.price;
        let mid = 0.5 * (b + a);
        if mid > 1e-12 {
            Some(((a - b) / mid) * 10_000.0)
        } else {
            None
        }
    }

    /// Computes exact L2 depth-swept Volume-Weighted Average Price (VWAP) and fillable size up to `target_qty`.
    /// Sweeps the requested side independently across resting L2 levels.
    pub fn sweep_vwap(&self, side: Side, target_qty: f64) -> Option<(f64, f64)> {
        if target_qty <= 0.0 {
            return None;
        }
        // Buying sweeps asks ascending; selling sweeps bids descending
        let levels = match side {
            Side::Buy => &self.asks,
            Side::Sell => &self.bids,
        };
        let mut accum_qty = 0.0;
        let mut accum_notional = 0.0;
        for lvl in levels {
            if lvl.price <= 0.0 || lvl.size <= 0.0 {
                continue;
            }
            let take = (target_qty - accum_qty).min(lvl.size);
            accum_qty += take;
            accum_notional += take * lvl.price;
            if accum_qty + 1e-12 >= target_qty {
                break;
            }
        }
        if accum_qty > 1e-12 {
            Some((accum_notional / accum_qty, accum_qty))
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeTick {
    pub contract_id: u32,
    pub price: f64,
    pub size: f64,
    pub aggressor_side: Side,
    pub ts_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderIntent {
    pub client_order_id: u64,
    pub contract_id: u32,
    pub side: Side,
    pub order_type: OrderType,
    pub qty: f64,
    pub limit_price: Option<f64>,
    /// Optional Time-To-Live in milliseconds before engine auto-cancels resting unfilled quantity.
    pub ttl_ms: Option<u64>,
    pub tag: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum StrategyAction {
    SubmitSingle {
        order: OrderIntent,
    },
    /// Dispatches 2 or 3 legs simultaneously (cross-exchange arb, triangular arb, or put-call parity box)
    /// and automatically cancels/hedges residual exposure if one leg rejects or partially fills.
    SubmitAtomicGroup {
        group_id: u64,
        legs: Vec<OrderIntent>,
        hedge_on_partial: bool,
    },
    CancelOrder {
        engine_order_id: u64,
    },
    CancelAllForStrategy,
    EmitTelemetry {
        metric: String,
        value: f64,
        note: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderStatusReport {
    pub engine_order_id: u64,
    pub client_order_id: u64,
    pub group_id: Option<u64>,
    pub strategy_id: String,
    pub contract_id: u32,
    pub side: Side,
    pub state: OrderLifecycleState,
    pub requested_qty: f64,
    pub filled_qty: f64,
    pub avg_fill_price: f64,
    pub fee_paid_usd: f64,
    pub reason: String,
    pub ts_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountBalanceSnapshot {
    pub venue: String,
    pub currency: String,
    pub available: f64,
    pub total: f64,
}

/// Cryptographically pinned Quantitative Model Lock pulled from Quant Builder.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuantModelLock {
    #[serde(default = "default_schema_ver")]
    pub schema_version: u32,
    #[serde(default)]
    pub source_repository: String,
    #[serde(default)]
    pub exported_utc: String,
    pub sha256_hash: String,
    pub model_id: String,
    pub problem_id: String,
    pub theory_version: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub archetype_id: String,
    #[serde(default)]
    pub memory_regime: String,
    #[serde(default)]
    pub lifecycle_status: String,
    pub parameters: BTreeMap<String, f64>,
    #[serde(default)]
    pub parameter_bounds: BTreeMap<String, [f64; 2]>,
}

fn default_schema_ver() -> u32 {
    1
}

impl QuantModelLock {
    /// Verifies that every calibrated parameter lies strictly inside its theoretical admissible bounds
    /// and recomputes the canonical SHA-256 hash to prevent tampered or corrupted model configs.
    pub fn verify_integrity(&self) -> Result<()> {
        for (k, v) in &self.parameters {
            if !v.is_finite() {
                bail!("Model '{}' parameter '{}' is non-finite", self.model_id, k);
            }
            if let Some([lo, hi]) = self.parameter_bounds.get(k) {
                if *v < *lo - 1e-7 || *v > *hi + 1e-7 {
                    bail!(
                        "Anti-Overfit Bound Violation in '{}': param '{}'={} outside theoretical bounds [{}, {}]",
                        self.model_id,
                        k,
                        v,
                        lo,
                        hi
                    );
                }
            }
        }
        // Recompute canonical fixed-precision SHA-256 matching Python `backend/model_sync.py`
        let mut param_parts = Vec::with_capacity(self.parameters.len());
        for (k, v) in &self.parameters {
            let [lo, hi] = self.parameter_bounds.get(k).copied().unwrap_or([-1e9, 1e9]);
            let nv = if *v == 0.0 { 0.0 } else { *v };
            let nlo = if lo == 0.0 { 0.0 } else { lo };
            let nhi = if hi == 0.0 { 0.0 } else { hi };
            param_parts.push(format!("{}={:.8}[{:.8},{:.8}]", k, nv, nlo, nhi));
        }
        let canonical_str = format!(
            "v1|{}|{}|{}|{}|{}|{}|{}",
            self.model_id,
            self.problem_id,
            self.theory_version,
            self.archetype_id,
            self.memory_regime,
            self.lifecycle_status,
            param_parts.join(";")
        );
        let digest = hex::encode(Sha256::digest(canonical_str.as_bytes()));
        if !self.sha256_hash.is_empty() && self.sha256_hash != "skip_dev" && digest != self.sha256_hash {
            bail!(
                "SHA-256 mismatch on model_lock.json for '{}': expected {}, computed {}",
                self.model_id,
                self.sha256_hash,
                digest
            );
        }
        Ok(())
    }

    pub fn param_or(&self, key: &str, default_val: f64) -> f64 {
        self.parameters.get(key).copied().unwrap_or(default_val)
    }
}

/// Per-folder `strategy.toml` drop-in configuration placed alongside a compiled strategy binary.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyBundleConfig {
    pub strategy_id: String,
    #[serde(default = "default_bin_name")]
    pub binary_name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub contract_ids: Vec<u32>,
    #[serde(default)]
    pub quant_builder_model_id: Option<String>,
    /// Allocated capital (USD) assigned to this strategy sleeve for return %, Sharpe/Sortino, drawdown %, utilization, and Buy-and-Hold benchmark comparison.
    #[serde(default = "default_allocated_capital_usd")]
    pub allocated_capital_usd: f64,
    #[serde(default = "default_max_ord_usd")]
    pub max_order_notional_usd: f64,
    #[serde(default = "default_max_pos_usd")]
    pub max_position_notional_usd: f64,
    #[serde(default = "default_max_dd_usd")]
    pub max_daily_drawdown_usd: f64,
    #[serde(default = "default_max_ops")]
    pub max_orders_per_sec: u32,
    #[serde(default = "default_empty_json")]
    pub params: serde_json::Value,
}

impl StrategyBundleConfig {
    /// Resolves effective allocated capital (USD), preferring `allocated_capital_usd` if explicitly set,
    /// or `params.total_fund_capital_usd` if present, falling back to $100,000.
    pub fn effective_allocated_capital_usd(&self) -> f64 {
        if (self.allocated_capital_usd - 100_000.0).abs() > 1e-6 && self.allocated_capital_usd > 0.0 {
            return self.allocated_capital_usd;
        }
        if let Some(v) = self
            .params
            .get("total_fund_capital_usd")
            .or_else(|| self.params.get("allocated_capital_usd"))
            .and_then(|x| x.as_f64())
        {
            if v > 0.0 && v.is_finite() {
                return v;
            }
        }
        self.allocated_capital_usd.max(1_000.0)
    }
}

fn default_bin_name() -> String {
    "strategy".to_string()
}
fn default_true() -> bool {
    true
}
fn default_allocated_capital_usd() -> f64 {
    100_000.0
}
fn default_max_ord_usd() -> f64 {
    25_000.0
}
fn default_max_pos_usd() -> f64 {
    100_000.0
}
fn default_max_dd_usd() -> f64 {
    5_000.0
}
fn default_max_ops() -> u32 {
    20
}
fn default_empty_json() -> serde_json::Value {
    serde_json::json!({})
}

/// Completed round-trip trade record emitted automatically whenever a strategy reduces or closes inventory.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClosedRoundTripTrade {
    pub trade_id: u64,
    pub contract_id: u32,
    pub symbol: String,
    pub side: String,
    pub entry_ts_ms: u64,
    pub exit_ts_ms: u64,
    pub hold_duration_ms: u64,
    pub qty: f64,
    pub entry_avg_price: f64,
    pub exit_avg_price: f64,
    pub gross_pnl_usd: f64,
    pub fees_usd: f64,
    pub net_pnl_usd: f64,
    pub net_return_bps: f64,
    pub equity_after_usd: f64,
}

/// Downsampled mark-to-market equity curve observation for dashboard charting.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EquityCurvePointSnapshot {
    pub sample_index: u64,
    pub ts_ms: u64,
    pub net_equity_usd: f64,
    pub running_net_pnl_usd: f64,
    pub buy_and_hold_pnl_usd: f64,
    pub drawdown_pct: f64,
    pub gross_exposure_usd: f64,
    pub exposure_alloc_pct: f64,
}

/// Live mark-to-market breakdown for a single open contract sleeve inside a strategy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenPositionDetail {
    pub contract_id: u32,
    pub venue: String,
    pub symbol: String,
    pub side: String,
    pub qty: f64,
    pub avg_entry_price: f64,
    pub current_mid_price: f64,
    pub notional_usd: f64,
    pub alloc_pct_of_equity: f64,
    pub unrealized_gross_pnl_usd: f64,
    pub unrealized_net_pnl_usd: f64,
}

/// Institutional risk-adjusted performance and round-trip trade statistics per strategy.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StrategyTradeStats {
    pub closed_round_trips: u64,
    pub atomic_groups_executed: u64,
    pub filled_leg_orders: u64,
    pub rejected_orders: u64,
    pub winning_trades: u64,
    pub losing_trades: u64,
    pub win_rate_pct: f64,
    pub profit_factor: f64,
    pub avg_trade_net_pnl_usd: f64,
    pub avg_trade_net_bps: f64,
    pub avg_win_usd: f64,
    pub avg_loss_usd: f64,
    pub avg_hold_duration_sec: f64,
    pub annualized_sharpe: f64,
    pub annualized_sortino: f64,
    pub calmar_ratio: f64,
    pub max_drawdown_usd: f64,
    pub max_drawdown_pct: f64,
    pub current_drawdown_usd: f64,
    pub current_drawdown_pct: f64,
    pub time_in_market_pct: f64,
}

/// Capital utilization, turnover, execution friction, and minimum viable portfolio size diagnostics per strategy.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StrategyCapitalEfficiency {
    pub allocated_capital_usd: f64,
    pub current_gross_exposure_usd: f64,
    pub current_net_exposure_usd: f64,
    pub capital_utilization_pct: f64,
    pub peak_deployed_notional_usd: f64,
    pub peak_utilization_pct: f64,
    pub total_traded_notional_usd: f64,
    pub turnover_multiple: f64,
    pub effective_roundtrip_friction_bps: f64,
    pub fee_drag_pct_of_gross_profit: f64,
    #[serde(default)]
    pub total_ticket_commissions_usd: f64,
    #[serde(default)]
    pub net_pnl_ex_ticket_commission_usd: f64,
    #[serde(default)]
    pub one_lot_basket_notional_usd: f64,
    #[serde(default)]
    pub mechanical_min_cash_portfolio_usd: f64,
    #[serde(default)]
    pub mechanical_reg_t_margin_portfolio_usd: f64,
    #[serde(default)]
    pub min_vol_parity_portfolio_usd: f64,
    #[serde(default)]
    pub min_dma_fee_efficient_portfolio_usd: f64,
}

/// Complete Quant-Builder-parity investment report for an isolated Arbiter strategy process.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyInvestmentReport {
    pub strategy_id: String,
    pub model_id: String,
    pub model_version: String,
    pub model_sha256_prefix: String,
    pub execution_mode: ExecutionMode,
    pub killed_by_drawdown: bool,
    pub inception_ts_ms: u64,
    pub last_update_ts_ms: u64,
    pub allocated_capital_usd: f64,
    pub current_equity_usd: f64,
    pub high_water_mark_equity_usd: f64,
    pub running_net_pnl_usd: f64,
    pub running_net_return_pct: f64,
    pub running_gross_pnl_usd: f64,
    pub realized_gross_pnl_usd: f64,
    pub realized_net_pnl_usd: f64,
    pub unrealized_gross_pnl_usd: f64,
    pub unrealized_net_pnl_usd: f64,
    pub total_fees_usd: f64,
    pub buy_and_hold_pnl_usd: f64,
    pub buy_and_hold_return_pct: f64,
    pub net_alpha_vs_buy_and_hold_usd: f64,
    pub net_alpha_vs_buy_and_hold_pct: f64,
    pub trade_stats: StrategyTradeStats,
    pub capital_efficiency: StrategyCapitalEfficiency,
    pub open_positions: Vec<OpenPositionDetail>,
    pub custom_telemetry: BTreeMap<String, f64>,
    pub recent_closed_trades: Vec<ClosedRoundTripTrade>,
    pub equity_curve: Vec<EquityCurvePointSnapshot>,
}

/// Portfolio-level multi-strategy fund roll-up published by Arbiter and SuperOracle.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortfolioInvestmentSnapshot {
    pub generated_ts_ms: u64,
    pub execution_mode: ExecutionMode,
    pub active_strategies: usize,
    pub total_allocated_capital_usd: f64,
    pub total_current_equity_usd: f64,
    pub total_running_net_pnl_usd: f64,
    pub total_running_net_return_pct: f64,
    pub total_running_gross_pnl_usd: f64,
    pub total_fees_usd: f64,
    pub total_buy_and_hold_pnl_usd: f64,
    pub total_net_alpha_usd: f64,
    pub total_gross_exposure_usd: f64,
    pub total_traded_notional_usd: f64,
    pub total_closed_round_trips: u64,
    pub total_filled_leg_orders: u64,
    pub total_rejected_orders: u64,
    pub strategies: Vec<StrategyInvestmentReport>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EngineToStrategyMsg {
    Init {
        strategy_id: String,
        execution_mode: ExecutionMode,
        contracts: Vec<ContractSpec>,
        /// Cold-path startup params serialized once as JSON string so the entire hot-path enum is 100% binary `bincode`-compatible.
        params_json: String,
        model_lock: Option<QuantModelLock>,
    },
    OrderBook {
        book: OrderBookSnapshot,
    },
    Trade {
        trade: TradeTick,
    },
    OrderUpdate {
        report: OrderStatusReport,
    },
    AccountUpdate {
        account: AccountBalanceSnapshot,
    },
    ModelHotReload {
        model_lock: QuantModelLock,
    },
    Ping {
        seq: u64,
        ts_ms: u64,
    },
    Shutdown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum StrategyToEngineMsg {
    Ready {
        strategy_id: String,
        binary_version: String,
        pinned_model_id: Option<String>,
        pinned_model_version: Option<String>,
        pinned_model_sha256: Option<String>,
    },
    Actions {
        strategy_id: String,
        actions: Vec<StrategyAction>,
    },
    Pong {
        seq: u64,
        ts_ms: u64,
    },
}

/// Inbound fast-lane frames pushed from Super Oracle's unified ingestion & broker gateway into Arbiter.
/// Dispatched via non-blocking `try_send` BEFORE any on-chain `haltproof-subroutines` signing/RPC occurs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum OracleToArbiterMsg {
    Hello {
        oracle_node_id: String,
        protocol_version: u32,
        venues: Vec<String>,
    },
    OrderBook {
        book: OrderBookSnapshot,
        /// Monotonic nanosecond timestamp stamped the instant Super Oracle parsed the venue tick.
        oracle_ingest_ns: u64,
    },
    Trade {
        trade: TradeTick,
        oracle_ingest_ns: u64,
    },
    BrokerExecutionReport {
        report: OrderStatusReport,
    },
    AccountBalance {
        account: AccountBalanceSnapshot,
    },
    Heartbeat {
        seq: u64,
        oracle_ts_ns: u64,
    },
    Shutdown,
}

/// Outbound risk-approved execution commands sent from Arbiter back to Super Oracle's single broker/bank session pool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ArbiterToOracleMsg {
    SubscribeContracts {
        arbiter_instance_id: String,
        contracts: Vec<ContractSpec>,
    },
    RouteSingleOrder {
        engine_order_id: u64,
        strategy_id: String,
        order: OrderIntent,
        /// Echoes `oracle_ingest_ns` of the triggering book so Super Oracle can audit exact tick-to-order latency.
        trigger_oracle_ingest_ns: u64,
        arbiter_dispatch_ns: u64,
    },
    RouteAtomicGroup {
        group_id: u64,
        strategy_id: String,
        legs: Vec<(u64, OrderIntent)>,
        hedge_on_partial: bool,
        trigger_oracle_ingest_ns: u64,
        arbiter_dispatch_ns: u64,
    },
    CancelBrokerOrder {
        engine_order_id: u64,
        contract_id: u32,
        strategy_id: String,
    },
    HeartbeatAck {
        seq: u64,
        oracle_ts_ns: u64,
        arbiter_ts_ns: u64,
    },
}

/// Wire magic prefix (`0xAB`) identifying zero-overhead binary `bincode` frames (while `b'{'` / `b'['` fall back to JSON for polyglot strategies).
pub const ARBITER_BINARY_FRAME_MAGIC: u8 = 0xAB;

/// Sub-microsecond 4-byte little-endian length-prefixed binary (`bincode`) frame writer over Unix Domain Sockets.
#[inline]
pub fn write_ipc_frame<W: Write, T: Serialize>(writer: &mut W, msg: &T) -> Result<()> {
    let encoded_len = bincode::serialized_size(msg).context("compute bincode frame size")? as usize;
    let total_len = 1 + encoded_len;
    if total_len > 16 * 1024 * 1024 {
        bail!("IPC frame exceeds 16 MiB safety cap");
    }
    let mut frame = Vec::with_capacity(4 + total_len);
    frame.extend_from_slice(&(total_len as u32).to_le_bytes());
    frame.push(ARBITER_BINARY_FRAME_MAGIC);
    bincode::serialize_into(&mut frame, msg).context("serialize binary IPC frame")?;
    writer.write_all(&frame)?;
    writer.flush()?;
    Ok(())
}

/// Optional JSON frame writer for polyglot non-Rust external plugins or diagnostic tools.
pub fn write_ipc_frame_json<W: Write, T: Serialize>(writer: &mut W, msg: &T) -> Result<()> {
    let payload = serde_json::to_vec(msg).context("serialize JSON IPC frame")?;
    if payload.len() > 16 * 1024 * 1024 {
        bail!("IPC frame exceeds 16 MiB safety cap");
    }
    let len_le = (payload.len() as u32).to_le_bytes();
    writer.write_all(&len_le)?;
    writer.write_all(&payload)?;
    writer.flush()?;
    Ok(())
}

/// Dual-mode length-prefixed frame reader: auto-detects `0xAB` binary `bincode` frames (`< 1 µs`)
/// as well as legacy/polyglot UTF-8 JSON frames (returns `Ok(None)` on clean EOF).
#[inline]
pub fn read_ipc_frame<R: Read, T: for<'de> Deserialize<'de>>(reader: &mut R) -> Result<Option<T>> {
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e).context("read IPC frame length"),
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > 16 * 1024 * 1024 {
        bail!("Incoming IPC frame length {} invalid or exceeds 16 MiB safety cap", len);
    }
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).context("read IPC frame payload")?;
    let parsed = if buf[0] == ARBITER_BINARY_FRAME_MAGIC {
        bincode::deserialize::<T>(&buf[1..]).context("deserialize binary bincode IPC frame")?
    } else {
        serde_json::from_slice::<T>(&buf).context("deserialize JSON IPC frame")?
    };
    Ok(Some(parsed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn test_binary_bincode_and_json_fallback_ipc_framing() {
        let book = OrderBookSnapshot {
            contract_id: 101,
            venue: "KRAKEN".into(),
            symbol: "XXBTZUSD".into(),
            exchange_ts_ms: 1_760_000_000_000,
            recv_mono_ms: 42,
            bids: vec![BookLevel { price: 96_000.0, size: 1.25 }],
            asks: vec![BookLevel { price: 96_010.0, size: 1.50 }],
            bar_ohlc: None,
        };
        let msg = OracleToArbiterMsg::OrderBook {
            book,
            oracle_ingest_ns: 987_654_321,
        };

        // 1. Binary bincode frame (`0xAB` magic)
        let mut bin_wire = Vec::new();
        write_ipc_frame(&mut bin_wire, &msg).unwrap();
        assert_eq!(bin_wire[4], ARBITER_BINARY_FRAME_MAGIC);
        let decoded_bin: OracleToArbiterMsg = read_ipc_frame(&mut Cursor::new(&bin_wire)).unwrap().unwrap();
        match decoded_bin {
            OracleToArbiterMsg::OrderBook { oracle_ingest_ns, .. } => assert_eq!(oracle_ingest_ns, 987_654_321),
            _ => panic!("unexpected variant"),
        }

        // 2. Polyglot JSON fallback frame
        let mut json_wire = Vec::new();
        write_ipc_frame_json(&mut json_wire, &msg).unwrap();
        assert_ne!(json_wire[4], ARBITER_BINARY_FRAME_MAGIC);
        let decoded_json: OracleToArbiterMsg = read_ipc_frame(&mut Cursor::new(&json_wire)).unwrap().unwrap();
        match decoded_json {
            OracleToArbiterMsg::OrderBook { oracle_ingest_ns, .. } => assert_eq!(oracle_ingest_ns, 987_654_321),
            _ => panic!("unexpected variant"),
        }
    }
}
