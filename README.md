# Arbiter — Multi-Venue Algorithmic Trading Supervisor & Pre-Trade Risk Firewall (Rust)

`arbiter` is an open-source (`MIT OR Apache-2.0`), memory-safe multi-venue market-data router, pre-trade risk firewall, atomic multi-leg execution coordinator, and out-of-process strategy binary supervisor written in Rust.

---

## Architecture Overview

1. **Public Engine, Pluggable Out-of-Process Strategy Binaries (`$ARBITER_STRATEGIES_DIR`):**
   - Proprietary strategies never need to be compiled into `arbiter` or stored in this repository.
   - Each strategy is compiled independently into a standalone binary and installed into an external runtime folder (`$ARBITER_STRATEGIES_DIR/<strategy_id>/`), containing:
     - `<binary_name>` — executable built against `arbiter-sdk` (or any language speaking the length-prefixed `0xAB` binary `bincode` or UTF-8 JSON Unix-socket protocol),
     - `strategy.toml` — subscribed contract IDs, per-strategy risk limits, and custom `[params]`,
     - `model_lock.json` *(optional)* — SHA-256-verified quantitative model parameters synced from an external model registry, supporting zero-downtime `ModelHotReload`.
   - **Fault Isolation & Hot-Discovery:** Every strategy runs in its own OS child process over a dedicated Unix Domain Socket. Dropping a new folder into `$ARBITER_STRATEGIES_DIR`, replacing a binary, or updating `model_lock.json` hot-loads/reloads live every 2 seconds without dropping venue sessions.

2. **Centralized Pre-Trade Risk Firewall & Atomic Multi-Leg Coordinator (`arbiter-core`):**
   - Engine-enforced order notional caps (`max_order_notional_usd`), net inventory caps (`max_position_notional_usd`), 1-second sliding-window order rate limiting (`max_orders_per_sec`), quote-staleness gates, resting maker `ttl_ms` auto-expiry, rolling daily drawdown circuit-breakers (`max_daily_drawdown_usd`), and append-only JSONL audit logging.
   - Native `StrategyAction::SubmitAtomicGroup` pre-validates risk and L2 depth-swept VWAP across all 2 or 3 legs before committing, preventing single-leg legging exposure.

3. **Super Oracle Zero-Sleep Binary Fast Lane (`--feed super-oracle`):**
   - Connects via `SuperOracleFastLaneTap` (`~80 ns` non-blocking `try_send`) to a unified upstream ingestion & broker/bank session gateway, achieving `< 80 µs` median 4-hop tick-to-order latency across separate OS processes while avoiding duplicate broker sessions or API nonce collisions.

4. **Built-In Institutional Investment Analytics, Persistence & Publishing (`arbiter-core` & HTTP/Prometheus):**
   - Automatically tracks per-strategy and aggregate portfolio investment metrics without strategies writing custom accounting code: **Allocated Capital & Net Return `%`**, **Annualized Sharpe, Sortino & Calmar Ratios**, **Max Drawdown (`%` & `USD`)**, **Closed Round-Trip Win Rate `%`, Profit Factor & Avg Net `bps`**, **Equal-Weight Buy-and-Hold Benchmark & Net Alpha**, **Effective Round-Trip Friction (`bps`), Turnover & Capital Utilization `%`**, **Streaming-Decimated MTM Equity Curve**, and **Closed Round-Trip Trade Blotter**.
   - Supports atomic JSON ledger persistence across restarts (`--ledger-state`), JSON report export (`--export-report`), and live HTTP JSON + Prometheus exposition (`--metrics-bind 127.0.0.1:9190` serving `/v1/arbiter/portfolio`, `/v1/arbiter/strategies`, `/v1/arbiter/strategies/<id>`, and `/v1/arbiter/metrics`).

---

## Workspace Layout

| Path | Description |
| :--- | :--- |
| `crates/arbiter-protocol` | Wire protocol (`0xAB` binary `bincode` + JSON fallback), L2 `OrderBookSnapshot::sweep_vwap`, `StrategyAction`, `SuperOracle` IPC frames, and `QuantModelLock` SHA-256 verifier |
| `crates/arbiter-sdk` | `StrategyKernel` trait and `run_strategy_binary(...)` runtime for authoring standalone strategy binaries |
| `crates/arbiter-core` | `ExecutionCoordinator`, pre-trade risk gate, atomic multi-leg matching, resting `ttl_ms` expiry, and PnL ledger |
| `crates/arbiter-venues` | Environment-only credential checks, `SuperOracleFastLaneTap`, public market-data connectors, and deterministic L2 microstructure simulator |
| `crates/arbiter-daemon` | `arbiter` CLI supervisor (`run`, `install-strategy`, `sync-models`, `list-strategies`, `bench-oracle-latency`, `audit-public`) |
| `examples/sample_strategy_template` | Full-feature reference strategy binary & bundle config demonstrating every SDK callback and order action (zero proprietary alpha) |

---

## Quick Start: Build & Run the Reference Sample Strategy

1. **Compile the workspace (including `sample_strategy_template`):**
   ```bash
   cargo build --release
   cargo test
   ```

2. **Package and install `sample_strategy_template` into an external runtime folder:**
   ```bash
   mkdir -p /tmp/sample_bundle /tmp/arbiter-demo-strategies
   cp target/release/sample_strategy_template /tmp/sample_bundle/
   cp examples/sample_strategy_template/strategy.toml /tmp/sample_bundle/

   ./target/release/arbiter install-strategy \
     --source /tmp/sample_bundle \
     --strategies-dir /tmp/arbiter-demo-strategies
   ```

3. **Inspect installed strategies and run a 65-cycle L2 simulation:**
   ```bash
   ./target/release/arbiter list-strategies --strategies-dir /tmp/arbiter-demo-strategies

   ./target/release/arbiter run \
     --config config/arbiter.toml \
     --strategies-dir /tmp/arbiter-demo-strategies \
     --feed sim \
     --max-cycles 65
   ```

4. **Measure 4-hop Super Oracle $\leftrightarrow$ Arbiter $\leftrightarrow$ Strategy Binary round-trip latency (`µs`):**
   ```bash
   ./target/release/arbiter bench-oracle-latency \
     --config config/arbiter.toml \
     --strategies-dir /tmp/arbiter-demo-strategies \
     --iterations 500
   ```

---

## Authoring Your Own Strategy Binary

Create a separate private Cargo repository depending on `arbiter-sdk`, implement `StrategyKernel`, and call `run_strategy_binary(...)`:

```rust
use anyhow::Result;
use arbiter_sdk::*;

#[derive(Default)]
struct MyCustomStrategy;

impl StrategyKernel for MyCustomStrategy {
    fn on_init(&mut self, ctx: &StrategyInitContext) -> Result<()> {
        // Read `ctx.contracts`, `ctx.params`, and optional SHA-256-locked `ctx.model_lock`
        let _ = ctx;
        Ok(())
    }

    fn on_order_book(&mut self, book: &OrderBookSnapshot, actions: &mut Vec<StrategyAction>) {
        // Push `SubmitSingle`, `SubmitAtomicGroup`, `CancelOrder`, `CancelAllForStrategy`, or `EmitTelemetry`
        let _ = (book, actions);
    }
}

fn main() -> Result<()> {
    run_strategy_binary(MyCustomStrategy::default())
}
```

See `examples/sample_strategy_template/src/main.rs` for a complete walkthrough covering:
- `on_init`, `on_order_book`, `on_trade`, `on_order_update`, `on_account_update`, `on_model_hot_reload`, and `on_shutdown`
- `OrderType::PostOnly` with `ttl_ms` auto-expiry, targeted `CancelOrder`, `OrderType::Ioc` sweeps, 2-leg `SubmitAtomicGroup` L2 `sweep_vwap` execution, `CancelAllForStrategy`, and `EmitTelemetry`.

---

## Security & Credentials

- **Never commit secrets to `config/arbiter.toml`.** Venue credentials are checked strictly via environment variables (`ARBITER_KRAKEN_API_KEY`, `ARBITER_KRAKEN_API_SECRET`, `ARBITER_BITSTAMP_API_KEY`, `ARBITER_IBKR_PORT`, `ARBITER_XRPL_LOCAL_SEED`, etc.).
- Before pushing changes to a public remote, run:
  ```bash
  ./target/release/arbiter audit-public --repo-dir .
  ```
