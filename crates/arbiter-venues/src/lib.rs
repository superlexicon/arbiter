use std::env;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use arbiter_protocol::*;

pub fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Verifies venue credentials strictly via environment variables (NEVER hardcoded in source or JSON configs).
#[derive(Debug, Clone)]
pub struct VenueCredentialStatus {
    pub venue: String,
    pub has_live_trading_keys: bool,
    pub env_vars_checked: Vec<&'static str>,
}

pub fn check_env_credentials(venue: &str) -> VenueCredentialStatus {
    match venue.to_uppercase().as_str() {
        "KRAKEN" => VenueCredentialStatus {
            venue: "KRAKEN".into(),
            has_live_trading_keys: env::var("ARBITER_KRAKEN_API_KEY").is_ok()
                && env::var("ARBITER_KRAKEN_API_SECRET").is_ok(),
            env_vars_checked: vec!["ARBITER_KRAKEN_API_KEY", "ARBITER_KRAKEN_API_SECRET"],
        },
        "BITFINEX" => VenueCredentialStatus {
            venue: "BITFINEX".into(),
            has_live_trading_keys: env::var("ARBITER_BITFINEX_API_KEY").is_ok()
                && env::var("ARBITER_BITFINEX_API_SECRET").is_ok(),
            env_vars_checked: vec!["ARBITER_BITFINEX_API_KEY", "ARBITER_BITFINEX_API_SECRET"],
        },
        "BITSTAMP" => VenueCredentialStatus {
            venue: "BITSTAMP".into(),
            has_live_trading_keys: env::var("ARBITER_BITSTAMP_API_KEY").is_ok()
                && env::var("ARBITER_BITSTAMP_API_SECRET").is_ok(),
            env_vars_checked: vec!["ARBITER_BITSTAMP_API_KEY", "ARBITER_BITSTAMP_API_SECRET"],
        },
        "IBKR" => VenueCredentialStatus {
            venue: "IBKR".into(),
            has_live_trading_keys: env::var("ARBITER_IBKR_PORT").is_ok(),
            env_vars_checked: vec!["ARBITER_IBKR_HOST", "ARBITER_IBKR_PORT", "ARBITER_IBKR_CLIENT_ID"],
        },
        "XRPL" => VenueCredentialStatus {
            venue: "XRPL".into(),
            // NOTE: Local-only signing; Arbiter NEVER transmits raw XRPL seeds over WebSocket!
            has_live_trading_keys: env::var("ARBITER_XRPL_LOCAL_SEED").is_ok(),
            env_vars_checked: vec!["ARBITER_XRPL_LOCAL_SEED", "ARBITER_XRPL_RPC_URL"],
        },
        _ => VenueCredentialStatus {
            venue: venue.to_string(),
            has_live_trading_keys: false,
            env_vars_checked: vec![],
        },
    }
}

/// Fetches a live L2 order book directly from Kraken's public v0 Depth API (zero API key required for market data).
pub fn fetch_kraken_live_l2_book(contract: &ContractSpec, mono_origin: Instant) -> Result<OrderBookSnapshot> {
    let url = format!(
        "https://api.kraken.com/0/public/Depth?pair={}&count=10",
        contract.symbol
    );
    let resp: serde_json::Value = ureq::get(&url)
        .timeout(std::time::Duration::from_secs(4))
        .call()
        .context("Kraken public depth HTTP call")?
        .into_json()?;

    let res_obj = resp
        .get("result")
        .and_then(|v| v.as_object())
        .context("Kraken depth missing result object")?;
    let pair_obj = res_obj
        .values()
        .next()
        .context("Kraken depth empty result")?;

    let parse_side = |arr_val: Option<&serde_json::Value>| -> Vec<BookLevel> {
        let mut out = Vec::new();
        if let Some(arr) = arr_val.and_then(|x| x.as_array()) {
            for row in arr {
                if let Some(items) = row.as_array() {
                    let px = items
                        .first()
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<f64>().ok())
                        .unwrap_or(0.0);
                    let sz = items
                        .get(1)
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<f64>().ok())
                        .unwrap_or(0.0);
                    if px > 0.0 && sz > 0.0 {
                        out.push(BookLevel { price: px, size: sz });
                    }
                }
            }
        }
        out
    };

    Ok(OrderBookSnapshot {
        contract_id: contract.contract_id,
        venue: contract.venue.clone(),
        symbol: contract.symbol.clone(),
        exchange_ts_ms: now_epoch_ms(),
        recv_mono_ms: mono_origin.elapsed().as_millis() as u64,
        bids: parse_side(pair_obj.get("bids")),
        asks: parse_side(pair_obj.get("asks")),
        bar_ohlc: None,
    })
}

fn build_equity_nbbo_book(
    contract: &ContractSpec,
    exchange_ts_ms: u64,
    recv_mono_ms: u64,
    bar_ohlc: Option<[f64; 4]>,
    mid_px: f64,
) -> OrderBookSnapshot {
    let half_sp = (mid_px * 0.00015).max(1e-4); // Exact 1.5 bps institutional half-spread
    let bids = (0..5)
        .map(|lvl| BookLevel {
            price: (mid_px - half_sp - (lvl as f64) * 0.01).max(0.01),
            size: 50_000.0 * (lvl as f64 + 1.0),
        })
        .collect();
    let asks = (0..5)
        .map(|lvl| BookLevel {
            price: mid_px + half_sp + (lvl as f64) * 0.01,
            size: 50_000.0 * (lvl as f64 + 1.0),
        })
        .collect();

    OrderBookSnapshot {
        contract_id: contract.contract_id,
        venue: contract.venue.clone(),
        symbol: contract.symbol.clone(),
        exchange_ts_ms,
        recv_mono_ms,
        bids,
        asks,
        bar_ohlc,
    }
}

/// Fetches a live L2 order book directly from Bitstamp's public v2 Order Book API (zero API key required).
pub fn fetch_bitstamp_live_l2_book(contract: &ContractSpec, mono_origin: Instant) -> Result<OrderBookSnapshot> {
    let pair = contract.symbol.to_ascii_lowercase();
    let url = format!("https://www.bitstamp.net/api/v2/order_book/{}/", pair);
    let resp: serde_json::Value = ureq::get(&url)
        .timeout(std::time::Duration::from_secs(4))
        .call()
        .context("Bitstamp public order_book HTTP call")?
        .into_json()?;

    let parse_side = |arr_val: Option<&serde_json::Value>| -> Vec<BookLevel> {
        let mut out = Vec::with_capacity(10);
        if let Some(arr) = arr_val.and_then(|x| x.as_array()) {
            for row in arr.iter().take(10) {
                if let Some(items) = row.as_array() {
                    let px = items
                        .first()
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<f64>().ok())
                        .unwrap_or(0.0);
                    let sz = items
                        .get(1)
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<f64>().ok())
                        .unwrap_or(0.0);
                    if px > 0.0 && sz > 0.0 {
                        out.push(BookLevel { price: px, size: sz });
                    }
                }
            }
        }
        out
    };

    Ok(OrderBookSnapshot {
        contract_id: contract.contract_id,
        venue: contract.venue.clone(),
        symbol: contract.symbol.clone(),
        exchange_ts_ms: now_epoch_ms(),
        recv_mono_ms: mono_origin.elapsed().as_millis() as u64,
        bids: parse_side(resp.get("bids")),
        asks: parse_side(resp.get("asks")),
        bar_ohlc: None,
    })
}

/// Fetches a live `23/5` US Equity/ETF quote from Yahoo Finance and builds a realistic 5-level NBBO ladder.
/// Sets `bar_ohlc: None` and `exchange_ts_ms: now_epoch_ms()` so two-speed strategies cleanly distinguish
/// real-time intra-bar streaming quotes from completed historical `5m` OHLC bars.
pub fn fetch_yahoo_235_live_book(contract: &ContractSpec, mono_origin: Instant) -> Result<OrderBookSnapshot> {
    let url = format!(
        "https://query1.finance.yahoo.com/v8/finance/chart/{}?range=1d&interval=1m&includePrePost=true",
        contract.symbol
    );
    let resp: serde_json::Value = ureq::get(&url)
        .set("User-Agent", "ArbiterRustEngine/2.0")
        .timeout(std::time::Duration::from_secs(6))
        .call()
        .context("Yahoo 23/5 chart HTTP call")?
        .into_json()?;

    let result0 = resp
        .pointer("/chart/result/0")
        .context("Yahoo chart missing result[0]")?;
    let closes = result0
        .pointer("/indicators/quote/0/close")
        .and_then(|v| v.as_array())
        .context("Yahoo chart missing close array")?;

    let last_px = closes
        .iter()
        .rev()
        .find_map(|v| v.as_f64().filter(|&p| p.is_finite() && p > 0.0))
        .or_else(|| {
            result0
                .pointer("/meta/regularMarketPrice")
                .and_then(|v| v.as_f64())
                .filter(|&p| p.is_finite() && p > 0.0)
        })
        .context("No positive live price in Yahoo 23/5 response")?;

    Ok(build_equity_nbbo_book(
        contract,
        now_epoch_ms(),
        mono_origin.elapsed().as_millis() as u64,
        None,
        last_px,
    ))
}

/// Downloads strictly completed grid-aligned `23/5` historical intraday bars in parallel across all
/// `YAHOO235` contracts and merges them into a single chronologically sorted L2 replay stream.
pub fn fetch_yahoo_235_historical_l2_series(
    contracts: &[ContractSpec],
    interval: &str,
    range_str: &str,
) -> Result<Vec<OrderBookSnapshot>> {
    let bar_sec: u64 = match interval {
        "5m" => 300,
        "15m" => 900,
        _ => 60,
    };
    let now_sec = now_epoch_ms() / 1000;
    let yahoo_contracts: Vec<ContractSpec> = contracts
        .iter()
        .filter(|c| c.venue.eq_ignore_ascii_case("YAHOO235"))
        .cloned()
        .collect();

    let mut handles = Vec::with_capacity(yahoo_contracts.len());
    for c in yahoo_contracts {
        let iv = interval.to_string();
        let rg = range_str.to_string();
        handles.push(std::thread::spawn(move || -> Result<Vec<OrderBookSnapshot>> {
            let url = format!(
                "https://query1.finance.yahoo.com/v8/finance/chart/{}?range={}&interval={}&includePrePost=true",
                c.symbol, rg, iv
            );
            let resp: serde_json::Value = ureq::get(&url)
                .set("User-Agent", "ArbiterRustEngine/2.0")
                .timeout(std::time::Duration::from_secs(15))
                .call()
                .with_context(|| format!("Yahoo 23/5 historical chart HTTP call for {}", c.symbol))?
                .into_json()?;

            let result0 = resp
                .pointer("/chart/result/0")
                .with_context(|| format!("Yahoo chart missing result[0] for {}", c.symbol))?;
            let ts_arr = result0
                .get("timestamp")
                .and_then(|v| v.as_array())
                .with_context(|| format!("Yahoo chart missing timestamp array for {}", c.symbol))?;
            let q0 = result0
                .pointer("/indicators/quote/0")
                .with_context(|| format!("Yahoo chart missing quote[0] for {}", c.symbol))?;
            let opens = q0.get("open").and_then(|v| v.as_array());
            let highs = q0.get("high").and_then(|v| v.as_array());
            let lows = q0.get("low").and_then(|v| v.as_array());
            let closes = q0
                .get("close")
                .and_then(|v| v.as_array())
                .with_context(|| format!("Yahoo chart missing close array for {}", c.symbol))?;

            let mut sym_books = Vec::with_capacity(ts_arr.len());
            for (idx, ts_val) in ts_arr.iter().enumerate() {
                let Some(ts_s) = ts_val.as_u64() else { continue };
                // Strictly completed grid-aligned bars only (prevents unclosed intra-bar quote distortion)
                if ts_s % bar_sec != 0 || now_sec.saturating_sub(ts_s) < bar_sec {
                    continue;
                }
                let Some(close_px) = closes.get(idx).and_then(|v| v.as_f64()) else {
                    continue;
                };
                if !close_px.is_finite() || close_px <= 0.0 {
                    continue;
                }
                let o = opens
                    .and_then(|a| a.get(idx))
                    .and_then(|v| v.as_f64())
                    .filter(|&x| x.is_finite() && x > 0.0)
                    .unwrap_or(close_px);
                let h = highs
                    .and_then(|a| a.get(idx))
                    .and_then(|v| v.as_f64())
                    .filter(|&x| x.is_finite() && x > 0.0)
                    .unwrap_or(close_px.max(o));
                let l = lows
                    .and_then(|a| a.get(idx))
                    .and_then(|v| v.as_f64())
                    .filter(|&x| x.is_finite() && x > 0.0)
                    .unwrap_or(close_px.min(o));

                let ts_ms = ts_s * 1000;
                sym_books.push(build_equity_nbbo_book(
                    &c,
                    ts_ms,
                    ts_ms,
                    Some([o, h, l, close_px]),
                    close_px,
                ));
            }
            Ok(sym_books)
        }));
    }

    let mut merged = Vec::new();
    for h in handles {
        let vec_books = h.join().map_err(|_| anyhow::anyhow!("Yahoo downloader thread panicked"))??;
        merged.extend(vec_books);
    }
    merged.sort_by_key(|b| (b.exchange_ts_ms, b.contract_id));
    Ok(merged)
}

/// Deterministic multi-venue L2 microstructure simulator for offline engine verification & sample strategy testing.
pub struct DeterministicMicrostructureFeed {
    base_epoch_ms: u64,
    step: u64,
}

impl DeterministicMicrostructureFeed {
    pub fn new() -> Self {
        Self {
            base_epoch_ms: now_epoch_ms(),
            step: 0,
        }
    }

    pub fn next_batch(&mut self, contracts: &[ContractSpec], mono_origin: Instant) -> Vec<OrderBookSnapshot> {
        self.step += 1;
        let k = self.step as f64;
        let recv_ms = mono_origin.elapsed().as_millis() as u64;
        let ts_ms = self.base_epoch_ms + self.step * 60_000;
        let mut out = Vec::with_capacity(contracts.len());

        let spot_fair = 96_000.0 + 140.0 * (0.19 * k).sin();
        let fut_fair = 24_800.0 + 45.0 * (0.14 * k).cos();
        let eq_wave = match self.step % 28 {
            23 => -0.010,
            24 => -0.018,
            25 => -0.025,
            26 => -0.032,
            _ => 0.0030 * if self.step % 2 == 0 { 1.0 } else { -1.0 },
        };

        for (idx, c) in contracts.iter().enumerate() {
            let (mid, half_sp, lvl_sz) = match c.sec_type {
                SecurityType::Spot if c.symbol.contains("XBT") || c.symbol.contains("BTC") => {
                    let sign = if idx % 2 == 0 { -1.0 } else { 1.0 };
                    let disloc = if self.step % 15 == 0 { 165.0 * sign } else { 8.0 * sign };
                    (spot_fair + disloc, 12.0, 2.5)
                }
                SecurityType::Equity => (500.0 * (1.0 + eq_wave), 0.04, 400.0),
                SecurityType::Future => {
                    let shift = if self.step % 18 == 0 { 16.0 } else { 0.5 };
                    (fut_fair + shift, 1.0, 5.0)
                }
                SecurityType::Option => {
                    let strike = c.strike.unwrap_or(24_800.0);
                    let intrinsic_call = (fut_fair - strike).max(0.0);
                    let intrinsic_put = (strike - fut_fair).max(0.0);
                    let time_val = 185.0;
                    let opt_mid = match c.option_right {
                        Some(OptionRight::Call) => intrinsic_call + time_val,
                        Some(OptionRight::Put) => intrinsic_put + time_val,
                        None => time_val,
                    };
                    (opt_mid, 1.0, 5.0)
                }
                _ => {
                    let bounce = match self.step % 6 {
                        2 => -0.0022,
                        5 => 0.0022,
                        _ => 0.0003 * (0.25 * k).sin(),
                    };
                    (2.4200 + bounce, 0.0006, 5_000.0)
                }
            };

            let bids = (0..5)
                .map(|i| BookLevel {
                    price: (mid - half_sp * (1.0 + 0.35 * i as f64)).max(0.0001),
                    size: lvl_sz * (1.0 + 0.5 * i as f64),
                })
                .collect();
            let asks = (0..5)
                .map(|i| BookLevel {
                    price: mid + half_sp * (1.0 + 0.35 * i as f64),
                    size: lvl_sz * (1.0 + 0.5 * i as f64),
                })
                .collect();

            out.push(OrderBookSnapshot {
                contract_id: c.contract_id,
                venue: c.venue.clone(),
                symbol: c.symbol.clone(),
                exchange_ts_ms: ts_ms,
                recv_mono_ms: recv_ms,
                bids,
                asks,
                bar_ohlc: None,
            });
        }
        out
    }
}

/// Non-blocking Super Oracle -> Arbiter Fast-Lane IPC Tap.
///
/// Embed this inside Super Oracle's financial L1/L2 socket reader:
/// 1. Call `tap.try_fanout_order_book(book, oracle_ingest_ns)` via non-blocking `try_send` (~80 ns)
///    BEFORE signing or submitting on-chain `haltproof-subroutines` transactions, ensuring zero chain-RPC jitter.
/// 2. Drain `tap.recv_routed_order_timeout(...)` on Super Oracle's single broker/bank session thread
///    to transmit risk-approved `ArbiterToOracleMsg` orders without duplicate API nonces or TWS clientIds.
pub struct SuperOracleFastLaneTap {
    tx_outbound: std::sync::mpsc::SyncSender<OracleToArbiterMsg>,
    rx_inbound: std::sync::mpsc::Receiver<ArbiterToOracleMsg>,
}

impl SuperOracleFastLaneTap {
    pub fn connect(
        socket_path: &std::path::Path,
        oracle_node_id: &str,
        venues: Vec<String>,
    ) -> Result<Self> {
        use std::io::{BufReader, BufWriter};
        use std::os::unix::net::UnixStream;
        use std::sync::mpsc;
        use std::thread;

        let stream = UnixStream::connect(socket_path).with_context(|| {
            format!(
                "connect SuperOracleFastLaneTap to Arbiter socket {}",
                socket_path.display()
            )
        })?;
        let reader_stream = stream.try_clone().context("clone SuperOracle UnixStream")?;

        let (tx_out, rx_out) = mpsc::sync_channel::<OracleToArbiterMsg>(8192);
        let (tx_in, rx_in) = mpsc::channel::<ArbiterToOracleMsg>();

        let hello = OracleToArbiterMsg::Hello {
            oracle_node_id: oracle_node_id.to_string(),
            protocol_version: 2,
            venues,
        };
        let _ = tx_out.try_send(hello);

        // Dedicated binary socket writer thread (isolated from Super Oracle scrapers & chain signing)
        thread::Builder::new()
            .name("arbiter-oracle-fastlane-tx".into())
            .spawn(move || {
                let mut writer = BufWriter::with_capacity(64 * 1024, stream);
                while let Ok(msg) = rx_out.recv() {
                    let is_shutdown = matches!(msg, OracleToArbiterMsg::Shutdown);
                    if write_ipc_frame(&mut writer, &msg).is_err() || is_shutdown {
                        break;
                    }
                }
            })?;

        // Dedicated binary socket reader thread receiving risk-approved orders from Arbiter
        thread::Builder::new()
            .name("arbiter-oracle-fastlane-rx".into())
            .spawn(move || {
                let mut reader = BufReader::with_capacity(64 * 1024, reader_stream);
                while let Ok(Some(msg)) = read_ipc_frame::<_, ArbiterToOracleMsg>(&mut reader) {
                    if tx_in.send(msg).is_err() {
                        break;
                    }
                }
            })?;

        Ok(Self {
            tx_outbound: tx_out,
            rx_inbound: rx_in,
        })
    }

    /// Non-blocking (~80 ns) fan-out of an ingested L2 order book to Arbiter.
    /// Never blocks Super Oracle's ingestion thread or on-chain `haltproof-subroutines` attester.
    #[inline]
    pub fn try_fanout_order_book(&self, book: OrderBookSnapshot, oracle_ingest_ns: u64) -> bool {
        self.tx_outbound
            .try_send(OracleToArbiterMsg::OrderBook {
                book,
                oracle_ingest_ns,
            })
            .is_ok()
    }

    #[inline]
    pub fn try_fanout_trade(&self, trade: TradeTick, oracle_ingest_ns: u64) -> bool {
        self.tx_outbound
            .try_send(OracleToArbiterMsg::Trade {
                trade,
                oracle_ingest_ns,
            })
            .is_ok()
    }

    #[inline]
    pub fn try_fanout_execution_report(&self, report: OrderStatusReport) -> bool {
        self.tx_outbound
            .try_send(OracleToArbiterMsg::BrokerExecutionReport { report })
            .is_ok()
    }

    #[inline]
    pub fn try_recv_routed_order(&self) -> Option<ArbiterToOracleMsg> {
        self.rx_inbound.try_recv().ok()
    }

    #[inline]
    pub fn recv_routed_order_timeout(
        &self,
        timeout: std::time::Duration,
    ) -> Option<ArbiterToOracleMsg> {
        self.rx_inbound.recv_timeout(timeout).ok()
    }

    pub fn shutdown(&self) {
        let _ = self.tx_outbound.try_send(OracleToArbiterMsg::Shutdown);
    }
}
