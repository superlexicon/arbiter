use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use anyhow::{bail, Context, Result};
use arbiter_core::{ExecutionCoordinator, StrategyRiskLimits};
use arbiter_protocol::*;
use arbiter_sdk::pull_latest_model_from_quant_builder;
use arbiter_venues::{
    check_env_credentials, fetch_bitstamp_live_l2_book, fetch_kraken_live_l2_book,
    fetch_yahoo_235_historical_l2_series, fetch_yahoo_235_live_book, now_epoch_ms,
    DeterministicMicrostructureFeed, SuperOracleFastLaneTap,
};
use clap::{Parser, Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};
use tracing::{error, info, warn};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineConfig {
    #[serde(default = "default_exec_mode")]
    pub execution_mode: ExecutionMode,
    #[serde(default = "default_qb_url")]
    pub quant_builder_url: String,
    #[serde(default = "default_qb_dir")]
    pub quant_builder_repo_dir: String,
    #[serde(default = "default_true_b")]
    pub auto_sync_quant_builder: bool,
    #[serde(default = "default_audit_log")]
    pub audit_log_path: String,
    #[serde(default)]
    pub ledger_state_path: String,
    #[serde(default)]
    pub metrics_bind: String,
    pub contracts: Vec<ContractSpec>,
}

fn default_exec_mode() -> ExecutionMode {
    ExecutionMode::Paper
}
fn default_qb_url() -> String {
    "http://127.0.0.1:8090".to_string()
}
fn default_qb_dir() -> String {
    "../quant-builder".to_string()
}
fn default_true_b() -> bool {
    true
}
fn default_audit_log() -> String {
    "runtime/audit_events.jsonl".to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum FeedSource {
    /// Deterministic multi-venue L2 microstructure feed for rapid offline verification & CI
    Sim,
    /// Live public L2 & 23/5 venue feeds (Kraken L2 Depth + Yahoo Finance 23/5 US Equities)
    Live,
    /// Multi-asset historical Yahoo 23/5 completed-bar L2 replay with strict FIFO causal IPC barrier
    YahooReplay,
    /// Zero-sleep event-driven binary IPC stream pushed from Super Oracle's unified ingestion & broker gateway
    SuperOracle,
}

#[derive(Parser, Debug)]
#[command(
    name = "arbiter",
    version,
    about = "Arbiter: Open-Source Multi-Venue Algorithmic Trading Supervisor & Pre-Trade Risk Firewall"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Run the Arbiter trading engine, automatically discovering and supervising all strategy binaries in `--strategies-dir`
    Run {
        #[arg(long, default_value = "config/arbiter.toml")]
        config: PathBuf,
        #[arg(long, env = "ARBITER_STRATEGIES_DIR", default_value = "../arbiter-runtime/strategies")]
        strategies_dir: PathBuf,
        #[arg(long, value_enum, default_value = "sim")]
        feed: FeedSource,
        #[arg(
            long,
            env = "ARBITER_ORACLE_SOCKET",
            default_value = "/tmp/arbiter_super_oracle.sock",
            help = "Unix Domain Socket bound by Arbiter when --feed super-oracle is selected"
        )]
        oracle_socket: PathBuf,
        #[arg(long, default_value = "5m", help = "Yahoo 23/5 bar interval for --feed yahoo-replay or --yahoo-warmup-range (e.g. 5m, 1m)")]
        yahoo_interval: String,
        #[arg(long, default_value = "60d", help = "Yahoo 23/5 lookback range for --feed yahoo-replay (e.g. 60d, 5d)")]
        yahoo_range: String,
        #[arg(long, default_value = "", help = "Optional Yahoo 23/5 historical warmup range (e.g. 60d) pre-streamed before --feed live")]
        yahoo_warmup_range: String,
        #[arg(long, default_value_t = 0, help = "0 = run continuously (or full replay); >0 = stop cleanly after N market cycles")]
        max_cycles: u64,
        #[arg(long, default_value_t = 35)]
        cycle_sleep_ms: u64,
        #[arg(long, default_value = "", help = "Optional HTTP bind address (e.g. 127.0.0.1:9190) serving JSON investment reports & Prometheus /metrics")]
        metrics_bind: String,
        #[arg(long, default_value = "", help = "Optional JSON path to persist & reload per-strategy ledgers, blotters, and equity curves across restarts")]
        ledger_state: String,
        #[arg(long, default_value = "", help = "Optional JSON file path to export the full PortfolioInvestmentSnapshot report")]
        export_report: String,
    },
    /// Measure real hardware tick-to-order latency (µs) across Super Oracle -> Arbiter -> Strategy Binary -> Risk Gate -> Super Oracle
    BenchOracleLatency {
        #[arg(long, default_value = "config/arbiter.toml")]
        config: PathBuf,
        #[arg(long, env = "ARBITER_STRATEGIES_DIR", default_value = "../arbiter-runtime/strategies")]
        strategies_dir: PathBuf,
        #[arg(long, default_value_t = 500)]
        iterations: usize,
    },
    /// Atomically install a compiled strategy binary + `strategy.toml` (+ `Quant Builder` model lock) post-deployment
    InstallStrategy {
        #[arg(long, help = "Folder containing compiled strategy binary and strategy.toml")]
        source: PathBuf,
        #[arg(long, env = "ARBITER_STRATEGIES_DIR", default_value = "../arbiter-runtime/strategies")]
        strategies_dir: PathBuf,
        #[arg(long, default_value = "http://127.0.0.1:8090")]
        quant_builder_url: String,
        #[arg(long, env = "QUANT_BUILDER_DIR", default_value = "../quant-builder")]
        quant_builder_dir: PathBuf,
    },
    /// Pull the latest SHA-256-locked models from Quant Builder for every installed strategy in `--strategies-dir`
    SyncModels {
        #[arg(long, env = "ARBITER_STRATEGIES_DIR", default_value = "../arbiter-runtime/strategies")]
        strategies_dir: PathBuf,
        #[arg(long, default_value = "http://127.0.0.1:8090")]
        quant_builder_url: String,
        #[arg(long, env = "QUANT_BUILDER_DIR", default_value = "../quant-builder")]
        quant_builder_dir: PathBuf,
    },
    /// List all installed strategy binaries, risk limits, and pinned Quant Builder model versions
    ListStrategies {
        #[arg(long, env = "ARBITER_STRATEGIES_DIR", default_value = "../arbiter-runtime/strategies")]
        strategies_dir: PathBuf,
    },
    /// Audit the repository before pushing to a public remote (checks for hardcoded secrets, XRPL seeds, IBKR copyright, or private strategies)
    AuditPublic {
        #[arg(long, default_value = ".")]
        repo_dir: PathBuf,
    },
}

enum ChildEvent {
    Msg {
        strategy_id: String,
        msg: StrategyToEngineMsg,
    },
    Disconnected {
        strategy_id: String,
    },
    OracleConnected {
        writer: UnixStream,
    },
    OracleMsg {
        msg: OracleToArbiterMsg,
    },
    OracleDisconnected,
}

#[allow(dead_code)]
struct SupervisedStrategyProc {
    config: StrategyBundleConfig,
    folder_path: PathBuf,
    bin_mtime: Option<SystemTime>,
    model_sha256: Option<String>,
    sock_path: PathBuf,
    child: Child,
    writer: UnixStream,
    subscribed_contracts: HashSet<u32>,
}

impl SupervisedStrategyProc {
    fn send(&mut self, msg: &EngineToStrategyMsg) -> Result<()> {
        write_ipc_frame(&mut self.writer, msg)
    }

    fn graceful_stop(&mut self) {
        let _ = self.send(&EngineToStrategyMsg::Shutdown);
        thread::sleep(Duration::from_millis(25));
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_file(&self.sock_path);
    }
}

impl Drop for SupervisedStrategyProc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_file(&self.sock_path);
    }
}

fn file_mtime(p: &Path) -> Option<SystemTime> {
    fs::metadata(p).ok().and_then(|m| m.modified().ok())
}

fn load_or_pull_model_lock(
    folder: &Path,
    cfg: &StrategyBundleConfig,
    qb_url: &str,
    qb_dir: &Path,
    auto_sync: bool,
) -> Result<Option<QuantModelLock>> {
    let lock_file = folder.join("model_lock.json");
    if let Some(ref mid) = cfg.quant_builder_model_id {
        if auto_sync || !lock_file.is_file() {
            match pull_latest_model_from_quant_builder(qb_url, Some(qb_dir), mid) {
                Ok(fresh_lock) => {
                    let pretty = serde_json::to_string_pretty(&fresh_lock)?;
                    let tmp = folder.join(".model_lock.json.tmp");
                    fs::write(&tmp, pretty)?;
                    fs::rename(&tmp, &lock_file)?;
                    return Ok(Some(fresh_lock));
                }
                Err(e) if lock_file.is_file() => {
                    warn!("Quant Builder sync warning for '{}': {} — falling back to existing model_lock.json", mid, e);
                }
                Err(e) => return Err(e),
            }
        }
    }
    if lock_file.is_file() {
        let raw = fs::read_to_string(&lock_file)?;
        let lock: QuantModelLock = serde_json::from_str(&raw).context("parse model_lock.json")?;
        lock.verify_integrity()?;
        return Ok(Some(lock));
    }
    Ok(None)
}

fn spawn_strategy_bundle(
    folder: &Path,
    cfg: StrategyBundleConfig,
    engine_cfg: &EngineConfig,
    all_contracts: &HashMap<u32, ContractSpec>,
    tx_events: Sender<ChildEvent>,
) -> Result<SupervisedStrategyProc> {
    let abs_folder = fs::canonicalize(folder)
        .with_context(|| format!("canonicalize strategy folder {}", folder.display()))?;
    let bin_path = abs_folder.join(&cfg.binary_name);
    if !bin_path.is_file() {
        bail!(
            "Strategy binary '{}' missing in '{}'",
            cfg.binary_name,
            abs_folder.display()
        );
    }

    let model_lock = load_or_pull_model_lock(
        &abs_folder,
        &cfg,
        &engine_cfg.quant_builder_url,
        Path::new(&engine_cfg.quant_builder_repo_dir),
        engine_cfg.auto_sync_quant_builder,
    )?;

    let pid = std::process::id();
    let uniq = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_micros() % 1_000_000)
        .unwrap_or(0);
    let sock_path = std::env::temp_dir().join(format!("arbiter_{}_{}_{}.sock", pid, cfg.strategy_id, uniq));
    let _ = fs::remove_file(&sock_path);
    let listener = UnixListener::bind(&sock_path)
        .with_context(|| format!("bind Unix socket {}", sock_path.display()))?;
    listener.set_nonblocking(false)?;

    let child = Command::new(&bin_path)
        .current_dir(&abs_folder)
        .env("ARBITER_IPC_SOCKET", &sock_path)
        .env("ARBITER_STRATEGY_ID", &cfg.strategy_id)
        .stdin(Stdio::null())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .with_context(|| format!("spawn strategy binary {}", bin_path.display()))?;

    let (mut stream, _) = listener
        .accept()
        .with_context(|| format!("accept IPC connection from strategy '{}'", cfg.strategy_id))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;

    let strat_contracts: Vec<ContractSpec> = cfg
        .contract_ids
        .iter()
        .filter_map(|id| all_contracts.get(id).cloned())
        .collect();

    let model_sha256 = model_lock.as_ref().map(|m| m.sha256_hash.clone());
    let init_msg = EngineToStrategyMsg::Init {
        strategy_id: cfg.strategy_id.clone(),
        execution_mode: engine_cfg.execution_mode,
        contracts: strat_contracts,
        params_json: serde_json::to_string(&cfg.params).unwrap_or_else(|_| "{}".to_string()),
        model_lock,
    };
    write_ipc_frame(&mut stream, &init_msg)?;

    // Wait synchronously for Ready handshake during spawn so startup validates SHA-256 model integrity
    let mut handshake_reader = BufReader::new(stream.try_clone()?);
    match read_ipc_frame::<_, StrategyToEngineMsg>(&mut handshake_reader)? {
        Some(StrategyToEngineMsg::Ready {
            strategy_id,
            binary_version,
            pinned_model_id,
            pinned_model_version,
            pinned_model_sha256,
        }) => {
            info!(
                "Spawned strategy '{}' (bin v{}) | model={:?} ({:?}) sha256={:?}",
                strategy_id,
                binary_version,
                pinned_model_id,
                pinned_model_version,
                pinned_model_sha256.as_deref().map(|s| &s[..s.len().min(12)])
            );
        }
        other => bail!(
            "Strategy '{}' failed Ready handshake (got {:?})",
            cfg.strategy_id,
            other
        ),
    }

    // Clear read timeout for dedicated background reader thread
    stream.set_read_timeout(None)?;
    let reader_stream = stream.try_clone()?;
    let sid_clone = cfg.strategy_id.clone();
    thread::spawn(move || {
        let mut rdr = BufReader::new(reader_stream);
        loop {
            match read_ipc_frame::<_, StrategyToEngineMsg>(&mut rdr) {
                Ok(Some(msg)) => {
                    if tx_events
                        .send(ChildEvent::Msg {
                            strategy_id: sid_clone.clone(),
                            msg,
                        })
                        .is_err()
                    {
                        break;
                    }
                }
                Ok(None) | Err(_) => {
                    let _ = tx_events.send(ChildEvent::Disconnected {
                        strategy_id: sid_clone,
                    });
                    break;
                }
            }
        }
    });

    let subscribed_contracts: HashSet<u32> = cfg.contract_ids.iter().copied().collect();
    let bin_mtime = file_mtime(&bin_path);
    Ok(SupervisedStrategyProc {
        config: cfg,
        folder_path: abs_folder,
        bin_mtime,
        model_sha256,
        sock_path,
        child,
        writer: stream,
        subscribed_contracts,
    })
}

fn scan_and_reconcile_strategies(
    strategies_dir: &Path,
    engine_cfg: &EngineConfig,
    coord: &mut ExecutionCoordinator,
    active_procs: &mut HashMap<String, SupervisedStrategyProc>,
    tx_events: &Sender<ChildEvent>,
    now_mono_ms: u64,
) -> Result<()> {
    if !strategies_dir.is_dir() {
        fs::create_dir_all(strategies_dir)?;
    }

    let mut seen_enabled = HashSet::new();
    let mut entries: Vec<PathBuf> = fs::read_dir(strategies_dir)?
        .filter_map(|e| e.ok().map(|x| x.path()))
        .filter(|p| {
            p.is_dir()
                && !p
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or("")
                    .starts_with('.')
        })
        .collect();
    entries.sort();

    for folder in entries {
        let toml_path = folder.join("strategy.toml");
        if !toml_path.is_file() {
            continue;
        }
        let raw_toml = match fs::read_to_string(&toml_path) {
            Ok(s) => s,
            Err(e) => {
                warn!("Cannot read {}: {}", toml_path.display(), e);
                continue;
            }
        };
        let cfg: StrategyBundleConfig = match toml::from_str(&raw_toml) {
            Ok(c) => c,
            Err(e) => {
                warn!("Invalid strategy.toml in {}: {}", folder.display(), e);
                continue;
            }
        };
        if !cfg.enabled {
            continue;
        }
        let sid = cfg.strategy_id.clone();
        seen_enabled.insert(sid.clone());

        let existing_lock = fs::read_to_string(folder.join("model_lock.json"))
            .ok()
            .and_then(|s| serde_json::from_str::<QuantModelLock>(&s).ok());
        coord.configure_strategy_profile(
            &cfg,
            StrategyRiskLimits {
                max_order_notional_usd: cfg.max_order_notional_usd,
                max_position_notional_usd: cfg.max_position_notional_usd,
                max_daily_drawdown_usd: cfg.max_daily_drawdown_usd,
                max_orders_per_sec: cfg.max_orders_per_sec,
                max_quote_age_ms: 8_000,
            },
            existing_lock.as_ref(),
        );

        let bin_path = folder.join(&cfg.binary_name);
        let cur_mtime = file_mtime(&bin_path);

        if let Some(proc_entry) = active_procs.get_mut(&sid) {
            // Check 1: Was a new strategy binary dropped in? -> Graceful hot-restart!
            if cur_mtime.is_some() && cur_mtime != proc_entry.bin_mtime {
                info!("Detected updated binary for '{}' — hot-restarting process", sid);
                let _ = coord.process_strategy_action(&sid, StrategyAction::CancelAllForStrategy, now_mono_ms);
                proc_entry.graceful_stop();
                active_procs.remove(&sid);
            } else {
                // Check 2: Was `model_lock.json` updated on disk (from Quant Builder evolution)? -> Live ModelHotReload!
                let lock_path = proc_entry.folder_path.join("model_lock.json");
                if lock_path.is_file() {
                    if let Ok(raw_l) = fs::read_to_string(&lock_path) {
                        if let Ok(new_lock) = serde_json::from_str::<QuantModelLock>(&raw_l) {
                            if Some(new_lock.sha256_hash.as_str()) != proc_entry.model_sha256.as_deref()
                                && new_lock.verify_integrity().is_ok()
                            {
                                info!(
                                    "Hot-reloading evolved Quant Builder model '{}' ({}) into running strategy '{}'",
                                    new_lock.model_id, new_lock.theory_version, sid
                                );
                                proc_entry.model_sha256 = Some(new_lock.sha256_hash.clone());
                                coord.update_strategy_model_metadata(&sid, &new_lock);
                                let _ = proc_entry.send(&EngineToStrategyMsg::ModelHotReload {
                                    model_lock: new_lock,
                                });
                            }
                        }
                    }
                }
            }
        }

        if !active_procs.contains_key(&sid) {
            match spawn_strategy_bundle(&folder, cfg, engine_cfg, &coord.contracts, tx_events.clone()) {
                Ok(proc_handle) => {
                    if let Ok(raw_l) = fs::read_to_string(proc_handle.folder_path.join("model_lock.json")) {
                        if let Ok(lk) = serde_json::from_str::<QuantModelLock>(&raw_l) {
                            coord.update_strategy_model_metadata(&sid, &lk);
                        }
                    }
                    active_procs.insert(sid, proc_handle);
                }
                Err(e) => {
                    error!("Failed to spawn strategy in {}: {:#}", folder.display(), e);
                }
            }
        }
    }

    // Stop any strategy that was disabled or removed from `--strategies-dir`
    let removed: Vec<String> = active_procs
        .keys()
        .filter(|k| !seen_enabled.contains(*k))
        .cloned()
        .collect();
    for sid in removed {
        info!("Unloading disabled/removed strategy '{}'", sid);
        let _ = coord.process_strategy_action(&sid, StrategyAction::CancelAllForStrategy, now_mono_ms);
        if let Some(mut p) = active_procs.remove(&sid) {
            p.graceful_stop();
        }
    }

    Ok(())
}

fn handle_single_reactor_event(
    ev: ChildEvent,
    coord: &mut ExecutionCoordinator,
    active_procs: &mut HashMap<String, SupervisedStrategyProc>,
    oracle_writer: &mut Option<UnixStream>,
    latest_oracle_ingest_ns: &mut u64,
    latest_book_mono_ms: &mut u64,
    oracle_books_processed: &mut u64,
    oracle_shutdown_requested: &mut bool,
    mono_origin: Instant,
) {
    let wall_mono_ms = mono_origin.elapsed().as_millis() as u64;
    let effective_mono_ms = (*latest_book_mono_ms).max(wall_mono_ms);

    match ev {
        ChildEvent::Msg { strategy_id, msg } => match msg {
            StrategyToEngineMsg::Actions { actions, .. } => {
                let mut out_reports = Vec::new();
                for act in actions {
                    let action_clone = act.clone();
                    let reps = coord.process_strategy_action(&strategy_id, act, effective_mono_ms);
                    // When connected to Super Oracle's shared broker/bank gateway, forward risk-approved orders immediately!
                    if let Some(ref mut ow) = oracle_writer {
                        let dispatch_ns = mono_origin.elapsed().as_nanos() as u64;
                        match action_clone {
                            StrategyAction::SubmitSingle { order } => {
                                if let Some(r0) = reps.first() {
                                    if !matches!(
                                        r0.state,
                                        OrderLifecycleState::Rejected | OrderLifecycleState::Cancelled
                                    ) {
                                        let _ = write_ipc_frame(
                                            ow,
                                            &ArbiterToOracleMsg::RouteSingleOrder {
                                                engine_order_id: r0.engine_order_id,
                                                strategy_id: strategy_id.clone(),
                                                order,
                                                trigger_oracle_ingest_ns: *latest_oracle_ingest_ns,
                                                arbiter_dispatch_ns: dispatch_ns,
                                            },
                                        );
                                    }
                                }
                            }
                            StrategyAction::SubmitAtomicGroup {
                                group_id,
                                legs,
                                hedge_on_partial,
                            } => {
                                let all_approved = !reps.is_empty()
                                    && reps.iter().all(|r| {
                                        !matches!(
                                            r.state,
                                            OrderLifecycleState::Rejected | OrderLifecycleState::Cancelled
                                        )
                                    });
                                if all_approved {
                                    let routed_legs: Vec<(u64, OrderIntent)> = reps
                                        .iter()
                                        .map(|r| r.engine_order_id)
                                        .zip(legs.into_iter())
                                        .collect();
                                    let _ = write_ipc_frame(
                                        ow,
                                        &ArbiterToOracleMsg::RouteAtomicGroup {
                                            group_id: reps
                                                .first()
                                                .and_then(|r| r.group_id)
                                                .unwrap_or(group_id),
                                            strategy_id: strategy_id.clone(),
                                            legs: routed_legs,
                                            hedge_on_partial,
                                            trigger_oracle_ingest_ns: *latest_oracle_ingest_ns,
                                            arbiter_dispatch_ns: dispatch_ns,
                                        },
                                    );
                                }
                            }
                            StrategyAction::CancelOrder { engine_order_id } => {
                                let _ = write_ipc_frame(
                                    ow,
                                    &ArbiterToOracleMsg::CancelBrokerOrder {
                                        engine_order_id,
                                        contract_id: 0,
                                        strategy_id: strategy_id.clone(),
                                    },
                                );
                            }
                            _ => {}
                        }
                    }
                    out_reports.extend(reps);
                }
                if let Some(proc_h) = active_procs.get_mut(&strategy_id) {
                    for rep in out_reports {
                        let _ = proc_h.send(&EngineToStrategyMsg::OrderUpdate { report: rep });
                    }
                }
            }
            StrategyToEngineMsg::Pong { .. } | StrategyToEngineMsg::Ready { .. } => {}
        },
        ChildEvent::Disconnected { strategy_id } => {
            if active_procs.remove(&strategy_id).is_some() {
                warn!(
                    "Strategy process '{}' disconnected/crashed — isolating & cancelling its open resting orders",
                    strategy_id
                );
                let _ = coord.process_strategy_action(
                    &strategy_id,
                    StrategyAction::CancelAllForStrategy,
                    effective_mono_ms,
                );
            }
        }
        ChildEvent::OracleConnected { mut writer } => {
            let contracts: Vec<ContractSpec> = coord.contracts.values().cloned().collect();
            let _ = write_ipc_frame(
                &mut writer,
                &ArbiterToOracleMsg::SubscribeContracts {
                    arbiter_instance_id: format!("arbiter-pid-{}", std::process::id()),
                    contracts,
                },
            );
            *oracle_writer = Some(writer);
        }
        ChildEvent::OracleMsg { msg } => match msg {
            OracleToArbiterMsg::Hello {
                oracle_node_id,
                protocol_version,
                venues,
            } => {
                info!(
                    "Connected to Super Oracle fast lane '{}' (proto v{}, venues={:?})",
                    oracle_node_id, protocol_version, venues
                );
            }
            OracleToArbiterMsg::OrderBook {
                book,
                oracle_ingest_ns,
            } => {
                *latest_oracle_ingest_ns = oracle_ingest_ns;
                *latest_book_mono_ms = (*latest_book_mono_ms).max(book.recv_mono_ms);
                *oracle_books_processed += 1;
                let book_now_ms = (*latest_book_mono_ms).max(wall_mono_ms);
                let cid = book.contract_id;
                let passive_reports = coord.on_market_book(book.clone(), book_now_ms);
                for rep in passive_reports {
                    if let Some(p) = active_procs.get_mut(&rep.strategy_id) {
                        let _ = p.send(&EngineToStrategyMsg::OrderUpdate { report: rep });
                    }
                }
                for proc_h in active_procs.values_mut() {
                    if proc_h.subscribed_contracts.contains(&cid) {
                        let _ = proc_h.send(&EngineToStrategyMsg::OrderBook { book: book.clone() });
                    }
                }
            }
            OracleToArbiterMsg::Trade { trade, .. } => {
                let cid = trade.contract_id;
                for proc_h in active_procs.values_mut() {
                    if proc_h.subscribed_contracts.contains(&cid) {
                        let _ = proc_h.send(&EngineToStrategyMsg::Trade {
                            trade: trade.clone(),
                        });
                    }
                }
            }
            OracleToArbiterMsg::BrokerExecutionReport { report } => {
                if let Some(p) = active_procs.get_mut(&report.strategy_id) {
                    let _ = p.send(&EngineToStrategyMsg::OrderUpdate { report });
                }
            }
            OracleToArbiterMsg::AccountBalance { account } => {
                for proc_h in active_procs.values_mut() {
                    let _ = proc_h.send(&EngineToStrategyMsg::AccountUpdate {
                        account: account.clone(),
                    });
                }
            }
            OracleToArbiterMsg::Heartbeat { seq, oracle_ts_ns } => {
                if let Some(ref mut ow) = oracle_writer {
                    let _ = write_ipc_frame(
                        ow,
                        &ArbiterToOracleMsg::HeartbeatAck {
                            seq,
                            oracle_ts_ns,
                            arbiter_ts_ns: mono_origin.elapsed().as_nanos() as u64,
                        },
                    );
                }
            }
            OracleToArbiterMsg::Shutdown => {
                *oracle_shutdown_requested = true;
            }
        },
        ChildEvent::OracleDisconnected => {
            *oracle_writer = None;
        }
    }
}

fn drain_strategy_events(
    rx_events: &Receiver<ChildEvent>,
    coord: &mut ExecutionCoordinator,
    active_procs: &mut HashMap<String, SupervisedStrategyProc>,
    mono_origin: Instant,
) {
    let mut oracle_writer = None;
    let mut latest_ns = 0u64;
    let mut latest_ms = 0u64;
    let mut count = 0u64;
    let mut shutdown = false;
    while let Ok(ev) = rx_events.try_recv() {
        handle_single_reactor_event(
            ev,
            coord,
            active_procs,
            &mut oracle_writer,
            &mut latest_ns,
            &mut latest_ms,
            &mut count,
            &mut shutdown,
            mono_origin,
        );
    }
}

fn spawn_super_oracle_listener(oracle_socket: &Path, tx_events: Sender<ChildEvent>) -> Result<()> {
    let _ = fs::remove_file(oracle_socket);
    if let Some(parent) = oracle_socket.parent() {
        fs::create_dir_all(parent)?;
    }
    let listener = UnixListener::bind(oracle_socket)
        .with_context(|| format!("bind Super Oracle fast-lane socket {}", oracle_socket.display()))?;
    info!(
        "Super Oracle zero-sleep binary fast lane listening on {}",
        oracle_socket.display()
    );

    thread::Builder::new()
        .name("arbiter-super-oracle-accept".into())
        .spawn(move || {
            for incoming in listener.incoming() {
                match incoming {
                    Ok(stream) => {
                        if let Ok(writer) = stream.try_clone() {
                            let _ = tx_events.send(ChildEvent::OracleConnected { writer });
                            let mut rdr = BufReader::with_capacity(64 * 1024, stream);
                            while let Ok(Some(msg)) = read_ipc_frame::<_, OracleToArbiterMsg>(&mut rdr) {
                                let is_shut = matches!(msg, OracleToArbiterMsg::Shutdown);
                                if tx_events.send(ChildEvent::OracleMsg { msg }).is_err() || is_shut {
                                    break;
                                }
                            }
                            let _ = tx_events.send(ChildEvent::OracleDisconnected);
                        }
                    }
                    Err(_) => break,
                }
            }
        })?;
    Ok(())
}

/// Streams a historical chronological sequence of `OrderBookSnapshot`s across all subscribed out-of-process
/// strategy binaries using a strict FIFO `Ping`/`Pong` barrier on every bar:
/// guarantees 100% deterministic tick-exact causality (zero lookahead, zero race conditions) at ~30,000+ bars/sec.
fn run_causal_bar_sequence(
    books: Vec<OrderBookSnapshot>,
    coord: &mut ExecutionCoordinator,
    active_procs: &mut HashMap<String, SupervisedStrategyProc>,
    rx_events: &Receiver<ChildEvent>,
    mono_origin: Instant,
    max_bars: u64,
) -> u64 {
    let mut seq_id: u64 = 1;
    let mut processed: u64 = 0;

    for book in books {
        processed += 1;
        let cid = book.contract_id;
        let bar_ts_ms = book.recv_mono_ms;

        let passive_reports = coord.on_market_book(book.clone(), bar_ts_ms);
        for rep in passive_reports {
            if let Some(p) = active_procs.get_mut(&rep.strategy_id) {
                let _ = p.send(&EngineToStrategyMsg::OrderUpdate { report: rep });
            }
        }

        let mut pending_pongs: HashSet<String> = HashSet::new();
        for (sid, proc_h) in active_procs.iter_mut() {
            if proc_h.subscribed_contracts.contains(&cid) {
                if proc_h.send(&EngineToStrategyMsg::OrderBook { book: book.clone() }).is_ok()
                    && proc_h
                        .send(&EngineToStrategyMsg::Ping {
                            seq: seq_id,
                            ts_ms: bar_ts_ms,
                        })
                        .is_ok()
                {
                    pending_pongs.insert(sid.clone());
                }
            }
        }

        let mut oracle_writer: Option<UnixStream> = None;
        let mut latest_ns: u64 = 0;
        let mut latest_ms: u64 = bar_ts_ms;
        let mut count_dummy: u64 = 0;
        let mut shut_dummy = false;

        while !pending_pongs.is_empty() {
            match rx_events.recv_timeout(Duration::from_secs(3)) {
                Ok(ChildEvent::Msg {
                    strategy_id,
                    msg: StrategyToEngineMsg::Pong { seq, .. },
                }) => {
                    if seq == seq_id {
                        pending_pongs.remove(&strategy_id);
                    }
                }
                Ok(ChildEvent::Disconnected { strategy_id }) => {
                    pending_pongs.remove(&strategy_id);
                    handle_single_reactor_event(
                        ChildEvent::Disconnected { strategy_id },
                        coord,
                        active_procs,
                        &mut oracle_writer,
                        &mut latest_ns,
                        &mut latest_ms,
                        &mut count_dummy,
                        &mut shut_dummy,
                        mono_origin,
                    );
                }
                Ok(other_ev) => {
                    handle_single_reactor_event(
                        other_ev,
                        coord,
                        active_procs,
                        &mut oracle_writer,
                        &mut latest_ns,
                        &mut latest_ms,
                        &mut count_dummy,
                        &mut shut_dummy,
                        mono_origin,
                    );
                }
                Err(_) => break,
            }
        }

        seq_id += 1;
        if max_bars > 0 && processed >= max_bars {
            break;
        }
    }
    processed
}

struct PublishedMetricsCache {
    portfolio: PortfolioInvestmentSnapshot,
    prometheus_text: String,
}

fn spawn_metrics_http_server(bind_addr: &str, cache: Arc<RwLock<PublishedMetricsCache>>) -> Result<()> {
    let listener = TcpListener::bind(bind_addr)
        .with_context(|| format!("bind Arbiter HTTP metrics server on {bind_addr}"))?;
    info!(
        "Arbiter Investment Analytics & Prometheus HTTP API listening on http://{} (/v1/arbiter/portfolio, /v1/arbiter/strategies, /v1/arbiter/metrics)",
        bind_addr
    );
    thread::Builder::new()
        .name("arbiter-metrics-http".into())
        .spawn(move || {
            for incoming in listener.incoming().flatten() {
                let _ = incoming.set_read_timeout(Some(Duration::from_secs(2)));
                let _ = incoming.set_write_timeout(Some(Duration::from_secs(2)));
                let mut rdr = BufReader::new(&incoming);
                let mut req_line = String::new();
                if rdr.read_line(&mut req_line).is_err() {
                    continue;
                }
                let raw_path = req_line.split_whitespace().nth(1).unwrap_or("/");
                let path = raw_path.split('?').next().unwrap_or("/");

                let Ok(guard) = cache.read() else { continue };
                let (status, content_type, body) = match path {
                    "/metrics" | "/v1/arbiter/metrics" => (
                        "200 OK",
                        "text/plain; version=0.0.4; charset=utf-8",
                        guard.prometheus_text.clone(),
                    ),
                    "/" | "/v1/arbiter/status" | "/v1/arbiter/portfolio" => (
                        "200 OK",
                        "application/json; charset=utf-8",
                        serde_json::to_string_pretty(&guard.portfolio).unwrap_or_else(|_| "{}".into()),
                    ),
                    "/v1/arbiter/strategies" => (
                        "200 OK",
                        "application/json; charset=utf-8",
                        serde_json::to_string_pretty(&guard.portfolio.strategies)
                            .unwrap_or_else(|_| "[]".into()),
                    ),
                    p if p.starts_with("/v1/arbiter/strategies/") => {
                        let sid = p.trim_start_matches("/v1/arbiter/strategies/").trim_matches('/');
                        if let Some(found) = guard.portfolio.strategies.iter().find(|s| s.strategy_id == sid) {
                            (
                                "200 OK",
                                "application/json; charset=utf-8",
                                serde_json::to_string_pretty(found).unwrap_or_else(|_| "{}".into()),
                            )
                        } else {
                            (
                                "404 Not Found",
                                "application/json; charset=utf-8",
                                serde_json::json!({"error": format!("strategy '{}' not found", sid)}).to_string(),
                            )
                        }
                    }
                    _ => (
                        "404 Not Found",
                        "application/json; charset=utf-8",
                        serde_json::json!({"error": "unknown route", "routes": ["/v1/arbiter/portfolio", "/v1/arbiter/strategies", "/v1/arbiter/strategies/<id>", "/v1/arbiter/metrics"]}).to_string(),
                    ),
                };
                drop(guard);

                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nAccess-Control-Allow-Origin: *\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let mut stream = incoming;
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        })?;
    Ok(())
}

fn sync_published_metrics_and_checkpoints(
    coord: &ExecutionCoordinator,
    metrics_cache: &Option<Arc<RwLock<PublishedMetricsCache>>>,
    ledger_path: Option<&Path>,
    export_report_path: Option<&Path>,
) {
    let ts_now = now_epoch_ms();
    if metrics_cache.is_some() || export_report_path.is_some() {
        let snap = coord.portfolio_investment_snapshot(ts_now);
        if let Some(exp_p) = export_report_path {
            if let Some(parent) = exp_p.parent() {
                if !parent.as_os_str().is_empty() {
                    let _ = fs::create_dir_all(parent);
                }
            }
            if let Ok(json_bytes) = serde_json::to_vec_pretty(&snap) {
                let tmp = exp_p.with_extension("json.tmp");
                if fs::write(&tmp, json_bytes).is_ok() {
                    let _ = fs::rename(&tmp, exp_p);
                }
            }
        }
        if let Some(ref c) = metrics_cache {
            let prom = coord.render_prometheus_metrics(ts_now);
            if let Ok(mut w) = c.write() {
                w.portfolio = snap;
                w.prometheus_text = prom;
            }
        }
    }
    if let Some(lp) = ledger_path {
        let _ = coord.save_ledger_snapshot(lp);
    }
}

#[allow(clippy::too_many_arguments)]
fn run_engine(
    config_path: &Path,
    strategies_dir: &Path,
    feed: FeedSource,
    oracle_socket: &Path,
    yahoo_interval: &str,
    yahoo_range: &str,
    yahoo_warmup_range: &str,
    max_cycles: u64,
    cycle_sleep_ms: u64,
    metrics_bind_cli: &str,
    ledger_state_cli: &str,
    export_report_cli: &str,
) -> Result<()> {
    let raw_cfg = fs::read_to_string(config_path)
        .with_context(|| format!("read engine config {}", config_path.display()))?;
    let engine_cfg: EngineConfig = toml::from_str(&raw_cfg).context("parse arbiter.toml")?;

    // Log env credential status across configured venues (never logging secret values!)
    let mut checked_venues = HashSet::new();
    for c in &engine_cfg.contracts {
        if checked_venues.insert(c.venue.clone()) {
            let st = check_env_credentials(&c.venue);
            info!(
                "Venue {:10} | mode={:?} | live_env_keys_present={} (checked {:?})",
                st.venue, engine_cfg.execution_mode, st.has_live_trading_keys, st.env_vars_checked
            );
        }
    }

    let mono_origin = Instant::now();
    let audit_opt = if engine_cfg.audit_log_path.trim().is_empty() {
        None
    } else {
        Some(Path::new(engine_cfg.audit_log_path.trim()))
    };
    let mut coord = ExecutionCoordinator::new(
        engine_cfg.execution_mode,
        engine_cfg.contracts.clone(),
        audit_opt,
    )?;

    let eff_ledger_str = if !ledger_state_cli.trim().is_empty() {
        ledger_state_cli.trim()
    } else {
        engine_cfg.ledger_state_path.trim()
    };
    let ledger_path_opt = if eff_ledger_str.is_empty() {
        None
    } else {
        Some(PathBuf::from(eff_ledger_str))
    };
    let mut restored_persisted_ledger = false;
    if let Some(ref lp) = ledger_path_opt {
        if matches!(feed, FeedSource::Live | FeedSource::SuperOracle) {
            if coord.load_ledger_snapshot(lp)? {
                restored_persisted_ledger = true;
                info!("Restored persisted strategy ledgers & closed trade blotters from {}", lp.display());
            }
        }
    }

    let export_report_opt = if export_report_cli.trim().is_empty() {
        None
    } else {
        Some(PathBuf::from(export_report_cli.trim()))
    };

    let eff_bind = if !metrics_bind_cli.trim().is_empty() {
        metrics_bind_cli.trim()
    } else {
        engine_cfg.metrics_bind.trim()
    };
    let metrics_cache: Option<Arc<RwLock<PublishedMetricsCache>>> = if !eff_bind.is_empty() {
        let ts0 = now_epoch_ms();
        let c = Arc::new(RwLock::new(PublishedMetricsCache {
            portfolio: coord.portfolio_investment_snapshot(ts0),
            prometheus_text: coord.render_prometheus_metrics(ts0),
        }));
        spawn_metrics_http_server(eff_bind, c.clone())?;
        Some(c)
    } else {
        None
    };

    let (tx_events, rx_events) = mpsc::channel::<ChildEvent>();
    let mut active_procs: HashMap<String, SupervisedStrategyProc> = HashMap::new();

    scan_and_reconcile_strategies(
        strategies_dir,
        &engine_cfg,
        &mut coord,
        &mut active_procs,
        &tx_events,
        0,
    )?;
    info!(
        "Arbiter Supervisor active: {} strategy binary process(es) running from {}",
        active_procs.len(),
        strategies_dir.display()
    );

    let mut sim_feed = DeterministicMicrostructureFeed::new();
    let mut cycle: u64 = 0;
    let mut last_reconcile = Instant::now();

    if feed == FeedSource::YahooReplay {
        info!(
            "Downloading parallel Yahoo 23/5 historical L2 bars (interval={}, range={})...",
            yahoo_interval, yahoo_range
        );
        let dl_start = Instant::now();
        let hist_books =
            fetch_yahoo_235_historical_l2_series(&engine_cfg.contracts, yahoo_interval, yahoo_range)?;
        info!(
            "Loaded {} completed grid-aligned 23/5 bars in {:.2}s — running zero-sleep causal IPC replay...",
            hist_books.len(),
            dl_start.elapsed().as_secs_f64()
        );
        let rep_start = Instant::now();
        let count = run_causal_bar_sequence(
            hist_books,
            &mut coord,
            &mut active_procs,
            &rx_events,
            mono_origin,
            max_cycles,
        );
        info!(
            "Completed causal out-of-process replay of {} L2 bars in {:.3}s ({:.0} bars/sec)",
            count,
            rep_start.elapsed().as_secs_f64(),
            (count as f64) / rep_start.elapsed().as_secs_f64().max(1e-6)
        );
    } else if feed == FeedSource::SuperOracle {
        // Pure zero-sleep event-driven push reactor: wakes immediately via OS futex/kqueue on socket frames!
        spawn_super_oracle_listener(oracle_socket, tx_events.clone())?;
        let mut oracle_writer: Option<UnixStream> = None;
        let mut latest_oracle_ingest_ns: u64 = 0;
        let mut latest_book_mono_ms: u64 = 0;
        let mut oracle_books_processed: u64 = 0;
        let mut oracle_shutdown_requested = false;

        loop {
            match rx_events.recv_timeout(Duration::from_millis(250)) {
                Ok(first_ev) => {
                    handle_single_reactor_event(
                        first_ev,
                        &mut coord,
                        &mut active_procs,
                        &mut oracle_writer,
                        &mut latest_oracle_ingest_ns,
                        &mut latest_book_mono_ms,
                        &mut oracle_books_processed,
                        &mut oracle_shutdown_requested,
                        mono_origin,
                    );
                    while let Ok(ev) = rx_events.try_recv() {
                        handle_single_reactor_event(
                            ev,
                            &mut coord,
                            &mut active_procs,
                            &mut oracle_writer,
                            &mut latest_oracle_ingest_ns,
                            &mut latest_book_mono_ms,
                            &mut oracle_books_processed,
                            &mut oracle_shutdown_requested,
                            mono_origin,
                        );
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }

            if last_reconcile.elapsed() >= Duration::from_secs(2) {
                let now_ms = mono_origin.elapsed().as_millis() as u64;
                let _ = scan_and_reconcile_strategies(
                    strategies_dir,
                    &engine_cfg,
                    &mut coord,
                    &mut active_procs,
                    &tx_events,
                    now_ms,
                );
                sync_published_metrics_and_checkpoints(
                    &coord,
                    &metrics_cache,
                    ledger_path_opt.as_deref(),
                    export_report_opt.as_deref(),
                );
                last_reconcile = Instant::now();
            }

            if oracle_shutdown_requested || (max_cycles > 0 && oracle_books_processed >= max_cycles) {
                break;
            }
        }
        let _ = fs::remove_file(oracle_socket);
    } else {
        if feed == FeedSource::Live && !yahoo_warmup_range.trim().is_empty() {
            info!(
                "Pre-warming strategies on completed Yahoo 23/5 {} ({}) bars in Shadow mode before live quotes...",
                yahoo_interval, yahoo_warmup_range
            );
            let saved_mode = coord.mode;
            coord.mode = ExecutionMode::Shadow;
            let warm_books = fetch_yahoo_235_historical_l2_series(
                &engine_cfg.contracts,
                yahoo_interval,
                yahoo_warmup_range.trim(),
            )?;
            let w_cnt = run_causal_bar_sequence(
                warm_books,
                &mut coord,
                &mut active_procs,
                &rx_events,
                mono_origin,
                0,
            );
            coord.mode = saved_mode;
            if !restored_persisted_ledger {
                coord.anchor_forward_inception(now_epoch_ms());
            }
            info!(
                "Pre-warmed strategies across {} completed historical 23/5 bars (0 historical trades executed; live forward book active!)",
                w_cnt
            );
        }

        loop {
            cycle += 1;
            let now_ms = mono_origin.elapsed().as_millis() as u64;

            // Periodically hot-scan `--strategies-dir` for newly dropped binaries or evolved Quant Builder model_lock.json
            if last_reconcile.elapsed() >= Duration::from_secs(2) {
                let _ = scan_and_reconcile_strategies(
                    strategies_dir,
                    &engine_cfg,
                    &mut coord,
                    &mut active_procs,
                    &tx_events,
                    now_ms,
                );
                sync_published_metrics_and_checkpoints(
                    &coord,
                    &metrics_cache,
                    ledger_path_opt.as_deref(),
                    export_report_opt.as_deref(),
                );
                last_reconcile = Instant::now();
            }

            // Fetch next batch of L2 order books
            let books: Vec<OrderBookSnapshot> = match feed {
                FeedSource::Sim => sim_feed.next_batch(&engine_cfg.contracts, mono_origin),
                FeedSource::Live => {
                    let mut live_batch = Vec::new();
                    for c in &engine_cfg.contracts {
                        let res = match c.venue.as_str() {
                            "KRAKEN" => fetch_kraken_live_l2_book(c, mono_origin),
                            "BITSTAMP" => fetch_bitstamp_live_l2_book(c, mono_origin),
                            "YAHOO235" => fetch_yahoo_235_live_book(c, mono_origin),
                            _ => continue,
                        };
                        match res {
                            Ok(b) => live_batch.push(b),
                            Err(e) => warn!("Live feed warning on {}:{}: {}", c.venue, c.symbol, e),
                        }
                    }
                    live_batch
                }
                FeedSource::SuperOracle | FeedSource::YahooReplay => unreachable!(),
            };

            for book in books {
                let cid = book.contract_id;
                let passive_reports = coord.on_market_book(book.clone(), now_ms);
                for rep in passive_reports {
                    if let Some(p) = active_procs.get_mut(&rep.strategy_id) {
                        let _ = p.send(&EngineToStrategyMsg::OrderUpdate { report: rep });
                    }
                }

                // Fan-out book only to strategy processes subscribed to `cid`
                for proc_h in active_procs.values_mut() {
                    if proc_h.subscribed_contracts.contains(&cid) {
                        let _ = proc_h.send(&EngineToStrategyMsg::OrderBook { book: book.clone() });
                    }
                }
            }

            // Give child processes a brief micro-window to respond on IPC, then drain actions
            thread::sleep(Duration::from_millis(cycle_sleep_ms.min(15)));
            drain_strategy_events(&rx_events, &mut coord, &mut active_procs, mono_origin);

            if cycle_sleep_ms > 15 {
                thread::sleep(Duration::from_millis(cycle_sleep_ms - 15));
                drain_strategy_events(&rx_events, &mut coord, &mut active_procs, mono_origin);
            }
            if metrics_cache.is_some() {
                sync_published_metrics_and_checkpoints(&coord, &metrics_cache, None, None);
            }

            if max_cycles > 0 && cycle >= max_cycles {
                break;
            }
        }
    }

    sync_published_metrics_and_checkpoints(
        &coord,
        &metrics_cache,
        if matches!(feed, FeedSource::Live | FeedSource::SuperOracle) {
            ledger_path_opt.as_deref()
        } else {
            None
        },
        export_report_opt.as_deref(),
    );

    println!("{}", coord.format_investment_scorecard_table(now_epoch_ms()));

    for (_, mut p) in active_procs {
        p.graceful_stop();
    }
    Ok(())
}

fn install_strategy_bundle(
    source_dir: &Path,
    strategies_dir: &Path,
    qb_url: &str,
    qb_dir: &Path,
) -> Result<()> {
    let toml_p = source_dir.join("strategy.toml");
    if !toml_p.is_file() {
        bail!("Source bundle {} is missing strategy.toml", source_dir.display());
    }
    let cfg: StrategyBundleConfig =
        toml::from_str(&fs::read_to_string(&toml_p)?).context("validate strategy.toml")?;
    let bin_src = source_dir.join(&cfg.binary_name);
    if !bin_src.is_file() {
        bail!(
            "Compiled binary '{}' not found in {}",
            cfg.binary_name,
            source_dir.display()
        );
    }

    fs::create_dir_all(strategies_dir)?;
    let staging = strategies_dir.join(format!(".staging_{}_{}", cfg.strategy_id, std::process::id()));
    if staging.exists() {
        fs::remove_dir_all(&staging)?;
    }
    fs::create_dir_all(&staging)?;

    let bin_dst = staging.join(&cfg.binary_name);
    fs::copy(&bin_src, &bin_dst)?;
    let mut perms = fs::metadata(&bin_dst)?.permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&bin_dst, perms)?;

    fs::copy(&toml_p, staging.join("strategy.toml"))?;
    let lock_src = source_dir.join("model_lock.json");
    if lock_src.is_file() {
        fs::copy(&lock_src, staging.join("model_lock.json"))?;
    }

    // Always pull & verify the latest SHA-256 model lock from Quant Builder if configured
    let lock_opt = load_or_pull_model_lock(&staging, &cfg, qb_url, qb_dir, true)?;

    let final_dst = strategies_dir.join(&cfg.strategy_id);
    if final_dst.exists() {
        fs::remove_dir_all(&final_dst)?;
    }
    fs::rename(&staging, &final_dst)?;

    println!(
        "Installed strategy '{}' -> {} (model={:?})",
        cfg.strategy_id,
        final_dst.display(),
        lock_opt.map(|m| format!("{} {} [{}]", m.model_id, m.theory_version, &m.sha256_hash[..12]))
    );
    Ok(())
}

fn sync_all_installed_models(strategies_dir: &Path, qb_url: &str, qb_dir: &Path) -> Result<()> {
    if !strategies_dir.is_dir() {
        println!("Strategies dir {} does not exist yet.", strategies_dir.display());
        return Ok(());
    }
    let mut updated = 0usize;
    for entry in fs::read_dir(strategies_dir)? {
        let folder = entry?.path();
        let toml_p = folder.join("strategy.toml");
        if !folder.is_dir() || !toml_p.is_file() {
            continue;
        }
        let cfg: StrategyBundleConfig = toml::from_str(&fs::read_to_string(&toml_p)?)?;
        if let Some(ref mid) = cfg.quant_builder_model_id {
            let lock = pull_latest_model_from_quant_builder(qb_url, Some(qb_dir), mid)?;
            let lock_path = folder.join("model_lock.json");
            let prev_sha = if lock_path.is_file() {
                serde_json::from_str::<QuantModelLock>(&fs::read_to_string(&lock_path)?)
                    .ok()
                    .map(|m| m.sha256_hash)
            } else {
                None
            };
            let changed = prev_sha.as_deref() != Some(lock.sha256_hash.as_str());
            let tmp = folder.join(".model_lock.json.tmp");
            fs::write(&tmp, serde_json::to_string_pretty(&lock)?)?;
            fs::rename(&tmp, &lock_path)?;
            println!(
                "  {:28} <- {:28} ({}) sha256={} [{}]",
                cfg.strategy_id,
                lock.model_id,
                lock.theory_version,
                &lock.sha256_hash[..12],
                if changed { "UPDATED" } else { "UP-TO-DATE" }
            );
            if changed {
                updated += 1;
            }
        }
    }
    println!("Quant Builder model sync complete ({} updated).", updated);
    Ok(())
}

fn list_installed_strategies(strategies_dir: &Path) -> Result<()> {
    if !strategies_dir.is_dir() {
        println!("No strategies directory at {}", strategies_dir.display());
        return Ok(());
    }
    println!("Installed Strategy Bundles in {}:", strategies_dir.display());
    for entry in fs::read_dir(strategies_dir)? {
        let folder = entry?.path();
        let toml_p = folder.join("strategy.toml");
        if !folder.is_dir() || !toml_p.is_file() {
            continue;
        }
        let cfg: StrategyBundleConfig = toml::from_str(&fs::read_to_string(&toml_p)?)?;
        let bin_ok = folder.join(&cfg.binary_name).is_file();
        let lock_info = fs::read_to_string(folder.join("model_lock.json"))
            .ok()
            .and_then(|s| serde_json::from_str::<QuantModelLock>(&s).ok())
            .map(|m| format!("{} ({}) [{}]", m.model_id, m.theory_version, &m.sha256_hash[..10]))
            .unwrap_or_else(|| "none".to_string());
        println!(
            "  • {:28} | enabled={:5} | bin_ok={:5} | capital=${:9.0} | contracts={:?} | quant_model={}",
            cfg.strategy_id,
            cfg.enabled,
            bin_ok,
            cfg.effective_allocated_capital_usd(),
            cfg.contract_ids,
            lock_info
        );
    }
    Ok(())
}

fn is_compiled_binary_header(bytes: &[u8]) -> bool {
    if bytes.len() >= 4 {
        let m4 = [bytes[0], bytes[1], bytes[2], bytes[3]];
        // ELF (`\x7FELF`), Mach-O 32/64/Fat (`FEEDFACE`, `FEEDFACF`, `CAFEBABE` BE/LE), WebAssembly (`\0asm`)
        if m4 == [0x7F, b'E', b'L', b'F']
            || m4 == [0xFE, 0xED, 0xFA, 0xCE]
            || m4 == [0xCE, 0xFA, 0xED, 0xFE]
            || m4 == [0xFE, 0xED, 0xFA, 0xCF]
            || m4 == [0xCF, 0xFA, 0xED, 0xFE]
            || m4 == [0xCA, 0xFE, 0xBA, 0xBE]
            || m4 == [0xBE, 0xBA, 0xFE, 0xCA]
            || m4 == [0x00, b'a', b's', b'm']
        {
            return true;
        }
    }
    // Windows PE (`MZ`)
    if bytes.len() >= 2 && bytes[0] == b'M' && bytes[1] == b'Z' && std::str::from_utf8(bytes).is_err() {
        return true;
    }
    false
}

fn audit_public_repo_safety(repo_dir: &Path) -> Result<()> {
    let forbidden_substrings = [
        "Interactive Brokers LLC. All rights reserved",
        "IB API Non-Commercial License",
        "postgresql://mqt:",
        "\"apiSecret\"",
        "\"private_key\"",
        "BEGIN PRIVATE KEY",
        "BEGIN RSA PRIVATE KEY",
        "/Users/",
        "/home/",
    ];
    let forbidden_extensions = ["bin", "so", "dylib", "dll", "exe", "wasm", "a", "o", "rlib"];
    let mut violations = Vec::new();
    let mut scanned_files = 0usize;
    let mut strategy_tomls = Vec::new();

    // Enforce that `examples/` contains ONLY the single `sample_strategy_template` directory
    let examples_dir = repo_dir.join("examples");
    if examples_dir.is_dir() {
        for entry in fs::read_dir(&examples_dir)? {
            let p = entry?.path();
            let name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
            if name.starts_with('.') {
                continue;
            }
            if name != "sample_strategy_template" {
                violations.push(format!(
                    "{}: unexpected directory/file in examples/ (only 'sample_strategy_template' is permitted in public repo)",
                    p.display()
                ));
            }
        }
    }

    fn walk(
        root: &Path,
        dir: &Path,
        banned: &[&str],
        banned_exts: &[&str],
        strat_tomls: &mut Vec<PathBuf>,
        out: &mut Vec<String>,
        count: &mut usize,
    ) -> Result<()> {
        for entry in fs::read_dir(dir)? {
            let p = entry?.path();
            let name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
            if matches!(name, ".git" | "target" | "runtime" | "logs") {
                continue;
            }
            if p.is_dir() {
                if matches!(
                    name,
                    "strategies" | "binaries" | "installed_strategies" | "private_strategies"
                ) {
                    out.push(format!(
                        "{}: strategy/binary drop-in directory must live outside the public arbiter repository",
                        p.display()
                    ));
                }
                walk(root, &p, banned, banned_exts, strat_tomls, out, count)?;
            } else if p.is_file() {
                *count += 1;
                if name == "strategy.toml" {
                    strat_tomls.push(p.strip_prefix(root).unwrap_or(&p).to_path_buf());
                }
                if name == "model_lock.json" {
                    out.push(format!(
                        "{}: production model_lock.json must never be committed to public arbiter repo",
                        p.display()
                    ));
                }
                if let Some(ext) = p.extension().and_then(|e| e.to_str()) {
                    if banned_exts.iter().any(|b| ext.eq_ignore_ascii_case(b)) {
                        out.push(format!(
                            "{}: compiled binary/library extension '.{}' is strictly forbidden in public repo",
                            p.display(),
                            ext
                        ));
                    }
                }

                let raw_bytes = fs::read(&p).with_context(|| format!("read {}", p.display()))?;
                if is_compiled_binary_header(&raw_bytes) {
                    out.push(format!(
                        "{}: compiled executable/library binary header detected — strategy & engine binaries are strictly forbidden!",
                        p.display()
                    ));
                    continue;
                }

                // Every file in the public repo must be pure UTF-8 source/config text (zero opaque binary blobs)
                match std::str::from_utf8(&raw_bytes) {
                    Ok(txt) => {
                        let is_self = p.ends_with("crates/arbiter-daemon/src/main.rs");
                        for b in banned {
                            if !is_self && txt.contains(b) {
                                out.push(format!("{}: contains forbidden pattern '{}'", p.display(), b));
                            }
                        }
                    }
                    Err(_) => {
                        if name != ".DS_Store" {
                            out.push(format!(
                                "{}: non-UTF8 binary file detected — only plain-text source files are permitted in public repo",
                                p.display()
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    walk(
        repo_dir,
        repo_dir,
        &forbidden_substrings,
        &forbidden_extensions,
        &mut strategy_tomls,
        &mut violations,
        &mut scanned_files,
    )?;

    if strategy_tomls.len() != 1
        || strategy_tomls[0] != Path::new("examples/sample_strategy_template/strategy.toml")
    {
        violations.push(format!(
            "Public repo must contain ONLY the single sample strategy ('examples/sample_strategy_template/strategy.toml'), found: {:?}",
            strategy_tomls
        ));
    }

    if !violations.is_empty() {
        for v in &violations {
            eprintln!("PUBLIC AUDIT VIOLATION: {}", v);
        }
        bail!("Public safety audit FAILED with {} violation(s)!", violations.len());
    }
    println!(
        "PUBLIC REPO SAFETY AUDIT PASSED: {} pure-text files scanned — 0 compiled binaries, strictly 1 sample strategy template, 0 secrets, 0 proprietary headers.",
        scanned_files
    );
    Ok(())
}

fn bench_super_oracle_roundtrip_latency(
    config_path: &Path,
    strategies_dir: &Path,
    iterations: usize,
) -> Result<()> {
    let sock_path = std::env::temp_dir().join(format!("arbiter_oracle_bench_{}.sock", std::process::id()));
    let _ = fs::remove_file(&sock_path);

    let cfg_owned = config_path.to_path_buf();
    let strat_owned = strategies_dir.to_path_buf();
    let sock_owned = sock_path.clone();

    let engine_handle = thread::spawn(move || {
        run_engine(
            &cfg_owned,
            &strat_owned,
            FeedSource::SuperOracle,
            &sock_owned,
            "5m",
            "60d",
            "",
            0,
            0,
            "",
            "",
            "",
        )
    });

    // Wait for Arbiter reactor to spawn strategies and bind the Super Oracle Unix Domain Socket
    let wait_start = Instant::now();
    while !sock_path.exists() {
        if wait_start.elapsed() > Duration::from_secs(10) {
            bail!("Timed out waiting for Arbiter Super Oracle socket {}", sock_path.display());
        }
        thread::sleep(Duration::from_millis(15));
    }

    let tap = SuperOracleFastLaneTap::connect(
        &sock_path,
        "super-oracle-local-bench",
        vec!["KRAKEN".into(), "BITSTAMP".into()],
    )?;

    // Wait for initial SubscribeContracts frame from Arbiter
    let _ = tap.recv_routed_order_timeout(Duration::from_secs(2));

    let bench_origin = Instant::now();
    let mut latencies_us: Vec<f64> = Vec::with_capacity(iterations);

    // Seed resting books on 101 (KRAKEN) and 102 (BITSTAMP) first
    let make_l2 = |cid: u32, venue: &str, sym: &str, mid: f64, recv_mono_ms: u64| OrderBookSnapshot {
        contract_id: cid,
        venue: venue.to_string(),
        symbol: sym.to_string(),
        exchange_ts_ms: 1_760_000_000_000 + recv_mono_ms,
        recv_mono_ms,
        bids: (0..5)
            .map(|i| BookLevel {
                price: mid - 8.0 - (i as f64) * 4.0,
                size: 1.5,
            })
            .collect(),
        asks: (0..5)
            .map(|i| BookLevel {
                price: mid + 8.0 + (i as f64) * 4.0,
                size: 1.5,
            })
            .collect(),
        bar_ohlc: None,
    };

    let mut sim_clock_ms: u64 = 1_000;
    tap.try_fanout_order_book(make_l2(101, "KRAKEN", "XXBTZUSD", 96_000.0, sim_clock_ms), 0);
    tap.try_fanout_order_book(make_l2(102, "BITSTAMP", "BTCUSD", 96_000.0, sim_clock_ms), 0);
    thread::sleep(Duration::from_millis(25));
    while tap.try_recv_routed_order().is_some() {}

    let warmup = 20usize;
    for i in 0..(iterations + warmup) {
        sim_clock_ms += 150;
        // Alternate dislocation side each iteration so inventory oscillates cleanly around 0.0 BTC
        let (kraken_mid, bitstamp_mid) = if i % 2 == 0 {
            (95_820.0, 96_180.0)
        } else {
            (96_180.0, 95_820.0)
        };

        // Update leg A silently at current clock, then stamp `t0_ns` on leg B trigger tick!
        tap.try_fanout_order_book(make_l2(101, "KRAKEN", "XXBTZUSD", kraken_mid, sim_clock_ms), 0);
        // Drain any accidental trigger from leg A against prior leg B before measuring leg B trigger
        thread::sleep(Duration::from_micros(250));
        while tap.try_recv_routed_order().is_some() {}

        sim_clock_ms += 30;
        let t0_ns = bench_origin.elapsed().as_nanos() as u64;
        tap.try_fanout_order_book(
            make_l2(102, "BITSTAMP", "BTCUSD", bitstamp_mid, sim_clock_ms),
            t0_ns,
        );

        match tap.recv_routed_order_timeout(Duration::from_millis(250)) {
            Some(ArbiterToOracleMsg::RouteAtomicGroup {
                trigger_oracle_ingest_ns,
                ..
            })
            | Some(ArbiterToOracleMsg::RouteSingleOrder {
                trigger_oracle_ingest_ns,
                ..
            }) => {
                let t1_ns = bench_origin.elapsed().as_nanos() as u64;
                if trigger_oracle_ingest_ns == t0_ns && i >= warmup {
                    let rtt_us = (t1_ns.saturating_sub(t0_ns)) as f64 / 1_000.0;
                    latencies_us.push(rtt_us);
                }
            }
            _ => {}
        }
    }

    tap.shutdown();
    let _ = engine_handle.join();
    let _ = fs::remove_file(&sock_path);

    if latencies_us.is_empty() {
        bail!(
            "No round-trip routed orders captured — ensure a 2-leg strategy (e.g. examples/sample_strategy_template) is installed in {}",
            strategies_dir.display()
        );
    }
    latencies_us.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = latencies_us.len();
    let min_us = latencies_us[0];
    let p50_us = latencies_us[n / 2];
    let p95_us = latencies_us[((n as f64 * 0.95) as usize).min(n - 1)];
    let p99_us = latencies_us[((n as f64 * 0.99) as usize).min(n - 1)];
    let mean_us = latencies_us.iter().sum::<f64>() / (n as f64);

    println!("\n============= SUPER ORACLE <-> ARBITER 4-HOP LATENCY BENCHMARK =============");
    println!("  Path Measured : SuperOracleTap -> UnixSock(bincode) -> ArbiterReactor");
    println!("                  -> UnixSock(bincode) -> Out-of-Process Strategy Binary");
    println!("                  -> UnixSock(bincode) -> PreTradeRiskGate & Atomic VWAP");
    println!("                  -> UnixSock(bincode) -> SuperOracle Broker Order Router");
    println!("  Samples       : {} full 4-hop atomic arbitrage round-trips (after {} warmup)", n, warmup);
    println!("  Min Latency   : {:7.1} µs  ({:.4} ms)", min_us, min_us / 1000.0);
    println!("  p50 (Median)  : {:7.1} µs  ({:.4} ms)", p50_us, p50_us / 1000.0);
    println!("  Mean Latency  : {:7.1} µs  ({:.4} ms)", mean_us, mean_us / 1000.0);
    println!("  p95 Latency   : {:7.1} µs  ({:.4} ms)", p95_us, p95_us / 1000.0);
    println!("  p99 Latency   : {:7.1} µs  ({:.4} ms)", p99_us, p99_us / 1000.0);
    println!("============================================================================");
    Ok(())
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let cli = Cli::parse();
    match cli.cmd {
        Commands::Run {
            config,
            strategies_dir,
            feed,
            oracle_socket,
            yahoo_interval,
            yahoo_range,
            yahoo_warmup_range,
            max_cycles,
            cycle_sleep_ms,
            metrics_bind,
            ledger_state,
            export_report,
        } => run_engine(
            &config,
            &strategies_dir,
            feed,
            &oracle_socket,
            &yahoo_interval,
            &yahoo_range,
            &yahoo_warmup_range,
            max_cycles,
            cycle_sleep_ms,
            &metrics_bind,
            &ledger_state,
            &export_report,
        ),
        Commands::BenchOracleLatency {
            config,
            strategies_dir,
            iterations,
        } => bench_super_oracle_roundtrip_latency(&config, &strategies_dir, iterations),
        Commands::InstallStrategy {
            source,
            strategies_dir,
            quant_builder_url,
            quant_builder_dir,
        } => install_strategy_bundle(&source, &strategies_dir, &quant_builder_url, &quant_builder_dir),
        Commands::SyncModels {
            strategies_dir,
            quant_builder_url,
            quant_builder_dir,
        } => sync_all_installed_models(&strategies_dir, &quant_builder_url, &quant_builder_dir),
        Commands::ListStrategies { strategies_dir } => list_installed_strategies(&strategies_dir),
        Commands::AuditPublic { repo_dir } => audit_public_repo_safety(&repo_dir),
    }
}
