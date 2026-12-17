use std::env;
use std::io::BufReader;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::Command;

use anyhow::{bail, Context, Result};
pub use arbiter_protocol::*;

pub struct StrategyInitContext {
    pub strategy_id: String,
    pub execution_mode: ExecutionMode,
    pub contracts: Vec<ContractSpec>,
    pub params: serde_json::Value,
    pub model_lock: Option<QuantModelLock>,
}

/// Implement this trait in any private or public strategy binary and call `arbiter_sdk::run_strategy_binary(...)`.
pub trait StrategyKernel: Send {
    fn version(&self) -> &'static str {
        "1.0.0"
    }

    fn on_init(&mut self, ctx: &StrategyInitContext) -> Result<()>;

    fn on_order_book(&mut self, book: &OrderBookSnapshot, actions: &mut Vec<StrategyAction>);

    fn on_trade(&mut self, _trade: &TradeTick, _actions: &mut Vec<StrategyAction>) {}

    fn on_order_update(&mut self, _report: &OrderStatusReport, _actions: &mut Vec<StrategyAction>) {}

    fn on_account_update(&mut self, _account: &AccountBalanceSnapshot) {}

    /// Invoked live with zero broker downtime whenever `arbiter sync-models` pulls an evolved model from Quant Builder!
    fn on_model_hot_reload(&mut self, _model_lock: &QuantModelLock) -> Result<()> {
        Ok(())
    }

    fn on_shutdown(&mut self) {}
}

/// Runs a standalone compiled strategy binary connected to `arbiter-daemon` via `ARBITER_IPC_SOCKET` Unix Domain Socket.
pub fn run_strategy_binary<S: StrategyKernel>(mut kernel: S) -> Result<()> {
    let sock_path = env::var("ARBITER_IPC_SOCKET")
        .context("ARBITER_IPC_SOCKET env var missing — strategy binaries are launched by `arbiter run` supervisor")?;

    let stream = UnixStream::connect(&sock_path)
        .with_context(|| format!("connect strategy binary to Arbiter supervisor socket '{}'", sock_path))?;
    let mut writer = stream.try_clone().context("clone UnixStream writer")?;
    let mut reader = BufReader::new(stream);

    let mut strat_id = String::from("uninitialized");
    let mut action_buf: Vec<StrategyAction> = Vec::with_capacity(8);

    while let Some(msg) = read_ipc_frame::<_, EngineToStrategyMsg>(&mut reader)? {
        match msg {
            EngineToStrategyMsg::Init {
                strategy_id,
                execution_mode,
                contracts,
                params_json,
                model_lock,
            } => {
                if let Some(ref ml) = model_lock {
                    ml.verify_integrity()
                        .with_context(|| format!("integrity verification failed for model '{}'", ml.model_id))?;
                }
                let params: serde_json::Value =
                    serde_json::from_str(&params_json).unwrap_or_else(|_| serde_json::json!({}));
                strat_id = strategy_id.clone();
                let pinned_id = model_lock.as_ref().map(|m| m.model_id.clone());
                let pinned_ver = model_lock.as_ref().map(|m| m.theory_version.clone());
                let pinned_sha = model_lock.as_ref().map(|m| m.sha256_hash.clone());

                let ctx = StrategyInitContext {
                    strategy_id,
                    execution_mode,
                    contracts,
                    params,
                    model_lock,
                };
                kernel.on_init(&ctx)?;

                let ready = StrategyToEngineMsg::Ready {
                    strategy_id: strat_id.clone(),
                    binary_version: kernel.version().to_string(),
                    pinned_model_id: pinned_id,
                    pinned_model_version: pinned_ver,
                    pinned_model_sha256: pinned_sha,
                };
                write_ipc_frame(&mut writer, &ready)?;
            }
            EngineToStrategyMsg::OrderBook { book } => {
                action_buf.clear();
                kernel.on_order_book(&book, &mut action_buf);
                if !action_buf.is_empty() {
                    let resp = StrategyToEngineMsg::Actions {
                        strategy_id: strat_id.clone(),
                        actions: std::mem::take(&mut action_buf),
                    };
                    write_ipc_frame(&mut writer, &resp)?;
                }
            }
            EngineToStrategyMsg::Trade { trade } => {
                action_buf.clear();
                kernel.on_trade(&trade, &mut action_buf);
                if !action_buf.is_empty() {
                    let resp = StrategyToEngineMsg::Actions {
                        strategy_id: strat_id.clone(),
                        actions: std::mem::take(&mut action_buf),
                    };
                    write_ipc_frame(&mut writer, &resp)?;
                }
            }
            EngineToStrategyMsg::OrderUpdate { report } => {
                action_buf.clear();
                kernel.on_order_update(&report, &mut action_buf);
                if !action_buf.is_empty() {
                    let resp = StrategyToEngineMsg::Actions {
                        strategy_id: strat_id.clone(),
                        actions: std::mem::take(&mut action_buf),
                    };
                    write_ipc_frame(&mut writer, &resp)?;
                }
            }
            EngineToStrategyMsg::AccountUpdate { account } => {
                kernel.on_account_update(&account);
            }
            EngineToStrategyMsg::ModelHotReload { model_lock } => {
                model_lock.verify_integrity()?;
                kernel.on_model_hot_reload(&model_lock)?;
            }
            EngineToStrategyMsg::Ping { seq, ts_ms } => {
                let pong = StrategyToEngineMsg::Pong { seq, ts_ms };
                write_ipc_frame(&mut writer, &pong)?;
            }
            EngineToStrategyMsg::Shutdown => {
                kernel.on_shutdown();
                break;
            }
        }
    }
    Ok(())
}

/// Pulls the latest canonical `QuantModelLock` from `quant-builder` via HTTP (`http://127.0.0.1:8090`)
/// with an automatic offline CLI fallback to `quant-builder/export_model_artifact.py`,
/// and verifies the SHA-256 cryptographic lock & theoretical parameter bounds before returning!
pub fn pull_latest_model_from_quant_builder(
    quant_builder_url: &str,
    quant_builder_repo_dir: Option<&Path>,
    model_id: &str,
) -> Result<QuantModelLock> {
    let url = format!(
        "{}/api/v1/registry/models/{}/artifact",
        quant_builder_url.trim_end_matches('/'),
        model_id
    );

    if let Ok(resp) = ureq::get(&url).timeout(std::time::Duration::from_secs(4)).call() {
        let lock: QuantModelLock = resp.into_json().context("parse QuantModelLock JSON from Quant Builder HTTP API")?;
        lock.verify_integrity()?;
        return Ok(lock);
    }

    if let Some(repo_dir) = quant_builder_repo_dir {
        let py_venv = repo_dir.join(".venv/bin/python");
        let py_bin = if py_venv.is_file() {
            py_venv
        } else {
            std::path::PathBuf::from("python3")
        };
        let script = repo_dir.join("export_model_artifact.py");
        if script.is_file() {
            let out = Command::new(py_bin)
                .current_dir(repo_dir)
                .arg(&script)
                .arg("--model-id")
                .arg(model_id)
                .output()
                .context("invoke Quant Builder offline export_model_artifact.py")?;
            if out.status.success() {
                let lock: QuantModelLock =
                    serde_json::from_slice(&out.stdout).context("parse offline QuantModelLock JSON")?;
                lock.verify_integrity()?;
                return Ok(lock);
            }
        }
    }

    bail!(
        "Unable to pull model '{}' from Quant Builder HTTP ({}) or local repo fallback",
        model_id,
        url
    )
}
