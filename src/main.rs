use pm_goldbach_adapter::config::RuntimeConfig;
use pm_goldbach_adapter::http_client::GoldbachCliBridge;
use pm_goldbach_adapter::runtime::{now_ms, now_secs, AdapterRuntime};
use pm_goldbach_adapter::{preview, run_scenario, Scenario};
use std::io::{self, Read};
use std::process::ExitCode;

fn read_limited(limit: u64) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    io::stdin().take(limit + 1).read_to_end(&mut bytes).ok()?;
    (bytes.len() as u64 <= limit).then_some(bytes)
}

fn require_cli_bridge(config: &RuntimeConfig) -> Result<GoldbachCliBridge, String> {
    let cli = config
        .goldbach_cli
        .clone()
        .ok_or_else(|| "PROOFMESH_RUST_GOLDBACH_CLI is required for this command".to_string())?;
    let state_dir = config.gateway_state_dir.clone().ok_or_else(|| {
        "PROOFMESH_RUST_GOLDBACH_STATE_DIR is required for this command".to_string()
    })?;
    let strict_desk = config.problems() != ["goldbach"];
    GoldbachCliBridge::new(cli, state_dir, config.goldbach_site.clone())
        .map(|bridge| bridge.with_strict_desk(strict_desk))
        .map_err(|e| format!("invalid gateway CLI config: {e}"))
}

fn run_async(command: &str, extra_args: &[String]) -> Result<(), String> {
    let config = RuntimeConfig::from_env().map_err(|e| e.to_string())?;
    if command == "settle" && extra_args.first().is_some_and(|s| s == "--bind-legacy") {
        let [_, origin, project] = extra_args else {
            return Err("expected settle --bind-legacy <origin> <project>".into());
        };
        AdapterRuntime::bind_legacy_settlements(&config, origin, project)
            .map_err(|e| e.to_string())?;
        println!("{}", serde_json::json!({"state": "bound"}));
        return Ok(());
    }
    if command == "status" {
        let summary = AdapterRuntime::status_readonly(&config).map_err(|e| e.to_string())?;
        println!(
            "{}",
            serde_json::to_string_pretty(&summary).map_err(|e| e.to_string())?
        );
        return Ok(());
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to start async runtime: {e}"))?;
    rt.block_on(async move {
        let mut runtime = AdapterRuntime::open(config).map_err(|e| e.to_string())?;
        match command {
            "sync" => {
                let bridge = require_cli_bridge(&runtime.config)?;
                let out = runtime
                    .sync_tick(&bridge, now_secs())
                    .await
                    .map_err(|e| e.to_string())?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
                );
            }
            "ingest" => {
                let out = runtime
                    .ingest_deliveries_tick(now_ms())
                    .await
                    .map_err(|e| e.to_string())?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
                );
            }
            "dispatch" | "reconcile" => {
                let bridge = require_cli_bridge(&runtime.config)?;
                let out = runtime
                    .reconcile_and_dispatch_tick(&bridge, now_ms())
                    .await
                    .map_err(|e| e.to_string())?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
                );
            }
            "approve-roster" => {
                let (batch, bindings) = extra_args.split_first().ok_or(
                    "approve-roster expects desk:receipt_key and one or more member_id:uid pairs",
                )?;
                let (desk, receipt) = batch
                    .split_once(':')
                    .filter(|(d, r)| !d.is_empty() && !r.is_empty())
                    .ok_or("approve-roster expects desk:receipt_key")?;
                let members = bindings
                    .iter()
                    .map(|binding| {
                        let (member, uid) =
                            binding.rsplit_once(':').ok_or("expected member_id:uid")?;
                        let uid = uid.parse::<u64>().map_err(|_| "invalid GitHub uid")?;
                        Ok::<_, &str>((member.to_owned(), uid))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                runtime
                    .approve_roster(desk, receipt, &members, now_secs())
                    .await
                    .map_err(|e| e.to_string())?;
                println!(
                    "{}",
                    serde_json::json!({"state": "frozen", "members": members.len()})
                );
            }
            "settle" => {
                let mut parsed: Vec<(String, String)> = Vec::new();
                let mut iter = extra_args.iter();
                while let Some(arg) = iter.next() {
                    if arg == "--recheck" {
                        let pair = iter.next().ok_or_else(|| {
                            "missing value for --recheck desk:receipt".to_string()
                        })?;
                        let (desk, receipt) = pair
                            .split_once(':')
                            .ok_or_else(|| "--recheck expects desk:receipt_key".to_string())?;
                        parsed.push((desk.to_string(), receipt.to_string()));
                    } else {
                        return Err(format!("unknown settle argument: {arg}"));
                    }
                }
                let refs: Vec<(&str, &str)> = parsed
                    .iter()
                    .map(|(d, r)| (d.as_str(), r.as_str()))
                    .collect();
                let out = runtime
                    .settle_tick(&refs, now_secs())
                    .await
                    .map_err(|e| e.to_string())?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
                );
            }
            "congestion" => {
                let out = runtime
                    .congestion_tick(now_secs())
                    .await
                    .map_err(|e| e.to_string())?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
                );
            }
            "breaker" => {
                let out = runtime
                    .breaker_tick_from_host(now_secs())
                    .await
                    .map_err(|e| e.to_string())?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "alerts": out.alerts,
                        "paused_now": out.paused_now,
                        "snapshot": out.snapshot,
                    }))
                    .map_err(|e| e.to_string())?
                );
            }
            "once" => {
                let bridge = require_cli_bridge(&runtime.config)?;
                let s = now_secs();
                let ms = now_ms();
                let sync = runtime
                    .sync_tick(&bridge, s)
                    .await
                    .map_err(|e| e.to_string())?;
                let ingest = runtime
                    .ingest_deliveries_tick(ms)
                    .await
                    .map_err(|e| e.to_string())?;
                let dispatch = runtime
                    .reconcile_and_dispatch_tick(&bridge, ms)
                    .await
                    .map_err(|e| e.to_string())?;
                let settle = runtime
                    .settle_tick(&[], now_secs())
                    .await
                    .map_err(|e| e.to_string())?;
                let congestion = runtime
                    .congestion_tick(s)
                    .await
                    .map_err(|e| e.to_string())?;
                let breaker = runtime
                    .breaker_tick_from_host(s)
                    .await
                    .map_err(|e| e.to_string())?;
                let report = serde_json::json!({
                    "sync": sync,
                    "ingest": ingest,
                    "dispatch": dispatch,
                    "settle": settle,
                    "congestion": serde_json::to_value(&congestion).map_err(|e| e.to_string())?,
                    "breaker": {
                        "alerts": breaker.alerts,
                        "paused_now": breaker.paused_now,
                        "records": breaker.snapshot.records.len(),
                    },
                });
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
                );
            }
            "daemon" => {
                let bridge = require_cli_bridge(&runtime.config)?;
                runtime
                    .run_daemon(&bridge)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            _ => unreachable!(),
        }
        Ok(())
    })
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mode = args.first().map(String::as_str);
    match mode {
        None | Some("preview") => match read_limited(16_384) {
            Some(bytes) => match preview(&bytes) {
                Some(result) => {
                    println!("{result}");
                    ExitCode::SUCCESS
                }
                None => {
                    eprintln!("invalid input");
                    ExitCode::FAILURE
                }
            },
            None => {
                eprintln!("invalid input");
                ExitCode::FAILURE
            }
        },
        Some("replay") => {
            let Some(bytes) = read_limited(1024 * 1024) else {
                eprintln!("invalid input: replay exceeds 1 MiB");
                return ExitCode::FAILURE;
            };
            let scenario: Scenario = match serde_json::from_slice(&bytes) {
                Ok(scenario) => scenario,
                Err(error) => {
                    eprintln!("invalid scenario: {error}");
                    return ExitCode::FAILURE;
                }
            };
            match run_scenario(scenario) {
                Ok(report) => {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&report).expect("report serializes")
                    );
                    ExitCode::SUCCESS
                }
                Err(error) => {
                    eprintln!("replay rejected: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        Some(
            cmd @ ("status" | "sync" | "ingest" | "dispatch" | "reconcile" | "settle"
            | "approve-roster" | "congestion" | "breaker" | "once" | "daemon"),
        ) => match run_async(cmd, &args[1..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("{err}");
                ExitCode::FAILURE
            }
        },
        Some("--help" | "-h") => {
            println!(
                "Usage: pm-goldbach-adapter [preview|replay|status|sync|ingest|dispatch|reconcile|approve-roster desk:receipt member_id:uid...|settle [--recheck desk:receipt|--bind-legacy origin project]|congestion|breaker|once|daemon]"
            );
            ExitCode::SUCCESS
        }
        Some(_) => {
            eprintln!("unknown command; run with --help for usage");
            ExitCode::from(2)
        }
    }
}
