use dropstitch::broker::BrokerServer;
use dropstitch::types::{DEFAULT_BROKER_IDLE_TIMEOUT_S, DropstitchError, Result};
use std::path::PathBuf;
use std::process;
use std::time::Duration;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(code) => process::exit(code),
        Err(err) => {
            eprintln!("dropstitch: {err}");
            process::exit(1);
        }
    }
}

fn run(args: &[String]) -> Result<i32> {
    let Some(cmd) = args.first().map(String::as_str) else {
        print_usage();
        return Ok(2);
    };
    let rest = &args[1..];
    match cmd {
        "broker" => run_broker(rest),
        "mcp" => dropstitch::mcp::cli_main(rest),
        "hook" => dropstitch::hooks::cli_main(rest),
        "map" => dropstitch::mapper::cli_map(rest),
        "index" => dropstitch::mapper::cli_index(rest),
        "why" => dropstitch::gate::cli_why(rest),
        "watch" => dropstitch::gate::cli_watch(rest),
        "demo" => dropstitch::gate::cli_demo(rest),
        "doctor" => dropstitch::gate::cli_doctor(rest),
        "--version" | "-V" | "version" => {
            println!("dropstitch {}", env!("CARGO_PKG_VERSION"));
            Ok(0)
        }
        "--help" | "-h" | "help" => {
            print_usage();
            Ok(0)
        }
        other => Err(DropstitchError::InvalidInput(format!(
            "unknown subcommand: {other}"
        ))),
    }
}

fn run_broker(args: &[String]) -> Result<i32> {
    let mut workspace_root = std::env::current_dir()?;
    let mut db_path: Option<PathBuf> = None;
    let mut workspace: Option<String> = None;
    let mut idle_timeout_s = DEFAULT_BROKER_IDLE_TIMEOUT_S;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--workspace-root" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    DropstitchError::InvalidInput("--workspace-root requires a path".to_string())
                })?;
                workspace_root = PathBuf::from(val);
            }
            "--db-path" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    DropstitchError::InvalidInput("--db-path requires a path".to_string())
                })?;
                db_path = Some(PathBuf::from(val));
            }
            "--workspace" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    DropstitchError::InvalidInput("--workspace requires a name".to_string())
                })?;
                workspace = Some(val.clone());
            }
            "--idle-timeout" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    DropstitchError::InvalidInput("--idle-timeout requires seconds".to_string())
                })?;
                idle_timeout_s = val.parse::<u64>().map_err(|e| {
                    DropstitchError::InvalidInput(format!("invalid --idle-timeout {val:?}: {e}"))
                })?;
            }
            "--help" | "-h" => {
                eprintln!(
                    "Usage: dropstitch broker [--workspace-root DIR] [--db-path FILE] [--workspace NAME] [--idle-timeout SECS]"
                );
                return Ok(0);
            }
            other => {
                return Err(DropstitchError::InvalidInput(format!(
                    "unknown broker option: {other}"
                )));
            }
        }
        i += 1;
    }

    let mut server = BrokerServer::new(&workspace_root, Duration::from_secs(idle_timeout_s))?;
    if let Some(path) = db_path {
        server = server.with_db_path(path);
    }
    if let Some(ws) = workspace {
        server = server.with_default_workspace(ws);
    }
    server.serve()?;
    Ok(0)
}

fn print_usage() {
    eprintln!(
        "Usage: dropstitch <mcp|hook|map|index|why|watch|demo|doctor|broker|--version|--help> [args...]"
    );
}
