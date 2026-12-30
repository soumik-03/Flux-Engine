use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

use flux_engine::engine::{process_csv, RunConfig};

#[derive(Parser)]
#[command(
    name = "flux-engine",
    version,
    about = "High-throughput streaming CSV cleaning & dead-letter quarantine engine"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Stream, validate, deduplicate (xxh3), and split a CSV into clean JSONL + errors CSV.
    Run {
        #[arg(short, long)]
        input: PathBuf,

        #[arg(long)]
        clean_out: PathBuf,

        #[arg(long)]
        errors_out: PathBuf,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    let result = match cli.command {
        Commands::Run {
            input,
            clean_out,
            errors_out,
        } => {
            let cfg = RunConfig {
                input,
                clean_out,
                errors_out,
            };
            process_csv(&cfg).and_then(|stats| {
                let json = serde_json::to_string(&stats)?;
                println!("{json}");
                Ok(())
            })
        }
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("flux-engine error: {err}");
            ExitCode::FAILURE
        }
    }
}
