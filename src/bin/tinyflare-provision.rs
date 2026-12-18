use anyhow::Result;
use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[path = "../provision/mod.rs"]
mod provision;

/// Provision an existing loopback Tinyflare instance from Wrangler JSONC.
#[derive(Parser)]
struct Cli {
    #[arg(long, short, global = true, default_value = "wrangler.jsonc")]
    config: PathBuf,
    /// Optional local stream, sink and SQL pipeline declarations.
    #[arg(long, global = true)]
    resources: Option<PathBuf>,
    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Validate inputs and print startup arguments for Tinyflare.
    Flags,
    /// Provision local resources and deploy the configured Worker.
    Apply {
        /// Printed loopback origin, including the port.
        #[arg(long)]
        origin: String,
    },
}

fn main() -> Result<()> {
    let args = Cli::parse();
    let plan = provision::Plan::read(&args.config, args.resources.as_deref())?;
    match args.action {
        Action::Flags => println!("{}", plan.flags()),
        Action::Apply { origin } => plan.apply(&origin)?,
    }
    Ok(())
}
