//! Node binary: parse CLI arguments and run.

use clap::Parser;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .init();
    let cli = nodaric_node::cli::Cli::parse();
    if let Err(e) = nodaric_node::cli::run(cli.command).await {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}
