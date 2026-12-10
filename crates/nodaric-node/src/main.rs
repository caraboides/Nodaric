//! Node binary: parse CLI arguments and run.

use std::sync::Arc;

use clap::Parser;
use nodaric_node::logring::{LogCaptureLayer, LogRing};
use tracing_subscriber::layer::{Layer as _, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;

#[tokio::main]
async fn main() {
    // Log capture (design 2026-12-09, package C): the fmt layer still
    // writes to stderr; the capture layer feeds the RAM ring the UI's
    // Logs tab reads. Leak audit clean at install time (see logring.rs).
    let ring = Arc::new(LogRing::new());
    let max_level =
        tracing_subscriber::filter::LevelFilter::from_level(tracing::Level::INFO);
    tracing_subscriber::registry()
        // Per-layer max level INFO (as before): fmt AND the ring see INFO+.
        .with(tracing_subscriber::fmt::layer().with_filter(max_level))
        .with(LogCaptureLayer::new(ring.clone()).with_filter(max_level))
        .init();
    let cli = nodaric_node::cli::Cli::parse();
    if let Err(e) = nodaric_node::cli::run(cli.command, ring).await {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}
