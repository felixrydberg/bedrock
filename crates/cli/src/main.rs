//! `bedrock-cli`: inspects and manages a running Bedrock cluster, for developers and agents (see [`cli`]).

// Deploy futures are deep.
#![recursion_limit = "256"]
// A tool that reads files and runs outside simulation, so the B-23a I/O rules do not apply.
#![allow(clippy::disallowed_methods)]

#[cfg(not(madsim))]
mod cli;

#[cfg(madsim)]
fn main() {}

#[cfg(not(madsim))]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    cli::main().await
}
