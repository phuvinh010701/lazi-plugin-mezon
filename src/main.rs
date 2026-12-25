//! Mezon channel plugin for Lazi: JSON-RPC over stdin and stdout, one message per line.
//!
//! Nothing is logged: stdout carries only protocol messages and no `tracing` subscriber is
//! installed, so the SDK writes nothing either.

mod channel;
mod error;
#[cfg(test)]
mod fake;
mod mezon;
mod plugin;
mod protocol;
mod target;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use tokio::io::BufReader;

fn main() -> std::io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(plugin::serve(
        BufReader::new(tokio::io::stdin()),
        tokio::io::stdout(),
        Arc::new(mezon::SdkConnector),
    ));
    // A blocked read of stdin must not keep the process alive.
    runtime.shutdown_background();
    Ok(())
}
