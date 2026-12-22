//! CQ-X4: a handler takes one message.

use pravel::prelude::*;
use pravel_cqrs::{Command, command_handler, events_handler};

/// Returns nothing.
struct Count;
impl Command for Count {
    type Output = ();
}

/// Takes no parameter.
#[injectable]
impl NoParameter {
    /// Takes no message.
    #[command_handler]
    async fn count() -> Result<()> {
        Ok(())
    }
}

/// Takes two parameters.
#[injectable]
impl Two {
    /// Takes two parameters.
    #[events_handler]
    async fn count(_first: u8, _second: u8) {}
}

/// Does nothing.
fn main() {}
