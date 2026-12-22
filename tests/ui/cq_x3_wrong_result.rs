//! CQ-X3: a handler returns the `Output` of its command in a `Result`.

use pravel::prelude::*;
use pravel_cqrs::{Command, command_handler};

/// Returns a number.
struct Count;
impl Command for Count {
    type Output = u32;
}

/// Returns a text in place of the number.
#[injectable]
impl Text {
    /// Returns a text, not the `u32` of the command.
    #[command_handler]
    async fn count(_command: Count) -> Result<String> {
        Ok(String::new())
    }
}

/// Returns no `Result`.
#[injectable]
impl Bare {
    /// Returns the number outside a `Result`.
    #[command_handler]
    async fn count(_command: Count) -> u32 {
        1
    }
}

/// Does nothing.
fn main() {}
