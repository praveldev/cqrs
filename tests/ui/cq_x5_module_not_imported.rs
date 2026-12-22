//! CQ-X5: a module that injects a bus imports `CqrsModule`.

use pravel::prelude::*;
use pravel_cqrs::{Command, CommandBus};

/// A command.
struct PlaceOrder;
impl Command for PlaceOrder {
    type Output = ();
}

/// Sends it.
#[injectable]
impl Sender {
    /// Takes the bus.
    fn constructor(commands: CommandBus<PlaceOrder>);
}

/// Forgets the import.
#[module(providers = [Sender])]
struct OrdersModule;

/// Does nothing.
fn main() {}
