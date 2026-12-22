//! CQ-X2: a type that is no command, query or event.

use pravel::Discovered;
use pravel_cqrs::{CommandBus, QueryBus, command_handler, events_handler};

/// Is no message.
#[derive(Clone)]
struct Plain;

/// Names it in a command bus.
fn commands(_bus: CommandBus<Plain>) {}

/// Names it in a query bus.
fn queries(_bus: QueryBus<Plain>) {}

/// Takes it in handlers.
fn handlers(found: &mut Discovered) {
    command_handler().bind(found, "a", |_: Plain| async { pravel::Result::<()>::Ok(()) });
    events_handler().bind(found, "b", |_: Plain| async {});
}

/// Does nothing.
fn main() {}
