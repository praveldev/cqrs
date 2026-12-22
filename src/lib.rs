//! Commands, queries, events and sagas for pravel, the counterpart of @nestjs/cqrs.
//!
//! Import [`CqrsModule`] in the modules that send. A handler is a method of an injectable class with
//! `#[command_handler]`, `#[query_handler]`, `#[events_handler]` or `#[saga]`; bring the function of the same name
//! into scope with `use`.
//!
//! A bus names the messages its holder sends, `CommandBus<PlaceOrder>` or `CommandBus<(PlaceOrder, CancelOrder)>`:
//! another message does not compile, and `init` fails when one of them has no handler.

mod bus;
mod handler;
mod message;
mod module;
mod registry;
mod saga;

#[cfg(test)]
mod tests;

pub use bus::{CommandBus, EventBus, QueryBus};
pub use handler::{
    CommandHandler, EventsHandler, QueryHandler, command_handler, events_handler, query_handler,
};
pub use message::{Command, Commands, Event, Includes, Queries, Query};
pub use module::CqrsModule;
pub use registry::CqrsHandlers;
pub use saga::{Saga, SagaCommands, saga};

/// Compiles the Rust blocks of the README as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

/// Compiles the Rust blocks of the agent skill as doctests.
#[cfg(doctest)]
#[doc = include_str!("../skills/pravel-cqrs/SKILL.md")]
pub struct SkillDoctests;
