//! What `#[command_handler]`, `#[query_handler]` and `#[events_handler]` call.

use pravel::{Discovered, Exception, Outcome, Result};

use crate::{
    Command, Event, Query,
    message::Message,
    registry::{Erased, Kind, listener, request},
};

/// One handler or saga that a class offers, which `CqrsModule` collects.
pub(crate) struct CqrsHandler {
    /// `Class::method`.
    pub(crate) handler: &'static str,
    /// The message it takes.
    pub(crate) message: Message,
    pub(crate) run: Erased,
    pub(crate) role: Role,
}

/// What an offered method is.
pub(crate) enum Role {
    /// The handler of a command or query.
    Request(Kind),
    /// The handler of an event.
    Listener,
    /// A saga, with the command it sends.
    Saga(Message),
}

/// Declares a method as the handler of the command it takes (`@CommandHandler`).
pub fn command_handler() -> CommandHandler {
    CommandHandler
}

/// Declares a method as the handler of the query it takes (`@QueryHandler`).
pub fn query_handler() -> QueryHandler {
    QueryHandler
}

/// Declares a method as a handler of the event it takes (`@EventsHandler`).
pub fn events_handler() -> EventsHandler {
    EventsHandler
}

/// The declaration of a command handler (`@CommandHandler`).
pub struct CommandHandler;

impl CommandHandler {
    /// Offers the handler to [`CqrsModule`](crate::CqrsModule), as `@CommandHandler` does. `handler` names it in
    /// logs and errors. `#[injectable]` writes this call.
    pub fn bind<C, F, Fut, E>(self, found: &mut Discovered, handler: &'static str, run: F)
    where
        C: Command,
        F: Fn(C) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<C::Output, E>> + Send + 'static,
        E: Into<Exception>,
    {
        found.add(CqrsHandler {
            handler,
            message: Message::of::<C>(),
            run: request(run),
            role: Role::Request(Kind::Command),
        });
    }
}

/// The declaration of a query handler (`@QueryHandler`).
pub struct QueryHandler;

impl QueryHandler {
    /// Offers the handler to [`CqrsModule`](crate::CqrsModule), as `@QueryHandler` does. `handler` names it in logs
    /// and errors. `#[injectable]` writes this call.
    pub fn bind<Q, F, Fut, E>(self, found: &mut Discovered, handler: &'static str, run: F)
    where
        Q: Query,
        F: Fn(Q) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Q::Output, E>> + Send + 'static,
        E: Into<Exception>,
    {
        found.add(CqrsHandler {
            handler,
            message: Message::of::<Q>(),
            run: request(run),
            role: Role::Request(Kind::Query),
        });
    }
}

/// The declaration of an event handler (`@EventsHandler`).
pub struct EventsHandler;

impl EventsHandler {
    /// Offers the handler to [`CqrsModule`](crate::CqrsModule), as `@EventsHandler` does. `handler` names it in
    /// logs. `#[injectable]` writes this call.
    pub fn bind<E, F, Fut>(self, found: &mut Discovered, handler: &'static str, run: F)
    where
        E: Event,
        F: Fn(E) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: Outcome> + Send + 'static,
    {
        found.add(CqrsHandler {
            handler,
            message: Message::of::<E>(),
            run: listener(run),
            role: Role::Listener,
        });
    }
}
