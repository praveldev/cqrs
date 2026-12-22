//! The buses: what a class sends messages with.

use std::{marker::PhantomData, sync::Arc};

use pravel::Result;

use crate::{Command, Commands, CqrsHandlers, Event, Includes, Queries, Query, registry::Kind};

/// Sends the commands `L` to their handlers (`CommandBus`).
pub struct CommandBus<L: Commands> {
    handlers: Arc<CqrsHandlers>,
    commands: PhantomData<fn() -> L>,
}

impl<L: Commands> CommandBus<L> {
    /// Creates a bus on a set of handlers.
    pub(crate) fn new(handlers: Arc<CqrsHandlers>) -> Self {
        Self {
            handlers,
            commands: PhantomData,
        }
    }

    /// Runs the handler of `command` and returns its result (`execute`). Fails with the error of the handler, or
    /// when there is no handler: before `init` and after the shutdown.
    pub async fn execute<C: Command, At>(&self, command: C) -> Result<C::Output>
    where
        L: Includes<C, At>,
    {
        self.handlers.send(Kind::Command, command).await
    }
}

/// Sends the queries `L` to their handlers (`QueryBus`).
pub struct QueryBus<L: Queries> {
    handlers: Arc<CqrsHandlers>,
    queries: PhantomData<fn() -> L>,
}

impl<L: Queries> QueryBus<L> {
    /// Creates a bus on a set of handlers.
    pub(crate) fn new(handlers: Arc<CqrsHandlers>) -> Self {
        Self {
            handlers,
            queries: PhantomData,
        }
    }

    /// Runs the handler of `query` and returns its result (`execute`). Fails with the error of the handler, or when
    /// there is no handler: before `init` and after the shutdown.
    pub async fn execute<Q: Query, At>(&self, query: Q) -> Result<Q::Output>
    where
        L: Includes<Q, At>,
    {
        self.handlers.send(Kind::Query, query).await
    }
}

/// Tells handlers about events (`EventBus`).
pub struct EventBus {
    handlers: Arc<CqrsHandlers>,
}

impl EventBus {
    /// Creates a bus on a set of handlers.
    pub(crate) fn new(handlers: Arc<CqrsHandlers>) -> Self {
        Self { handlers }
    }

    /// Starts every handler and saga of the event and returns at once (`publish`). Returns whether there was one.
    /// Their errors are logged.
    pub fn publish<E: Event>(&self, event: E) -> bool {
        !self.handlers.start(&event).is_empty()
    }

    /// Publishes each event in turn (`publishAll`).
    pub fn publish_all<E: Event>(&self, events: impl IntoIterator<Item = E>) {
        for event in events {
            self.publish(event);
        }
    }

    /// Starts every handler and saga of the event and waits until all are done (`publish` of a bus with
    /// `rethrowUnhandled`, without the errors). Returns whether there was one. Errors are logged, not returned.
    /// Dropping the future does not stop them.
    pub async fn publish_async<E: Event>(&self, event: E) -> bool {
        let tasks = self.handlers.start(&event);
        let any = !tasks.is_empty();
        for task in tasks {
            // A task only logs what its handler did, so it has no failure of its own.
            let _ = task.await;
        }
        any
    }
}
