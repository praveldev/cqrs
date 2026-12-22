//! The handlers of an application, and the tasks that run event handlers and sagas.

use std::{
    any::{Any, TypeId},
    collections::HashMap,
    io,
    sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard},
    time::Duration,
};

use pravel::{BoxFuture, Exception, Outcome, Result};
use tokio::{runtime::Handle, sync::watch, task::JoinHandle};

use crate::{
    Command, CommandBus, Commands, Event, EventBus, Queries, Query, QueryBus, message::Message,
};

/// How long the shutdown waits for running event handlers and sagas.
const SHUTDOWN_WAIT: Duration = Duration::from_secs(10);

/// The erased call of the handler of a command or query.
type Run<M, O> = Arc<dyn Fn(M) -> BoxFuture<'static, Result<O>> + Send + Sync>;

/// The erased call of a handler of an event, or of a saga, which also needs the set to send its commands.
pub(crate) type Listen<E> =
    Arc<dyn Fn(E, Arc<CqrsHandlers>) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// A [`Run`] or a [`Listen`], found again by the type of its message.
pub(crate) type Erased = Arc<dyn Any + Send + Sync>;

/// Whether a message is a command or a query. A type may be both.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Kind {
    Command,
    Query,
}

impl Kind {
    /// Returns the word for errors and logs.
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::Command => "command",
            Self::Query => "query",
        }
    }
}

/// The one handler of a command or query.
struct Request {
    /// Whether [`CqrsHandlers`] got it by hand, so that a discovered one does not replace it.
    manual: bool,
    run: Erased,
}

/// One handler of an event, or one saga.
#[derive(Clone)]
struct Listener {
    handler: &'static str,
    run: Erased,
}

/// What the set holds.
#[derive(Default)]
struct Registry {
    requests: HashMap<(Kind, TypeId), Request>,
    listeners: HashMap<TypeId, Vec<Listener>>,
}

/// The handlers of an application (the registries of `CommandBus`, `QueryBus` and `EventBus`). A test replaces it
/// with `override_provider` to put fakes in place of handlers.
pub struct CqrsHandlers {
    registry: RwLock<Registry>,
    /// Number of event handlers and sagas that are running.
    running: watch::Sender<usize>,
    /// The runtime the set was created on, so that `publish` works from other threads.
    runtime: Option<Handle>,
}

/// Counts one running task until it is dropped, also when the task is cancelled.
struct Running(Arc<CqrsHandlers>);

impl Drop for Running {
    /// Takes the task off the count.
    fn drop(&mut self) {
        self.0.running.send_modify(|count| *count -= 1);
    }
}

impl Default for CqrsHandlers {
    /// Same as [`CqrsHandlers::new`].
    fn default() -> Self {
        Self::new()
    }
}

/// Erases the handler of a command or query.
pub(crate) fn request<M, F, Fut, O, E>(run: F) -> Erased
where
    M: 'static,
    O: 'static,
    F: Fn(M) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O, E>> + Send + 'static,
    E: Into<Exception>,
{
    let run: Run<M, O> = Arc::new(move |message| {
        let outcome = run(message);
        Box::pin(async move { outcome.await.map_err(Into::into) })
    });
    Arc::new(run)
}

/// Erases the handler of an event. It is called inside its task, so that a panic anywhere in it is caught.
pub(crate) fn listener<E, F, Fut>(run: F) -> Erased
where
    E: Event,
    F: Fn(E) -> Fut + Send + Sync + 'static,
    Fut: Future<Output: Outcome> + Send + 'static,
{
    let run = Arc::new(run);
    let listen: Listen<E> = Arc::new(move |event, _| {
        let run = run.clone();
        Box::pin(async move { run(event).await.into_outcome() })
    });
    Arc::new(listen)
}

impl CqrsHandlers {
    /// Creates a set without handlers (`new CqrsModule` has empty buses in the same way).
    pub fn new() -> Self {
        Self {
            registry: RwLock::default(),
            running: watch::Sender::new(0),
            runtime: Handle::try_current().ok(),
        }
    }

    /// Adds the handler of a command (`CommandBus.bind`). It wins over one that `CqrsModule` finds.
    pub fn command<C: Command, F, Fut>(self, run: F) -> Self
    where
        F: Fn(C) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<C::Output>> + Send + 'static,
    {
        self.set_request(Kind::Command, TypeId::of::<C>(), true, request(run));
        self
    }

    /// Adds the handler of a query (`QueryBus.bind`). It wins over one that `CqrsModule` finds.
    pub fn query<Q: Query, F, Fut>(self, run: F) -> Self
    where
        F: Fn(Q) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Q::Output>> + Send + 'static,
    {
        self.set_request(Kind::Query, TypeId::of::<Q>(), true, request(run));
        self
    }

    /// Adds a handler of an event (`EventBus.bind`), next to those that `CqrsModule` finds.
    pub fn event<E: Event, F, Fut>(self, run: F) -> Self
    where
        F: Fn(E) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: Outcome> + Send + 'static,
    {
        self.add_listener(TypeId::of::<E>(), "CqrsHandlers::event", listener(run));
        self
    }

    /// Returns a bus on this set, for a test without modules (`CommandBus`).
    pub fn command_bus<L: Commands>(self: &Arc<Self>) -> Arc<CommandBus<L>> {
        Arc::new(CommandBus::new(self.clone()))
    }

    /// Returns a bus on this set, for a test without modules (`QueryBus`).
    pub fn query_bus<L: Queries>(self: &Arc<Self>) -> Arc<QueryBus<L>> {
        Arc::new(QueryBus::new(self.clone()))
    }

    /// Returns a bus on this set, for a test without modules (`EventBus`).
    pub fn event_bus(self: &Arc<Self>) -> Arc<EventBus> {
        Arc::new(EventBus::new(self.clone()))
    }

    /// Locks the registry for reading.
    fn read(&self) -> RwLockReadGuard<'_, Registry> {
        self.registry.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Locks the registry for writing.
    fn write(&self) -> RwLockWriteGuard<'_, Registry> {
        self.registry
            .write()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Sets the handler of a command or query. One that was added by hand stays in place of a discovered one.
    pub(crate) fn set_request(&self, kind: Kind, id: TypeId, manual: bool, run: Erased) {
        let mut registry = self.write();
        let kept = registry
            .requests
            .get(&(kind, id))
            .is_some_and(|known| known.manual && !manual);
        if !kept {
            let request = Request { manual, run };
            registry.requests.insert((kind, id), request);
        }
    }

    /// Adds a handler of an event, or a saga.
    pub(crate) fn add_listener(&self, id: TypeId, handler: &'static str, run: Erased) {
        let listener = Listener { handler, run };
        self.write().listeners.entry(id).or_default().push(listener);
    }

    /// Tells whether a command or query has a handler.
    pub(crate) fn handles(&self, kind: Kind, id: TypeId) -> bool {
        self.read().requests.contains_key(&(kind, id))
    }

    /// Runs the handler of a command or query in the task of the caller. Fails when there is none, or with the
    /// error of the handler.
    pub(crate) async fn send<M: 'static, O: 'static>(&self, kind: Kind, message: M) -> Result<O> {
        // The lock is released before the handler runs, which may send messages itself.
        let run = self
            .read()
            .requests
            .get(&(kind, TypeId::of::<M>()))
            .and_then(|request| request.run.downcast_ref::<Run<M, O>>().cloned());
        match run {
            Some(run) => run(message).await,
            None => Err(Exception::from(io::Error::other(format!(
                "no handler for `{}`: the application is not initialized, has stopped, or has none",
                Message::of::<M>().name
            )))),
        }
    }

    /// Starts every handler and saga of an event, each in a task of its own that logs how it failed. Returns one
    /// handle for each, so none when there is no handler or no runtime.
    pub(crate) fn start<E: Event>(self: &Arc<Self>, event: &E) -> Vec<JoinHandle<()>> {
        let name = Message::of::<E>().name;
        let listeners = self.read().listeners.get(&TypeId::of::<E>()).cloned();
        let Some(listeners) = listeners else {
            tracing::debug!("no handler for the event `{name}`");
            return Vec::new();
        };
        let Some(runtime) = self.runtime.clone().or_else(|| Handle::try_current().ok()) else {
            tracing::error!("cannot publish the event `{name}`: there is no Tokio runtime");
            return Vec::new();
        };
        let start = |listener: Listener| {
            let run = listener.run.downcast_ref::<Listen<E>>()?.clone();
            let (event, handlers, handler) = (event.clone(), self.clone(), listener.handler);
            self.running.send_modify(|count| *count += 1);
            let running = Running(self.clone());
            let task = runtime.spawn(async move { run(event, handlers).await });
            Some(runtime.spawn(async move {
                let _running = running;
                match task.await {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => tracing::error!(
                        "the handler `{handler}` of the event `{name}` failed: {error}"
                    ),
                    // The text of a panic may quote the event, so it is left out.
                    Err(_) => tracing::error!(
                        "the handler `{handler}` of the event `{name}` panicked or was cancelled"
                    ),
                }
            }))
        };
        listeners.into_iter().filter_map(start).collect()
    }

    /// Waits for running event handlers and sagas, 10 seconds at most, and then removes every handler.
    pub(crate) async fn close(&self) {
        let mut running = self.running.subscribe();
        let idle = running.wait_for(|count| *count == 0);
        if tokio::time::timeout(SHUTDOWN_WAIT, idle).await.is_err() {
            tracing::warn!(
                "{} event handlers or sagas still run after {} seconds; the shutdown goes on",
                *self.running.borrow(),
                SHUTDOWN_WAIT.as_secs()
            );
        }
        let removed = std::mem::take(&mut *self.write());
        // Dropped without the lock: the classes of the handlers may use the set while they are dropped.
        drop(removed);
    }
}
