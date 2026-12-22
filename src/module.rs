//! The module that provides the buses and gives them the handlers of the application.

use std::{
    any::TypeId,
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex, PoisonError},
};

use pravel::{
    AppError, Export, Module, ModuleBuilder, OnApplicationShutdown, ProviderCell, Result,
    ShutdownSignal,
};

use crate::{
    CommandBus, Commands, CqrsHandlers, EventBus, Queries, QueryBus,
    handler::{CqrsHandler, Role},
    message::Message,
    registry::Kind,
};

/// The commands and queries that some bus of the application can send, by kind and name.
type Sent = Arc<Mutex<BTreeSet<(Kind, &'static str, TypeId)>>>;

/// Records messages that can be sent.
fn record(sent: &Sent, kind: Kind, messages: impl IntoIterator<Item = Message>) {
    let mut sent = sent.lock().unwrap_or_else(PoisonError::into_inner);
    for message in messages {
        sent.insert((kind, message.name, message.id));
    }
}

/// Provides the buses and gives them the handlers of the application (`CqrsModule.forRoot()`). Import it in the
/// modules that send commands, queries or events. Exports [`CommandBus`], [`QueryBus`], [`EventBus`] and
/// [`CqrsHandlers`].
///
/// # Shutdown
///
/// The module waits for running event handlers and sagas, 10 seconds at most, in `on_application_shutdown`, which
/// comes after the requests are drained. Modules get that hook one after another: nearer to the root first, and at
/// the same distance the one imported later first. So **import `CqrsModule` after the modules whose resources the
/// handlers use**, such as a database:
///
/// ```text
/// #[module(imports = [DatabaseModule, CqrsModule])]
/// ```
///
/// With `[CqrsModule, DatabaseModule]` the database closes its pool first, and handlers that still run lose their
/// writes. The same happens, in any order, when `CqrsModule` is further from the root than the database module, as
/// when only a feature module imports it while the root imports the database.
pub struct CqrsModule {
    handlers: Arc<CqrsHandlers>,
    events: Arc<EventBus>,
    sent: Sent,
}

impl Module for CqrsModule {
    type Imports = ();

    /// Creates the set of handlers, or takes the one a test put in its place.
    async fn create((): ()) -> Result<Self> {
        let handlers = ProviderCell::<CqrsHandlers>::new()
            .get_or_init(async { Ok(Arc::new(CqrsHandlers::new())) })
            .await?;
        Ok(Self {
            events: handlers.event_bus(),
            handlers,
            sent: Sent::default(),
        })
    }

    /// Asks for the handlers of the application and for the shutdown hook.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        let (handlers, sent) = (self.handlers.clone(), self.sent.clone());
        module
            .collect::<CqrsHandler, _>(move |found| install(&handlers, &sent, &found))
            .on_application_shutdown(self);
    }
}

/// Puts the found handlers into the set. Fails when two handle one command or query, or when a message that can be
/// sent has no handler.
fn install(
    handlers: &CqrsHandlers,
    sent: &Sent,
    found: &[Arc<CqrsHandler>],
) -> Result<(), AppError> {
    let mut requests = HashMap::new();
    for item in found {
        let Message { id, name } = item.message;
        match item.role {
            Role::Request(kind) => {
                if let Some(first) = requests.insert((kind, id), (name, item.handler)) {
                    let reason =
                        format!("`{}` handles the {} `{name}` already", first.1, kind.word());
                    return Err(AppError::invalid_handler(item.handler, reason));
                }
                handlers.set_request(kind, id, false, item.run.clone());
            }
            Role::Listener => handlers.add_listener(id, item.handler, item.run.clone()),
            Role::Saga(command) => {
                record(sent, Kind::Command, [command]);
                handlers.add_listener(id, item.handler, item.run.clone());
            }
        }
    }
    let sent = sent.lock().unwrap_or_else(PoisonError::into_inner);
    for (&(kind, id), &(name, handler)) in &requests {
        if !sent.contains(&(kind, name, id)) {
            let word = kind.word();
            tracing::debug!("`{handler}` handles the {word} `{name}`, which nothing sends");
        }
    }
    let missing: Vec<_> = sent
        .iter()
        .filter(|(kind, _, id)| !handlers.handles(*kind, *id))
        .map(|(kind, name, _)| format!("the {} `{name}`", kind.word()))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    let reason = format!(
        "nothing handles {}. Write a method with `#[command_handler]` or `#[query_handler]` that takes it, and \
         list its class in `providers` of a module that the application imports",
        missing.join(", ")
    );
    Err(AppError::invalid_handler("cqrs", reason))
}

impl OnApplicationShutdown for CqrsModule {
    /// Waits for running event handlers and sagas, then removes every handler.
    async fn on_application_shutdown(&self, _signal: Option<ShutdownSignal>) -> Result<()> {
        self.handlers.close().await;
        Ok(())
    }
}

impl<L: Commands> Export<CommandBus<L>> for CqrsModule {
    /// Returns a command bus, and records the commands that its holder can send.
    fn export(&self) -> Arc<CommandBus<L>> {
        record(&self.sent, Kind::Command, L::messages());
        self.handlers.command_bus()
    }
}

impl<L: Queries> Export<QueryBus<L>> for CqrsModule {
    /// Returns a query bus, and records the queries that its holder can send.
    fn export(&self) -> Arc<QueryBus<L>> {
        record(&self.sent, Kind::Query, L::messages());
        self.handlers.query_bus()
    }
}

impl Export<EventBus> for CqrsModule {
    /// Returns the event bus, the same one for every importer.
    fn export(&self) -> Arc<EventBus> {
        self.events.clone()
    }
}

impl Export<CqrsHandlers> for CqrsModule {
    /// Returns the set of handlers.
    fn export(&self) -> Arc<CqrsHandlers> {
        self.handlers.clone()
    }
}
