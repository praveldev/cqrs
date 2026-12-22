//! The rules CQ-1 to CQ-13 of the spec, the attributes and the injection of the buses.

// Some classes only take a bus, so that `init` sees what they can send.
#![allow(dead_code)]

use std::{
    cell::RefCell,
    sync::{Arc, Mutex, Once},
    time::Duration,
};

use pravel::{Discoverable, Discovered, NoHttp, prelude::*};
use pravel_testing::Test;
use tokio::{
    sync::{Notify, oneshot},
    time::Instant,
};

use crate::{
    Command, CommandBus, CqrsHandlers, CqrsModule, Event, EventBus, Query, QueryBus,
    command_handler, events_handler, query_handler, saga,
};

thread_local! {
    /// The log of the current test. Each test has its own thread, on which its tasks run too.
    static LOG: RefCell<String> = const { RefCell::new(String::new()) };
}

/// Writes log output into the log of the current test.
struct ThreadLog;

impl std::io::Write for ThreadLog {
    /// Appends the text.
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        LOG.with_borrow_mut(|log| log.push_str(&String::from_utf8_lossy(bytes)));
        Ok(bytes.len())
    }

    /// Does nothing.
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Captures every log line of this thread from now on.
fn capture() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(|| ThreadLog)
            .init();
    });
    LOG.take();
}

/// Returns the captured log.
fn logged() -> String {
    LOG.with_borrow(Clone::clone)
}

/// Places an order and returns its number.
pub struct PlaceOrder {
    country: String,
}
impl Command for PlaceOrder {
    type Output = u32;
}

/// Cancels an order.
pub struct CancelOrder;
impl Command for CancelOrder {
    type Output = ();
}

/// Reserves the stock of an order.
pub struct Reserve(u32);
impl Command for Reserve {
    type Output = ();
}

/// Looks up an order.
pub struct GetOrder(u32);
impl Query for GetOrder {
    type Output = String;
}

/// An order was placed.
#[derive(Clone)]
pub struct OrderPlaced(u32);
impl Event for OrderPlaced {}

/// Makes a saga return nothing or several commands.
#[derive(Clone)]
pub struct Restock(Vec<u32>);
impl Event for Restock {}

/// Collects what the handlers did.
pub struct Journal {
    lines: Mutex<Vec<String>>,
}

#[injectable]
impl Journal {
    /// Creates an empty journal.
    fn new() -> Self {
        Self {
            lines: Mutex::default(),
        }
    }

    /// Adds a line.
    fn note(&self, line: impl Into<String>) {
        self.lines.lock().unwrap().push(line.into());
    }

    /// Returns the lines, sorted, and empties the journal.
    fn take(&self) -> Vec<String> {
        let mut lines = std::mem::take(&mut *self.lines.lock().unwrap());
        lines.sort();
        lines
    }
}

/// Places orders: two handlers in one class.
#[injectable]
impl Orders {
    /// Takes the journal and the bus to publish on.
    fn constructor(journal: Journal, events: EventBus);

    /// Notes the country, publishes `OrderPlaced` and returns the number 7.
    #[command_handler]
    async fn place(command: PlaceOrder) -> Result<u32> {
        self.journal.note(format!("place {}", command.country));
        self.events.publish(OrderPlaced(7));
        Ok(7)
    }

    /// Fails: there is no order to cancel.
    #[command_handler]
    fn cancel(_command: CancelOrder) -> Result<()> {
        Err(NotFoundException::new("no such order").into())
    }
}

/// Reserves stock and answers queries.
#[injectable]
impl Stock {
    /// Takes the journal.
    fn constructor(journal: Journal);

    /// Reserves the stock of an order; 1 is sold out and 2 panics.
    #[command_handler()]
    async fn reserve(command: Reserve) -> Result<()> {
        match command.0 {
            1 => Err(BadRequestException::new("sold out").into()),
            2 => panic!("broken"),
            id => {
                self.journal.note(format!("reserve {id}"));
                Ok(())
            }
        }
    }

    /// Returns the text of the order.
    #[query_handler]
    async fn get(query: GetOrder) -> Result<String> {
        Ok(format!("order {}", query.0))
    }
}

/// Sagas of all three forms of result.
#[injectable]
impl Sagas {
    /// Reserves the stock of a placed order.
    #[saga]
    fn placed(event: OrderPlaced) -> Reserve {
        let _ = &self.journal;
        Reserve(event.0)
    }

    /// Reserves every order of the list.
    #[saga]
    async fn many(event: Restock) -> Vec<Reserve> {
        let _ = &self.journal;
        event.0.into_iter().map(Reserve).collect()
    }

    /// Reserves the last order of the list, plus 100, when there is one.
    #[saga]
    fn first(event: Restock) -> Option<Reserve> {
        let _ = &self.journal;
        event.0.last().map(|id| Reserve(id + 100))
    }

    /// Takes the journal.
    fn constructor(journal: Journal);
}

/// Listens to events, also with the attributes of nothing else.
#[injectable]
impl Audit {
    /// Takes the journal.
    fn constructor(journal: Journal);

    /// Notes the placed order.
    #[events_handler]
    async fn audit(event: OrderPlaced) {
        self.journal.note(format!("audit {}", event.0));
    }

    /// Counts the placed order.
    #[events_handler()]
    fn count(event: OrderPlaced) -> Result<()> {
        self.journal.note(format!("count {}", event.0));
        Ok(())
    }
}

/// Sends every kind of message.
#[injectable]
impl Front {
    /// Takes a bus of each sort.
    fn constructor(
        commands: CommandBus<(PlaceOrder, CancelOrder)>,
        single: CommandBus<Reserve>,
        queries: QueryBus<GetOrder>,
        events: EventBus,
    );
}

/// A first module next to `CqrsModule`, so that imports have to be told apart.
#[injectable]
pub struct First;
#[module(providers = [First], exports = [First])]
struct FirstModule;

/// A second module next to `CqrsModule`.
#[injectable]
pub struct Second;
#[module(providers = [Second], exports = [Second])]
struct SecondModule;

/// The whole application.
#[module(
    imports = [FirstModule, CqrsModule, SecondModule],
    providers = [Journal, Orders, Stock, Sagas, Audit, Front],
    exports = [Journal, Front, EventBus, CqrsHandlers],
)]
struct AppModule;

/// Section 5 and the attributes: every bus is injected next to other imports, and every handler and saga is found
/// and runs. CQ-2: the result and the error of a handler come back as they are.
#[tokio::test]
async fn cq_2_an_application_sends_every_kind_of_message() {
    let mut app = Factory::create_application_context::<AppModule>()
        .await
        .unwrap();
    let (front, journal) = (app.get::<Front>(), app.get::<Journal>());
    let command = PlaceOrder {
        country: "vn".into(),
    };
    assert_eq!(front.commands.execute(command).await.unwrap(), 7);
    let error = front.commands.execute(CancelOrder).await.unwrap_err();
    let http = error.as_http().unwrap();
    assert_eq!(http.get_status(), StatusCode::NOT_FOUND);
    let order = front.queries.execute(GetOrder(3)).await.unwrap();
    assert_eq!(order, "order 3");
    front.single.execute(Reserve(9)).await.unwrap();
    assert!(front.events.publish_async(Restock(vec![4, 5])).await);
    app.close().await.unwrap();
    assert_eq!(
        journal.take(),
        [
            "audit 7",
            "count 7",
            "place vn",
            "reserve 105",
            "reserve 4",
            "reserve 5",
            "reserve 7",
            "reserve 9",
        ]
    );
}

/// CQ-9: the commands of a saga run one after the other; one that fails or panics is logged with the saga and the
/// command, and the next one runs.
#[tokio::test]
async fn cq_9_a_failing_command_of_a_saga_does_not_stop_the_next() {
    capture();
    let app = Factory::create_application_context::<AppModule>()
        .await
        .unwrap();
    let events = app.get::<EventBus>();
    assert!(events.publish_async(Restock(vec![1, 2, 3])).await);
    let lines = app.get::<Journal>().take();
    assert_eq!(lines, ["reserve 103", "reserve 3"]);
    let log = logged();
    assert!(
        log.contains("the command `Reserve` of the saga `Sagas::many` failed: sold out"),
        "{log}"
    );
    assert!(
        log.contains("the command `Reserve` of the saga `Sagas::many` panicked"),
        "{log}"
    );
}

/// CQ-13: a text inside a command and inside an event appears in no log.
#[tokio::test]
async fn cq_13_messages_are_not_logged() {
    /// An event with a secret, whose handler fails.
    #[derive(Clone, Debug)]
    struct Secret(String);
    impl Event for Secret {}

    capture();
    let app = Factory::create_application_context::<AppModule>()
        .await
        .unwrap();
    let command = PlaceOrder {
        country: "MARKER".into(),
    };
    app.get::<Front>().commands.execute(command).await.unwrap();
    let handlers = Arc::new(CqrsHandlers::new().event(|secret: Secret| async move {
        assert!(secret.0.is_empty(), "{secret:?}");
    }));
    let events = handlers.event_bus();
    assert!(events.publish_async(Secret("MARKER".into())).await);
    let log = logged();
    assert!(log.contains("of the event `Secret` panicked"), "{log}");
    assert!(!log.contains("MARKER"), "{log}");
}

/// CQ-1: a handler runs in the task of the caller, and stops when the caller is dropped.
#[tokio::test]
async fn cq_1_a_command_runs_in_the_task_of_the_caller() {
    /// Sends on the channel when it is dropped.
    struct OnDrop(Option<oneshot::Sender<()>>);
    impl Drop for OnDrop {
        /// Tells that the handler stopped.
        fn drop(&mut self) {
            let _ = self.0.take().map(|sender| sender.send(()));
        }
    }

    let (started, has_started) = oneshot::channel();
    let (dropped, was_dropped) = oneshot::channel();
    let channels = Mutex::new(Some((started, dropped)));
    let handlers = Arc::new(CqrsHandlers::new().command(move |_: CancelOrder| {
        let (started, dropped) = channels.lock().unwrap().take().unwrap();
        async move {
            let _on_drop = OnDrop(Some(dropped));
            let _ = started.send(tokio::task::try_id());
            std::future::pending::<Result<()>>().await
        }
    }));
    let commands = handlers.command_bus::<CancelOrder>();
    let caller = tokio::spawn(async move { commands.execute(CancelOrder).await });
    assert_eq!(has_started.await.unwrap(), Some(caller.id()));
    caller.abort();
    was_dropped.await.unwrap();
}

/// CQ-4: a handler added by hand wins over a found one without an error; a test puts it in with
/// `override_provider`.
#[tokio::test]
async fn cq_4_a_fake_added_by_hand_wins() {
    let fakes = CqrsHandlers::new().command(|_: PlaceOrder| async { Ok(99) });
    let app = Test::create_testing_module::<AppModule>()
        .override_provider::<CqrsHandlers>()
        .use_value(Arc::new(fakes))
        .compile()
        .await
        .unwrap();
    let front = app.get::<Front>().unwrap();
    let _context = app.create_application_context().await.unwrap();
    let command = PlaceOrder {
        country: "vn".into(),
    };
    assert_eq!(front.commands.execute(command).await.unwrap(), 99);
}

/// A second handler of `Reserve`.
#[injectable]
impl Other {
    /// Accepts the reservation.
    #[command_handler]
    async fn reserve(_command: Reserve) -> Result<()> {
        Ok(())
    }
}

/// Two classes handle `Reserve`.
#[module(imports = [CqrsModule], providers = [Journal, Stock, Other])]
struct TwiceModule;

/// CQ-4, CQ-X7: two methods for one command stop the start.
#[tokio::test]
async fn cq_4_two_handlers_of_one_command_stop_init() {
    let error = Factory::create_application_context::<TwiceModule>()
        .await
        .err()
        .unwrap()
        .to_string();
    // Classes without dependencies are found first.
    assert_eq!(
        error,
        "invalid handler `Stock::reserve`: `Other::reserve` handles the command `Reserve` already"
    );
}

/// Sends from a controller.
#[controller("orders")]
impl OrdersController {
    /// Takes a bus for `PlaceOrder`.
    fn constructor(commands: CommandBus<PlaceOrder>);
}

/// Sends from a service of another module, a tuple among it.
#[injectable]
impl Remote {
    /// Takes a command bus of two commands and a query bus.
    fn constructor(commands: CommandBus<(CancelOrder, PlaceOrder)>, queries: QueryBus<GetOrder>);
}

/// The module of `Remote`.
#[module(imports = [CqrsModule], providers = [Remote])]
struct RemoteModule;

/// Sends only through a saga.
#[injectable]
impl OnlySaga {
    /// Reserves the stock of a placed order.
    #[saga]
    fn placed(event: OrderPlaced) -> Reserve {
        Reserve(event.0)
    }
}

/// Senders of every sort and no handler.
#[module(
    imports = [CqrsModule, RemoteModule],
    controllers = [OrdersController],
    providers = [OnlySaga],
)]
struct MissingModule;

/// CQ-3, CQ-X6: every command and query that can be sent, from a controller, a service of another module, a tuple
/// or a saga, and has no handler is named in one error, commands before queries, each sorted by name.
#[tokio::test]
async fn cq_3_all_missing_handlers_are_in_one_error() {
    let mut app = Factory::create_with_adapter::<MissingModule, _>(NoHttp)
        .await
        .unwrap();
    let error = app.init().await.unwrap_err().to_string();
    assert_eq!(
        error,
        "invalid handler `cqrs`: nothing handles the command `CancelOrder`, the command `PlaceOrder`, the command \
         `Reserve`, the query `GetOrder`. Write a method with `#[command_handler]` or `#[query_handler]` that \
         takes it, and list its class in `providers` of a module that the application imports"
    );
}

/// A handler that nothing sends to.
#[module(imports = [CqrsModule], providers = [Other])]
struct UnsentModule;

/// CQ-5: a handler whose command nobody sends is no error; a debug event names it.
#[tokio::test]
async fn cq_5_an_unused_handler_is_a_debug_event() {
    capture();
    Factory::create_application_context::<UnsentModule>()
        .await
        .unwrap();
    let log = logged();
    let text = "`Other::reserve` handles the command `Reserve`, which nothing sends";
    assert!(log.contains(text), "{log}");
}

/// Sends while it is created and from its first hook.
pub struct Eager {
    commands: Arc<CommandBus<Reserve>>,
    early: String,
}

#[injectable]
impl Eager {
    /// Sends a command while the class is created and keeps its error.
    async fn new(commands: Arc<CommandBus<Reserve>>) -> Result<Self> {
        let early = commands.execute(Reserve(0)).await.unwrap_err().to_string();
        Ok(Self { commands, early })
    }
}

impl OnModuleInit for Eager {
    /// Sends a command; fails when there is no handler yet.
    async fn on_module_init(&self) -> Result<()> {
        self.commands.execute(Reserve(5)).await
    }
}

/// Has the eager sender and its handler.
#[module(imports = [CqrsModule], providers = [Other, Eager], exports = [Eager, CqrsHandlers])]
struct EagerModule;

/// CQ-6, CQ-X8: handlers are in place before the first `on_module_init`; `execute` in a constructor fails, as does a
/// later bus for a command without a handler.
#[tokio::test]
async fn cq_6_handlers_are_in_place_before_the_first_hook() {
    let app = Factory::create_application_context::<EagerModule>()
        .await
        .unwrap();
    let text =
        "no handler for `Reserve`: the application is not initialized, has stopped, or has none";
    assert_eq!(app.get::<Eager>().early, text);
    let commands = app.get::<CqrsHandlers>().command_bus::<CancelOrder>();
    let error = commands.execute(CancelOrder).await.unwrap_err();
    assert!(error.as_http().is_none());
    assert!(
        error
            .to_string()
            .starts_with("no handler for `CancelOrder`")
    );
}

/// CQ-7: `publish` returns before a handler has finished, each handler gets the event, and without one it returns
/// `false` with a debug event.
#[tokio::test]
async fn cq_7_publish_returns_at_once() {
    capture();
    let (release, seen) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let (wait, done) = (release.clone(), seen.clone());
    let handlers = Arc::new(CqrsHandlers::new().event(move |_: OrderPlaced| {
        let (wait, done) = (wait.clone(), done.clone());
        async move {
            wait.notified().await;
            done.notify_one();
        }
    }));
    let events = handlers.event_bus();
    assert!(events.publish(OrderPlaced(1)));
    release.notify_one();
    seen.notified().await;
    assert!(!events.publish(Restock(Vec::new())));
    assert!(!events.publish_async(Restock(Vec::new())).await);
    assert!(logged().contains("no handler for the event `Restock`"));
    release.notify_one();
    events.publish_all([OrderPlaced(2)]);
    seen.notified().await;
}

/// CQ-8: an error and a panic of an event handler are logged with the event and the handler, and reach neither the
/// publisher nor the other handlers. Dropping `publish_async` does not stop them.
#[tokio::test]
async fn cq_8_errors_of_event_handlers_are_logged() {
    capture();
    let seen = Arc::new(Notify::new());
    let done = seen.clone();
    let handlers = CqrsHandlers::new()
        .event(|_: OrderPlaced| async { Result::<()>::Err(BadRequestException::new("bad").into()) })
        .event(|event: OrderPlaced| async move { assert_eq!(event.0, 0) })
        .event(move |_: OrderPlaced| {
            let done = done.clone();
            async move {
                tokio::task::yield_now().await;
                done.notify_one();
            }
        });
    let events = Arc::new(handlers).event_bus();
    assert!(events.publish_async(OrderPlaced(1)).await);
    seen.notified().await;
    let log = logged();
    let handler = "the handler `CqrsHandlers::event` of the event `OrderPlaced`";
    assert!(log.contains(&format!("{handler} failed: bad")), "{log}");
    assert!(log.contains(&format!("{handler} panicked")), "{log}");
    let publishing = events.publish_async(OrderPlaced(1));
    tokio::select! {
        biased;
        _ = publishing => {}
        () = std::future::ready(()) => {}
    }
    seen.notified().await;
}

/// CQ-10: the shutdown waits for running handlers and then removes all, after which nothing is found.
#[tokio::test(start_paused = true)]
async fn cq_10_the_shutdown_waits_for_running_handlers() {
    let mut app = Factory::create_application_context::<EagerModule>()
        .await
        .unwrap();
    let handlers = app.get::<CqrsHandlers>();
    let finished = Arc::new(Notify::new());
    let done = finished.clone();
    handlers.add_listener(
        std::any::TypeId::of::<OrderPlaced>(),
        "test",
        crate::registry::listener(move |_: OrderPlaced| {
            let done = done.clone();
            async move {
                tokio::time::sleep(Duration::from_secs(3)).await;
                done.notify_one();
            }
        }),
    );
    let events = handlers.event_bus();
    let start = Instant::now();
    assert!(events.publish(OrderPlaced(1)));
    app.close().await.unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(3));
    finished.notified().await;
    assert!(!events.publish(OrderPlaced(2)));
    let error = app.get::<Eager>().commands.execute(Reserve(5)).await;
    assert!(error.unwrap_err().to_string().starts_with("no handler"));
}

/// CQ-10: a handler that never ends holds the shutdown back for 10 seconds only.
#[tokio::test(start_paused = true)]
async fn cq_10_the_shutdown_waits_ten_seconds_at_most() {
    capture();
    let handlers =
        Arc::new(CqrsHandlers::new().event(|_: OrderPlaced| std::future::pending::<()>()));
    assert!(handlers.event_bus().publish(OrderPlaced(1)));
    let start = Instant::now();
    handlers.close().await;
    assert_eq!(start.elapsed(), Duration::from_secs(10));
    assert!(logged().contains("1 event handlers or sagas still run after 10 seconds"));
    assert!(!handlers.event_bus().publish(OrderPlaced(2)));
}

/// CQ-11: `publish` works on a thread outside the runtime.
#[tokio::test]
async fn cq_11_publish_works_outside_the_runtime() {
    let seen = Arc::new(Notify::new());
    let done = seen.clone();
    let handlers = Arc::new(CqrsHandlers::new().event(move |_: OrderPlaced| {
        let done = done.clone();
        async move { done.notify_one() }
    }));
    let events = handlers.event_bus();
    let published = std::thread::spawn(move || events.publish(OrderPlaced(1)));
    assert!(published.join().unwrap());
    seen.notified().await;
}

/// CQ-11: without any runtime `publish` logs an error and returns `false`.
#[test]
fn cq_11_publish_without_a_runtime_returns_false() {
    capture();
    let handlers = Arc::new(CqrsHandlers::new().event(|_: OrderPlaced| async {}));
    assert!(!handlers.event_bus().publish(OrderPlaced(1)));
    let text = "cannot publish the event `OrderPlaced`: there is no Tokio runtime";
    assert!(logged().contains(text));
}

/// A guard that lets nothing through.
struct Deny;

impl CanActivate for Deny {
    /// Refuses.
    async fn can_activate(&self, _ctx: &ExecutionContext) -> Result<bool> {
        Ok(false)
    }
}

/// CQ-12: a global guard does not run around a handler.
#[tokio::test]
async fn cq_12_guards_do_not_run_around_handlers() {
    let mut app = Factory::create_with_adapter::<EagerModule, _>(NoHttp)
        .await
        .unwrap();
    app.use_global_guards(Deny);
    app.init().await.unwrap();
    app.get::<Eager>()
        .commands
        .execute(Reserve(5))
        .await
        .unwrap();
}

/// The class of the example of the spec, written without the attribute.
#[injectable]
pub struct ByHand;

impl ByHand {
    /// Reserves nothing.
    async fn execute(&self, _command: Reserve) -> Result<()> {
        Ok(())
    }
}

impl Discoverable for ByHand {
    /// Offers the handler of `Reserve`.
    fn discover(self: &Arc<Self>, found: &mut Discovered) {
        let this = self.clone();
        command_handler().bind(found, "ByHand::execute", move |command: Reserve| {
            let this = this.clone();
            async move { this.execute(command).await }
        });
        query_handler().bind(found, "ByHand::get", |query: GetOrder| async move {
            Result::<String>::Ok(query.0.to_string())
        });
        events_handler().bind(found, "ByHand::note", |_: OrderPlaced| async {});
        saga().bind(found, "ByHand::saga", |_: Restock| async {
            None::<Reserve>
        });
    }
}

/// A module written by hand.
struct HandModule {
    handler: Arc<ByHand>,
    handlers: Arc<CqrsHandlers>,
}

impl Module for HandModule {
    type Imports = (Arc<CqrsModule>,);

    /// Creates the handler and takes the set.
    async fn create((cqrs,): Self::Imports) -> Result<Self> {
        Ok(Self {
            handler: Arc::new(ByHand),
            handlers: cqrs.get::<CqrsHandlers>(),
        })
    }

    /// Offers the handler.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.discover(&self.handler);
    }
}

impl Export<CqrsHandlers> for HandModule {
    /// Returns the set.
    fn export(&self) -> Arc<CqrsHandlers> {
        self.handlers.clone()
    }
}

/// Without macros: the builders that the attributes call give the same handlers.
#[tokio::test]
async fn handlers_can_be_declared_by_hand() {
    let app = Factory::create_application_context::<HandModule>()
        .await
        .unwrap();
    let handlers = app.get::<CqrsHandlers>();
    let reserve = handlers.command_bus::<Reserve>();
    reserve.execute(Reserve(1)).await.unwrap();
    let queries = handlers.query_bus::<GetOrder>();
    assert_eq!(queries.execute(GetOrder(2)).await.unwrap(), "2");
    let events = handlers.event_bus();
    assert!(events.publish_async(OrderPlaced(1)).await);
    assert!(events.publish_async(Restock(Vec::new())).await);
}

/// Handlers, but no module imports `CqrsModule`.
#[module(providers = [Journal, Stock])]
struct ForgottenModule;

/// CQ-X9: handlers without any `CqrsModule` give the warning of the core.
#[tokio::test]
async fn cq_x9_handlers_without_the_module_give_a_warning() {
    capture();
    Factory::create_application_context::<ForgottenModule>()
        .await
        .unwrap();
    let log = logged();
    let text = "2 `CqrsHandler` are declared but no module collects them";
    assert!(log.contains(text), "{log}");
}

/// Stands for the attribute of another crate, such as `#[on_event]`.
pub struct Elsewhere;

impl Elsewhere {
    /// Takes the method and drops it.
    fn bind<F: Fn(u8) -> Fut, Fut>(self, _found: &mut Discovered, _method: &'static str, _run: F) {}
}

/// A handler next to a method of another crate.
#[injectable]
impl Mixed {
    /// Accepts the reservation.
    #[command_handler]
    async fn reserve(_command: Reserve) -> Result<()> {
        Ok(())
    }

    /// Stands for a handler of another crate and does nothing.
    #[on(Elsewhere)]
    async fn other(_value: u8) {}
}

/// Lists the mixed class.
#[module(imports = [CqrsModule], providers = [Mixed], exports = [CqrsHandlers])]
struct MixedModule;

/// A class also offers items to another crate: the handler is found all the same.
#[tokio::test]
async fn a_class_may_have_methods_of_another_crate() {
    let app = Factory::create_application_context::<MixedModule>()
        .await
        .unwrap();
    let commands = app.get::<CqrsHandlers>().command_bus::<Reserve>();
    commands.execute(Reserve(1)).await.unwrap();
}

/// Stands for a database: it closes its pool in `on_application_shutdown`.
pub struct Pool {
    closed: Mutex<bool>,
}

impl OnApplicationShutdown for PoolModule {
    /// Closes the pool.
    async fn on_application_shutdown(&self, _signal: Option<ShutdownSignal>) -> Result<()> {
        *self.pool.closed.lock().unwrap() = true;
        Ok(())
    }
}

/// The module of the pool.
struct PoolModule {
    pool: Arc<Pool>,
}

impl Module for PoolModule {
    type Imports = ();

    /// Creates the pool.
    async fn create((): ()) -> Result<Self> {
        Ok(Self {
            pool: Arc::new(Pool {
                closed: Mutex::new(false),
            }),
        })
    }

    /// Asks for the shutdown hook.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.on_application_shutdown(self);
    }
}

impl Export<Pool> for PoolModule {
    /// Returns the pool.
    fn export(&self) -> Arc<Pool> {
        self.pool.clone()
    }
}

/// `CqrsModule` before the module of the pool.
#[module(imports = [CqrsModule, PoolModule], exports = [CqrsHandlers, Pool])]
struct CqrsFirstModule;

/// `CqrsModule` after the module of the pool.
#[module(imports = [PoolModule, CqrsModule], exports = [CqrsHandlers, Pool])]
struct PoolFirstModule;

/// Closes an application of `M` while an event handler runs, and tells whether the pool was open when the handler
/// came to write.
async fn writes_during_the_shutdown<M>() -> bool
where
    M: Module + pravel::Export<CqrsHandlers> + pravel::Export<Pool>,
{
    let mut app = Factory::create_application_context::<M>().await.unwrap();
    let pool = app.get::<Pool>();
    let written = Arc::new(Mutex::new(None));
    let outcome = written.clone();
    let handlers = app.get::<CqrsHandlers>();
    handlers.add_listener(
        std::any::TypeId::of::<OrderPlaced>(),
        "test",
        crate::registry::listener(move |_: OrderPlaced| {
            let (pool, outcome) = (pool.clone(), outcome.clone());
            async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                *outcome.lock().unwrap() = Some(!*pool.closed.lock().unwrap());
            }
        }),
    );
    assert!(handlers.event_bus().publish(OrderPlaced(1)));
    app.close().await.unwrap();
    written.lock().unwrap().unwrap()
}

/// CQ-10: running handlers keep what a module gives them when that module is imported before `CqrsModule`, and
/// lose it when it is imported after, as the rustdoc of `CqrsModule` says.
#[tokio::test(start_paused = true)]
async fn cq_10_the_order_of_imports_decides_what_handlers_can_use() {
    assert!(writes_during_the_shutdown::<PoolFirstModule>().await);
    assert!(!writes_during_the_shutdown::<CqrsFirstModule>().await);
}
