---
name: pravel-cqrs
description: "CQRS for pravel (Rust), the counterpart of @nestjs/cqrs. Use for CommandBus, QueryBus, EventBus, @CommandHandler, @QueryHandler, @EventsHandler, sagas, or separating reads from writes."
---

# pravel-cqrs

## Install

```toml
pravel-cqrs = { git = "https://github.com/praveldev/cqrs" }
```

Or `pravel add pravel-cqrs`. No features. Testing also needs `pravel-testing`.

## Minimal example

```rust
use pravel::prelude::*;
use pravel_cqrs::{Command, CommandBus, CqrsModule, Event, EventBus, command_handler, saga};
/// Places an order and returns its number.
pub struct PlaceOrder {
    /// Where it goes.
    pub country: String,
}
impl Command for PlaceOrder {
    type Output = u32;
}
/// Reserves the stock.
pub struct Reserve(u32);
impl Command for Reserve {
    type Output = ();
}
/// An order was placed. Each handler gets a clone.
#[derive(Clone)]
pub struct OrderPlaced(u32);
impl Event for OrderPlaced {}
/// Handles the commands, and answers an event with a command.
#[injectable]
impl Orders {
    /// Takes the event bus.
    fn constructor(events: EventBus);
    /// Places the order and tells about it.
    #[command_handler]
    async fn place(command: PlaceOrder) -> Result<u32> {
        let _ = command.country;
        self.events.publish(OrderPlaced(7));
        Ok(7)
    }
    /// Reserves the stock.
    #[command_handler]
    async fn reserve(command: Reserve) -> Result<()> {
        let _ = (&self.events, command.0);
        Ok(())
    }
    /// A saga: the command that it returns is executed.
    #[saga]
    fn placed(event: OrderPlaced) -> Reserve {
        let _ = &self.events;
        Reserve(event.0)
    }
}
/// Sends the command. A bus names what it can send: another command does not compile.
#[injectable]
impl Front {
    /// Takes the bus.
    fn constructor(commands: CommandBus<PlaceOrder>);
    /// Places an order.
    pub async fn place() -> Result<u32> {
        self.commands.execute(PlaceOrder { country: "VN".to_owned() }).await
    }
}
/// The application.
#[module(imports = [CqrsModule], providers = [Orders, Front], exports = [Front])]
pub struct AppModule;
/// `init` fails when a command of a bus has no handler.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let mut app = Factory::create_application_context::<AppModule>().await?;
    assert_eq!(app.get::<Front>().place().await.expect("the handler succeeds"), 7);
    app.close().await
}
```

## Common tasks

| Task | Code |
|---|---|
| Command, query | `impl Command for X { type Output = T; }`, `impl Query for Y { type Output = T; }` |
| Event | `#[derive(Clone)]` and `impl Event for E {}` |
| Handlers | `#[command_handler]`, `#[query_handler]`, `#[events_handler]`, `#[saga]` on methods of an `#[injectable]` class; `use pravel_cqrs::..` the same name |
| Send a command or query | `CommandBus<X>` / `QueryBus<Y>` in `constructor`, then `.execute(msg).await?` |
| Several messages on one bus | `CommandBus<(A, B)>`, up to 16 |
| Publish | `events.publish(e)` (returns at once), `publish_all(list)`, `publish_async(e).await` (waits) |
| Saga result | one command, `Option<C>` or `Vec<C>` of one command type |
| Event handler result | `()` or `Result` |

Without macros or modules (also the way to build fakes):

```rust
use std::sync::Arc;
use pravel_cqrs::{Command, CqrsHandlers};
/// Doubles a number.
struct Double(u32);
impl Command for Double {
    type Output = u32;
}
/// Registers a handler and sends a command.
#[pravel::main]
async fn main() {
    let handlers = Arc::new(
        CqrsHandlers::new().command(|command: Double| async move { Ok::<_, pravel::Exception>(command.0 * 2) }),
    );
    let bus = handlers.command_bus::<Double>();
    assert_eq!(bus.execute(Double(21)).await.unwrap(), 42);
}
```

`CqrsHandlers` also has `query(..)`, `event(..)`, `query_bus()` and `event_bus()`.

## Rules that are easy to get wrong

- Guards, interceptors, pipes and filters do not run for handlers: check permissions before you send, or inside the handler.
- Errors of event handlers and sagas are only logged; `publish_async` does not return them. Events are not persisted.
- A class with a handler must be in `providers` of a module that the application imports.
- One handler per command or query. A second one, or a bus with a message that nothing handles, fails `init`.
- Import `CqrsModule` in every module whose classes inject a bus.
- Import `CqrsModule` after the modules whose resources handlers use (`imports = [DatabaseModule, CqrsModule]`), and no further from the root than them; otherwise the database may close while handlers still run.
- Shutdown waits at most 10 seconds for running event handlers and sagas.
- Buses do not work before `init` or after shutdown: do not send from a constructor.
- `publish` returns before handlers run; use `publish_async` when the next line depends on them.

## Testing

Run real handlers with `Factory::create_application_context`, or replace handlers with fakes through `pravel-testing`. A command or query handler added by hand wins over the one of a class; an event handler added by hand runs next to those of the classes. Handlers are installed by `init`, so create a context or application:

```text
let fakes = CqrsHandlers::new()
    .command(|command: PlaceOrder| async move { Ok::<_, pravel::Exception>(1) });
let module = Test::create_testing_module::<AppModule>()
    .override_provider::<CqrsHandlers>()
    .use_value(Arc::new(fakes))
    .compile()
    .await?;
let context = module.create_application_context().await?;
```

## Do not

| NestJS habit | Write instead |
|---|---|
| One class per handler with `execute` | a method with `#[command_handler]`; several may share a class |
| `@CommandHandler(PlaceOrder)` | the parameter type of the method says which command |
| `CommandBus` for everything | `CommandBus<(A, B)>`, naming what this class sends |
| `CqrsModule.forRoot()` | `imports = [CqrsModule]` |
| RxJS saga with `ofType`, `delay`, `merge` | `#[saga]` that takes one event type and returns commands |
| `new PlaceOrder(..)` | a struct literal |

Not supported: `AggregateRoot`, `EventPublisher`, `UnhandledExceptionBus`, external event publishers, request-scoped handlers, `rethrowUnhandled`.
