![Pravel CQRS: commands, queries, events and sagas](assets/banner.png)

# Pravel CQRS

[![CI](https://github.com/praveldev/cqrs/actions/workflows/ci.yml/badge.svg)](https://github.com/praveldev/cqrs/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](Cargo.toml)

> **Status: in development and not ready for production.** `pravel-cqrs` is an extension of [Pravel](https://github.com/praveldev/pravel), a Rust framework with the structure of NestJS. It is not on crates.io, and its API may change before 1.0.

`pravel-cqrs` is the counterpart of `@nestjs/cqrs`: commands, queries, events and sagas. Every Rust block on this page is a doctest.

```toml
pravel-cqrs = { git = "https://github.com/praveldev/cqrs" }
```

## A command and what follows

NestJS:

```ts
export class PlaceOrder extends Command<number> { constructor(public country: string) { super(); } }

@CommandHandler(PlaceOrder)
export class PlaceOrderHandler implements ICommandHandler<PlaceOrder> {
  constructor(private events: EventBus) {}
  async execute(command: PlaceOrder) { this.events.publish(new OrderPlaced(7)); return 7; }
}

@Saga()
placed = (events$) => events$.pipe(ofType(OrderPlaced), map((e) => new Reserve(e.id)));

// await this.commandBus.execute(new PlaceOrder('VN'));
```

pravel:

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
    fn constructor(events: EventBus);

    #[command_handler]
    async fn place(command: PlaceOrder) -> Result<u32> {
        let _ = command.country;
        self.events.publish(OrderPlaced(7));
        Ok(7)
    }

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

Without macros, a set of handlers is built by hand, and it is also what a test uses:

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

## What there is

| NestJS | pravel |
|---|---|
| `@CommandHandler`, `@QueryHandler`, `@EventsHandler`, `@Saga` | `#[command_handler]`, `#[query_handler]`, `#[events_handler]`, `#[saga]`, with `use` of the function of that name |
| `Command<T>`, `Query<T>`, `IEvent` | `impl Command` and `impl Query` with an `Output`, `impl Event` |
| `CommandBus`, `QueryBus` | `CommandBus<(A, B)>`, `QueryBus<Q>`: up to 16 messages |
| `EventBus.publish`, `publishAll` | `publish`, `publish_all`, and `publish_async`, which waits |

A saga returns one command, an `Option` or a `Vec` of them.

## Differences from NestJS

- A handler is a method, and several may be in one class.
- The type of the message says which handler runs. Two handlers of one command, or a bus with a command that nothing handles, stop `init`.
- A saga takes one type of event, not a stream: no RxJS, no `delay` and no joining of events.
- Errors of event handlers and sagas are logged. Guards, interceptors and filters do not run.

## Not supported yet

`AggregateRoot`, `EventPublisher`, `UnhandledExceptionBus`, publishers that send events outside the process, request-scoped handlers and `rethrowUnhandled`.

## For AI assistants

[skills/pravel-cqrs](skills/pravel-cqrs/SKILL.md) is an agent skill: one file with what an assistant needs to use this crate. Copy the folder to `.claude/skills/` of your project, or to the place where your tool looks for skills. Its Rust blocks run as tests. [AGENTS.md](AGENTS.md) is for assistants that work on this repository.

## Contributing

Issues and pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md). Report a vulnerability in private, as [SECURITY.md](SECURITY.md) describes. What changed is in the [changelog](CHANGELOG.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in `pravel-cqrs` by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
