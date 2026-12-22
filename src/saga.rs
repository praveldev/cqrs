//! Sagas: a method that answers an event with commands (`@Saga`).

use std::sync::Arc;

use pravel::{Discovered, Result};

use crate::{
    Command, CqrsHandlers, Event,
    handler::{CqrsHandler, Role},
    message::Message,
    registry::{Kind, Listen},
};

/// Declares a method that answers an event with commands (`@Saga`).
pub fn saga() -> Saga {
    Saga
}

/// The declaration of a saga (`@Saga`).
pub struct Saga;

impl Saga {
    /// Offers the saga to [`CqrsModule`](crate::CqrsModule), as `@Saga` does. `handler` names it in logs.
    /// `#[injectable]` writes this call.
    pub fn bind<E, F, Fut>(self, found: &mut Discovered, handler: &'static str, run: F)
    where
        E: Event,
        F: Fn(E) -> Fut + Send + Sync + 'static,
        Fut: Future<Output: SagaCommands> + Send + 'static,
    {
        let run = Arc::new(run);
        let listen: Listen<E> = Arc::new(move |event, handlers| {
            let run = run.clone();
            Box::pin(async move {
                for command in run(event).await.into_commands() {
                    let handlers = handlers.clone();
                    // A task of its own, so that a command that panics does not stop the next one.
                    let sent = tokio::spawn(send(handlers, command));
                    let name = Message::of::<<Fut::Output as SagaCommands>::Command>().name;
                    match sent.await {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => tracing::error!(
                            "the command `{name}` of the saga `{handler}` failed: {error}"
                        ),
                        Err(_) => tracing::error!(
                            "the command `{name}` of the saga `{handler}` panicked or was cancelled"
                        ),
                    }
                }
                Ok(())
            })
        });
        found.add(CqrsHandler {
            handler,
            message: Message::of::<E>(),
            run: Arc::new(listen),
            role: Role::Saga(Message::of::<<Fut::Output as SagaCommands>::Command>()),
        });
    }
}

/// Sends a command of a saga and drops its result.
async fn send<C: Command>(handlers: Arc<CqrsHandlers>, command: C) -> Result<()> {
    let sent = handlers.send::<C, C::Output>(Kind::Command, command);
    sent.await.map(drop)
}

/// What a saga returns: a command, an `Option` or a `Vec` of one type of command (the stream of commands of a
/// `@Saga`). Sealed.
#[diagnostic::on_unimplemented(
    message = "a saga cannot return `{Self}`",
    note = "return a command, an `Option` or a `Vec` of one type of command"
)]
pub trait SagaCommands: sealed::Sealed {
    /// The type of the commands.
    type Command: Command;
    /// Returns the commands in the order in which they run.
    fn into_commands(self) -> Vec<Self::Command>;
}

/// Keeps [`SagaCommands`] closed to other crates.
mod sealed {
    use crate::Command;

    /// Implemented for what a saga may return.
    pub trait Sealed {}

    impl<C: Command> Sealed for C {}
    impl<C: Command> Sealed for Option<C> {}
    impl<C: Command> Sealed for Vec<C> {}
}

impl<C: Command> SagaCommands for C {
    type Command = C;

    /// Returns the one command.
    fn into_commands(self) -> Vec<C> {
        vec![self]
    }
}

impl<C: Command> SagaCommands for Option<C> {
    type Command = C;

    /// Returns the command, if there is one.
    fn into_commands(self) -> Vec<C> {
        self.into_iter().collect()
    }
}

impl<C: Command> SagaCommands for Vec<C> {
    type Command = C;

    /// Returns the commands.
    fn into_commands(self) -> Vec<C> {
        self
    }
}
