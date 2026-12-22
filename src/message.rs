//! What is sent: commands, queries and events, and the lists of them that a bus is typed with.

use std::any::{TypeId, type_name};

/// Something to do, with one handler (`Command<T>` of `@nestjs/cqrs`).
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a command",
    label = "not a command",
    note = "write `impl Command for {Self} {{ type Output = ..; }}`"
)]
pub trait Command: Send + 'static {
    /// What its handler returns.
    type Output: Send + 'static;
}

/// Something to look up, with one handler (`Query<T>` of `@nestjs/cqrs`).
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a query",
    label = "not a query",
    note = "write `impl Query for {Self} {{ type Output = ..; }}`"
)]
pub trait Query: Send + 'static {
    /// What its handler returns.
    type Output: Send + 'static;
}

/// Something that happened, with any number of handlers (`IEvent`). Each handler gets a clone.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an event",
    label = "not an event",
    note = "write `impl Event for {Self} {{}}`"
)]
pub trait Event: Clone + Send + Sync + 'static {}

/// The commands of a [`CommandBus`](crate::CommandBus): one [`Command`], or a tuple of 1 to 16 (the type argument of
/// `CommandBus`). Sealed.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a command",
    label = "not a command",
    note = "write `impl Command for {Self} {{ type Output = ..; }}`"
)]
pub trait Commands: sealed::Commands + 'static {}

/// The queries of a [`QueryBus`](crate::QueryBus): one [`Query`], or a tuple of 1 to 16 (the type argument of
/// `QueryBus`). Sealed.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a query",
    label = "not a query",
    note = "write `impl Query for {Self} {{ type Output = ..; }}`"
)]
pub trait Queries: sealed::Queries + 'static {}

/// A list that contains `M`. `At` is its position, which is always inferred. NestJS has no counterpart: its buses
/// take every message. Sealed: only the lists of this crate implement it.
pub trait Includes<M, At>: sealed::Includes<M, At> {}

// The relation is stated on the message and turned around here. Stated on the list, rustc would take the only message
// of a one-message bus as the type of the argument, and report a type mismatch in place of the text of `ListedIn`.
impl<L, M, At> sealed::Includes<M, At> for L where M: sealed::ListedIn<L, At> {}
impl<L, M, At> Includes<M, At> for L where M: sealed::ListedIn<L, At> {}

/// Position of a message that is the whole list.
pub struct Alone;

/// Position of a message in a tuple.
pub struct At<const N: usize>;

impl<M> sealed::ListedIn<M, Alone> for M {}

/// Name and identity of the type of a message.
#[derive(Clone, Copy)]
pub(crate) struct Message {
    /// Identity of the type.
    pub(crate) id: TypeId,
    /// Name of the type without module paths, for errors and logs.
    pub(crate) name: &'static str,
}

impl Message {
    /// Describes `M`.
    pub(crate) fn of<M: 'static>() -> Self {
        let full = type_name::<M>();
        // The path of the type itself ends before its first type argument.
        let path = full.split('<').next().unwrap_or(full);
        let start = path.rfind(':').map_or(0, |colon| colon + 1);
        Self {
            id: TypeId::of::<M>(),
            name: full.get(start..).unwrap_or(full),
        }
    }
}

/// Keeps the lists closed to other crates.
pub(crate) mod sealed {
    use super::Message;

    /// A list of commands.
    pub trait Commands {
        /// Returns the commands of the list.
        #[allow(private_interfaces)]
        fn messages() -> Vec<Message>;
    }

    /// A list of queries.
    pub trait Queries {
        /// Returns the queries of the list.
        #[allow(private_interfaces)]
        fn messages() -> Vec<Message>;
    }

    /// Seals [`Includes`](super::Includes).
    pub trait Includes<M, At> {}

    /// A message that the list `L` contains at `At`.
    #[diagnostic::on_unimplemented(
        message = "`{L}` does not include `{Self}`",
        label = "this bus cannot send it",
        note = "name every message that the class sends: `CommandBus<({L}, {Self})>`"
    )]
    pub trait ListedIn<L, At> {}
}

impl<C: Command> sealed::Commands for C {
    /// Returns the one command.
    #[allow(private_interfaces)]
    fn messages() -> Vec<Message> {
        vec![Message::of::<C>()]
    }
}
impl<C: Command> Commands for C {}

impl<Q: Query> sealed::Queries for Q {
    /// Returns the one query.
    #[allow(private_interfaces)]
    fn messages() -> Vec<Message> {
        vec![Message::of::<Q>()]
    }
}
impl<Q: Query> Queries for Q {}

/// Implements [`Includes`] for one position of one tuple.
macro_rules! impl_position {
    (($($all:ident)+) $name:ident $at:literal) => {
        impl<$($all),+> sealed::ListedIn<($($all,)+), At<$at>> for $name {}
    };
}

/// Implements the three list traits for one tuple size.
macro_rules! impl_tuple {
    ($all:tt; $($name:ident $at:literal)+) => {
        impl_tuple!(@lists $($name)+);
        $(impl_position!($all $name $at);)+
    };
    (@lists $($name:ident)+) => {
        impl<$($name: Command),+> sealed::Commands for ($($name,)+) {
            /// Returns the commands of the tuple.
            #[allow(private_interfaces)]
            fn messages() -> Vec<Message> {
                vec![$(Message::of::<$name>()),+]
            }
        }
        impl<$($name: Command),+> Commands for ($($name,)+) {}

        impl<$($name: Query),+> sealed::Queries for ($($name,)+) {
            /// Returns the queries of the tuple.
            #[allow(private_interfaces)]
            fn messages() -> Vec<Message> {
                vec![$(Message::of::<$name>()),+]
            }
        }
        impl<$($name: Query),+> Queries for ($($name,)+) {}
    };
}

impl_tuple!((A); A 0);
impl_tuple!((A B); A 0 B 1);
impl_tuple!((A B C); A 0 B 1 C 2);
impl_tuple!((A B C D); A 0 B 1 C 2 D 3);
impl_tuple!((A B C D E); A 0 B 1 C 2 D 3 E 4);
impl_tuple!((A B C D E F); A 0 B 1 C 2 D 3 E 4 F 5);
impl_tuple!((A B C D E F G); A 0 B 1 C 2 D 3 E 4 F 5 G 6);
impl_tuple!((A B C D E F G H); A 0 B 1 C 2 D 3 E 4 F 5 G 6 H 7);
impl_tuple!((A B C D E F G H I); A 0 B 1 C 2 D 3 E 4 F 5 G 6 H 7 I 8);
impl_tuple!((A B C D E F G H I J); A 0 B 1 C 2 D 3 E 4 F 5 G 6 H 7 I 8 J 9);
impl_tuple!((A B C D E F G H I J K); A 0 B 1 C 2 D 3 E 4 F 5 G 6 H 7 I 8 J 9 K 10);
impl_tuple!((A B C D E F G H I J K L); A 0 B 1 C 2 D 3 E 4 F 5 G 6 H 7 I 8 J 9 K 10 L 11);
impl_tuple!((A B C D E F G H I J K L M); A 0 B 1 C 2 D 3 E 4 F 5 G 6 H 7 I 8 J 9 K 10 L 11 M 12);
impl_tuple!((A B C D E F G H I J K L M N); A 0 B 1 C 2 D 3 E 4 F 5 G 6 H 7 I 8 J 9 K 10 L 11 M 12 N 13);
impl_tuple!((A B C D E F G H I J K L M N O); A 0 B 1 C 2 D 3 E 4 F 5 G 6 H 7 I 8 J 9 K 10 L 11 M 12 N 13 O 14);
impl_tuple!((A B C D E F G H I J K L M N O P); A 0 B 1 C 2 D 3 E 4 F 5 G 6 H 7 I 8 J 9 K 10 L 11 M 12 N 13 O 14 P 15);
