//! CQ-X1: a bus sends only the messages it names.

use pravel_cqrs::{Command, CommandBus, Query, QueryBus};

/// A command that the bus names.
struct PlaceOrder;
impl Command for PlaceOrder {
    type Output = ();
}

/// A command that it does not name.
struct CancelOrder;
impl Command for CancelOrder {
    type Output = ();
}

/// A query.
struct GetOrder;
impl Query for GetOrder {
    type Output = ();
}

/// Another query.
struct ListOrders;
impl Query for ListOrders {
    type Output = ();
}

/// Sends what the buses do not name.
async fn send(one: CommandBus<PlaceOrder>, two: QueryBus<(GetOrder, GetOrder)>) {
    let _ = one.execute(CancelOrder).await;
    let _ = two.execute(ListOrders).await;
}

/// Does nothing.
fn main() {}
