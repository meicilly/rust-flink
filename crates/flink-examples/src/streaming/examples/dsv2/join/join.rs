//! Bounded inner join of order lines and shipments on order ID.

use flink_datastream::{
    Collector, DataStream, ExecutionEnvironment, ListStateDeclaration,
    OneInputStreamProcessFunction, PartitionedContext, Result, StateDeclaration,
    TwoInputNonBroadcastStreamProcessFunction,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Order {
    pub order_id: i64,
    pub product_id: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shipment {
    pub order_id: i64,
    pub shipment_id: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShippedOrder {
    pub order_id: i64,
    pub product_id: i64,
    pub shipment_id: i64,
}

// V2 connects non-keyed inputs. Preserve their origin so that a single key_by
// can route both kinds of record to the same order's managed state.
enum Input {
    Order(Order),
    Shipment(Shipment),
}

struct Connect;

impl TwoInputNonBroadcastStreamProcessFunction<Order, Shipment, Input> for Connect {
    fn process_record_from_first_input(
        &mut self,
        order: Order,
        out: &mut Collector<Input>,
        _: &mut PartitionedContext,
    ) -> Result<()> {
        out.collect(Input::Order(order));
        Ok(())
    }

    fn process_record_from_second_input(
        &mut self,
        shipment: Shipment,
        out: &mut Collector<Input>,
        _: &mut PartitionedContext,
    ) -> Result<()> {
        out.collect(Input::Shipment(shipment));
        Ok(())
    }
}

/// Emit a pair when its second member arrives, in either input order.
/// Both lists are retained for the duration of the bounded job.
pub struct Join {
    products: ListStateDeclaration<i64>,
    shipments: ListStateDeclaration<i64>,
}

impl Join {
    pub fn run(
        orders: impl IntoIterator<Item = Order>,
        shipments: impl IntoIterator<Item = Shipment>,
    ) -> Result<Vec<ShippedOrder>> {
        let env = ExecutionEnvironment::new();
        Self::stream(&env, orders, shipments).collect()
    }

    pub fn stream(
        env: &ExecutionEnvironment,
        orders: impl IntoIterator<Item = Order>,
        shipments: impl IntoIterator<Item = Shipment>,
    ) -> DataStream<ShippedOrder> {
        let orders = env.from_collection(orders).with_name("orders");
        let shipments = env.from_collection(shipments).with_name("shipments");
        orders
            .connect_and_process(shipments, Connect)
            .key_by(|record| match record {
                Input::Order(order) => order.order_id,
                Input::Shipment(shipment) => shipment.order_id,
            })
            .with_key_selector_name("order_id")
            .process(Self {
                products: ListStateDeclaration::new("products"),
                shipments: ListStateDeclaration::new("shipments"),
            })
            .with_name("Join")
    }
}

impl OneInputStreamProcessFunction<Input, ShippedOrder> for Join {
    fn uses_states(&self) -> Vec<StateDeclaration> {
        vec![self.products.declaration(), self.shipments.declaration()]
    }

    fn process_record(
        &mut self,
        record: Input,
        out: &mut Collector<ShippedOrder>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        let order_id = *ctx.current_key::<i64>()?;
        let state = ctx.state_manager();
        match record {
            Input::Order(Order { product_id, .. }) => {
                state.list_state(&self.products)?.add(product_id);
                for &shipment_id in state.list_state(&self.shipments)?.get() {
                    out.collect(ShippedOrder {
                        order_id,
                        product_id,
                        shipment_id,
                    });
                }
            }
            Input::Shipment(Shipment { shipment_id, .. }) => {
                state.list_state(&self.shipments)?.add(shipment_id);
                for &product_id in state.list_state(&self.products)?.get() {
                    out.collect(ShippedOrder {
                        order_id,
                        product_id,
                        shipment_id,
                    });
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flink_datastream::{OperatorKind, StreamPartitioner};

    fn order(order_id: i64, product_id: i64) -> Order {
        Order {
            order_id,
            product_id,
        }
    }

    fn shipment(order_id: i64, shipment_id: i64) -> Shipment {
        Shipment {
            order_id,
            shipment_id,
        }
    }

    #[test]
    fn matches_both_arrival_orders_and_all_pairs_for_repeated_keys() -> Result<()> {
        let rows = Join::run(
            [order(1, 10), order(2, 20), order(1, 11), order(3, 30)],
            [
                shipment(2, 200),
                shipment(1, 100),
                shipment(4, 400),
                shipment(1, 101),
            ],
        )?;
        let ids: Vec<_> = rows
            .iter()
            .map(|r| (r.order_id, r.product_id, r.shipment_id))
            .collect();
        assert_eq!(
            ids,
            [
                (2, 20, 200),
                (1, 10, 100),
                (1, 11, 100),
                (1, 10, 101),
                (1, 11, 101),
            ]
        );
        Ok(())
    }

    #[test]
    fn plan_connects_two_inputs_before_the_keyed_join() -> Result<()> {
        let stream = Join::stream(&ExecutionEnvironment::new(), [order(1, 2)], []);
        let graph = stream.compile_to_job_graph("Join")?;
        let vertices = &graph.job_graph.vertices;
        assert_eq!(vertices.len(), 4);
        assert_eq!(
            graph.vertices[&vertices[2].id].operators[0].kind,
            OperatorKind::TwoInputProcess
        );
        assert_eq!(vertices[2].inputs.len(), 2);
        assert!(matches!(
            &graph.partitioners[&vertices[3].inputs[0].source],
            StreamPartitioner::KeyBy { selector, .. } if selector.name == "order_id"
        ));
        assert!(stream.collect()?.is_empty());
        Ok(())
    }
}
