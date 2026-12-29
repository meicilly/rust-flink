//! Count orders per product in non-overlapping event-time hours.

use super::super::{watermarked_source, HOUR_MS};
use flink_datastream::{
    Collector, ExecutionEnvironment, MapStateDeclaration, OneInputStreamProcessFunction,
    PartitionedContext, Result, StateDeclaration, WatermarkStrategy,
};
use flink_streaming_runtime::{EventTimeTrigger, EventTimeWindows, TumblingEventTimeWindows};

/// One unit sold at the given event time, in milliseconds since the epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProductOrder {
    pub product_id: i64,
    pub timestamp_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProductSales {
    pub product_id: i64,
    pub start_time_ms: i64,
    pub sales_quantity: u64,
}

/// The product is the stream key. Each open window has a separate counter
/// indexed by its timer timestamp.
pub struct CountProductSalesWindowing {
    windows: EventTimeWindows,
    sales: MapStateDeclaration<i64, ProductSales>,
}

impl CountProductSalesWindowing {
    /// Orders normally arrive in timestamp order. A closed hour cannot be reopened.
    pub fn run(orders: impl IntoIterator<Item = ProductOrder>) -> Result<Vec<ProductSales>> {
        let env = ExecutionEnvironment::new();
        watermarked_source(
            &env,
            orders,
            |o| o.timestamp_ms,
            WatermarkStrategy::default(),
        )
        .key_by(|order| order.product_id)
        .process(Self {
            windows: TumblingEventTimeWindows::of(HOUR_MS)?,
            sales: MapStateDeclaration::new("sales"),
        })
        .collect()
    }
}

impl OneInputStreamProcessFunction<ProductOrder, ProductSales> for CountProductSalesWindowing {
    fn uses_states(&self) -> Vec<StateDeclaration> {
        vec![self.sales.declaration()]
    }

    fn process_record(
        &mut self,
        order: ProductOrder,
        _: &mut Collector<ProductSales>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        for window in self.windows.assign_windows(order.timestamp_ms)? {
            let clock = ctx.event_time_manager();
            if EventTimeTrigger::on_element(window, clock.current_time()) {
                // Zero allowed lateness. This window has already fired.
                continue;
            }
            let deadline = window.max_timestamp();
            clock.register_timer(deadline);
            let mut sales = ctx.state_manager().map_state(&self.sales)?;
            let mut row = sales.get(&deadline).copied().unwrap_or(ProductSales {
                product_id: order.product_id,
                start_time_ms: window.start,
                sales_quantity: 0,
            });
            row.sales_quantity += 1;
            sales.put(deadline, row);
        }
        Ok(())
    }

    fn on_event_timer(
        &mut self,
        timestamp: i64,
        out: &mut Collector<ProductSales>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        if let Some(row) = ctx
            .state_manager()
            .map_state(&self.sales)?
            .remove(&timestamp)
        {
            out.collect(row);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(product_id: i64, timestamp_ms: i64) -> ProductOrder {
        ProductOrder {
            product_id,
            timestamp_ms,
        }
    }

    #[test]
    fn half_open_windows_are_keyed_and_flushed_at_end_of_input() -> Result<()> {
        let rows = CountProductSalesWindowing::run([
            order(2, 0),
            order(1, 25),
            order(2, HOUR_MS - 1),
            order(1, HOUR_MS),
            order(2, HOUR_MS + 10),
            order(1, HOUR_MS + 11),
            order(1, 3 * HOUR_MS),
        ])?;
        let totals: Vec<_> = rows
            .iter()
            .map(|row| (row.product_id, row.start_time_ms, row.sales_quantity))
            .collect();
        assert_eq!(
            totals,
            [
                (2, 0, 2),
                (1, 0, 1),
                (2, HOUR_MS, 1),
                (1, HOUR_MS, 2),
                (1, 3 * HOUR_MS, 1),
            ]
        );
        Ok(())
    }

    #[test]
    fn a_watermark_closes_the_previous_hour_even_for_other_products() -> Result<()> {
        let rows = CountProductSalesWindowing::run([
            order(1, -1),
            order(2, 0),
            order(1, -2),
            order(2, 1),
        ])?;
        assert_eq!(
            rows,
            [
                ProductSales {
                    product_id: 1,
                    start_time_ms: -HOUR_MS,
                    sales_quantity: 1
                },
                ProductSales {
                    product_id: 2,
                    start_time_ms: 0,
                    sales_quantity: 2
                },
            ]
        );
        Ok(())
    }
}
