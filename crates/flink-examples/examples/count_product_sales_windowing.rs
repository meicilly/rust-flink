use flink_datastream::Result;
use flink_examples::{CountProductSalesWindowing, ProductOrder};

fn main() -> Result<()> {
    let orders = [
        (3, 0),
        (2, 500),
        (3, 3_599_999),
        (3, 3_600_000),
        (2, 4_200_000),
    ]
    .map(|(product_id, timestamp_ms)| ProductOrder {
        product_id,
        timestamp_ms,
    });

    println!("product_id,start_time_ms,sales_quantity");
    for row in CountProductSalesWindowing::run(orders)? {
        println!(
            "{},{},{}",
            row.product_id, row.start_time_ms, row.sales_quantity
        );
    }
    Ok(())
}
