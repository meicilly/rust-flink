use flink_datastream::Result;
use flink_examples::{Join, Order, Shipment};

fn main() -> Result<()> {
    let orders = [(1, 4), (2, 7), (1, 9), (3, 5)].map(|(order_id, product_id)| Order {
        order_id,
        product_id,
    });
    let shipments = [(2, 200), (1, 100), (4, 400)].map(|(order_id, shipment_id)| Shipment {
        order_id,
        shipment_id,
    });

    println!("order_id,product_id,shipment_id");
    for row in Join::run(orders, shipments)? {
        println!("{},{},{}", row.order_id, row.product_id, row.shipment_id);
    }
    Ok(())
}
