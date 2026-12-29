use flink_datastream::*;
use rh_common_error::Result;

fn main() -> Result<()> {
    let env = ExecutionEnvironment::new();
    // Each sale emits the new running total for that fruit.
    let totals = env
        .from_collection([("apple", 2), ("pear", 1), ("apple", 3)])
        .key_by(|(fruit, _)| *fruit)
        .reduce(|(fruit, total), (_, units)| (fruit, total + units))
        .collect()?;

    for (fruit, units) in totals {
        println!("{fruit}: {units}");
    }
    Ok(())
}
