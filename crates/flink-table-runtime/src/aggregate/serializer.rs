//! The plan fixes the scalar accumulator layout. Floating point bits survive
//! unchanged. The backend snapshots the frequency maps separately.

use super::{invalid, Acc, Accumulator, AggregateCall, Total};
use flink_core::{BytesSerializer, LongSerializer, TypeSerializer};
use rh_common_error::Result;
use std::sync::Arc;

pub(crate) struct AccumulatorSerializer(pub Arc<[AggregateCall]>);

impl TypeSerializer<Accumulator> for AccumulatorSerializer {
    fn serialize(&self, value: &Accumulator, out: &mut Vec<u8>) -> Result<()> {
        LongSerializer.serialize(&value.rows, out)?;
        for acc in &value.values {
            match acc {
                Acc::CountStar => (),
                Acc::Count(n) => LongSerializer.serialize(n, out)?,
                Acc::Sum { non_null, total } => {
                    LongSerializer.serialize(non_null, out)?;
                    match total {
                        Total::Empty => (),
                        Total::Integer(n) => {
                            out.push(1);
                            LongSerializer.serialize(n, out)?;
                        }
                        Total::Real(n) => {
                            out.push(2);
                            out.extend(n.to_be_bytes());
                        }
                    }
                }
                Acc::Extremum { non_null, best } => {
                    LongSerializer.serialize(non_null, out)?;
                    if let Some(value) = best {
                        BytesSerializer.serialize(value, out)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn deserialize(&self, input: &mut &[u8]) -> Result<Accumulator> {
        let mut acc = Accumulator::new(&self.0);
        acc.rows = LongSerializer.deserialize(input)?;
        if acc.rows <= 0 {
            return Err(invalid("invalid aggregate row count"));
        }
        for value in &mut acc.values {
            match value {
                Acc::CountStar => (),
                Acc::Count(n) => *n = read_count(input, acc.rows)?,
                Acc::Sum { non_null, total } => {
                    *non_null = read_count(input, acc.rows)?;
                    if *non_null > 0 {
                        let (&tag, rest) = input
                            .split_first()
                            .ok_or_else(|| invalid("truncated SUM"))?;
                        *input = rest;
                        let n = LongSerializer.deserialize(input)?;
                        *total = match tag {
                            1 => Total::Integer(n),
                            2 => Total::Real(f64::from_bits(n as u64)),
                            _ => return Err(invalid("unknown SUM type")),
                        };
                    }
                }
                Acc::Extremum { non_null, best } => {
                    *non_null = read_count(input, acc.rows)?;
                    if *non_null > 0 {
                        *best = Some(BytesSerializer.deserialize(input)?);
                    }
                }
            }
        }
        Ok(acc)
    }
}

fn read_count(input: &mut &[u8], rows: i64) -> Result<i64> {
    let n = LongSerializer.deserialize(input)?;
    if !(0..=rows).contains(&n) {
        return Err(invalid("invalid non-null count"));
    }
    Ok(n)
}
