//! Normalize time comparisons to an inclusive interval on left - right.

use super::Inputs;
use crate::{invalid, BinaryOp as B, Expr, IntervalBounds, TimeAttribute};
use rh_common_error::Result;

struct Term<'a> {
    field: &'a str,
    offset: i128,
    shifted: bool,
}

impl<'a> Term<'a> {
    fn parse(expr: &'a Expr) -> Option<Self> {
        let shift = expr.time_shift();
        let (base, offset) = shift.unwrap_or((expr, 0));
        let Expr::Column(field) = base else {
            return None;
        };
        Some(Self {
            field: &field.name,
            offset,
            shifted: shift.is_some(),
        })
    }
}

#[derive(Default)]
pub(super) struct Window {
    pair: Option<(String, String, TimeAttribute)>,
    lower: Option<i64>,
    upper: Option<i64>,
}

impl Window {
    pub(super) fn extract(&mut self, expr: &Expr, inputs: &Inputs<'_>) -> Result<bool> {
        let Expr::Binary { left, op, right } = expr else {
            return Ok(false);
        };
        if !matches!(op, B::Eq | B::Lt | B::LtEq | B::Gt | B::GtEq) {
            return Ok(false);
        }
        let (Some(a), Some(b)) = (Term::parse(left), Term::parse(right)) else {
            return Ok(false);
        };
        let explicit = a.shifted || b.shifted;
        if !explicit && !inputs.times.contains_key(a.field) && !inputs.times.contains_key(b.field) {
            return Ok(false);
        }
        let reversed = inputs.right.index_of(a.field).is_some();
        let (l, r) = if reversed { (b, a) } else { (a, b) };
        let (Some(i), Some(j)) = (
            inputs.left.index_of(l.field),
            inputs.right.index_of(r.field),
        ) else {
            if explicit {
                return Err(invalid(
                    "Interval join must compare time columns from opposite inputs",
                ));
            }
            return Ok(false);
        };
        let (Some(&kind), Some(&other)) = (inputs.times.get(l.field), inputs.times.get(r.field))
        else {
            return Err(invalid(format!("Interval join requires time attributes (WATERMARK or PROCTIME) on both inputs: {}, {}", l.field, r.field)));
        };
        if kind != other || inputs.left.columns[i].data_type != inputs.right.columns[j].data_type {
            return Err(invalid(
                "Interval join requires matching time attributes and TIMESTAMP types",
            ));
        }
        if let Some((left, right, _)) = &self.pair {
            if left != l.field || right != r.field {
                return Err(invalid(
                    "Interval join bounds must reference the same pair of time columns",
                ));
            }
        } else {
            self.pair = Some((l.field.to_owned(), r.field.to_owned(), kind));
        }

        // Keep the intermediate offset wide enough for subtracting two i64
        // intervals and the one-millisecond correction for strict comparisons.
        let offset = r.offset - l.offset;
        let strict = i128::from(matches!(op, B::Lt | B::Gt));
        let checked =
            |n| i64::try_from(n).map_err(|_| invalid("Interval join bound overflows milliseconds"));
        let lower = matches!(op, B::Gt | B::GtEq) != reversed;
        if lower || *op == B::Eq {
            let bound = checked(offset + strict)?;
            self.lower = Some(self.lower.map_or(bound, |previous| previous.max(bound)));
        }
        if !lower || *op == B::Eq {
            let bound = checked(offset - strict)?;
            self.upper = Some(self.upper.map_or(bound, |previous| previous.min(bound)));
        }
        Ok(true)
    }

    pub(super) fn finish(self) -> Result<Option<IntervalBounds>> {
        let Some((left_time, right_time, time_attribute)) = self.pair else {
            return Ok(None);
        };
        let (Some(lower_bound_ms), Some(upper_bound_ms)) = (self.lower, self.upper) else {
            return Err(invalid(
                "Interval join requires both lower and upper bounds",
            ));
        };
        if lower_bound_ms > upper_bound_ms {
            return Err(invalid(format!(
                "Interval join lower bound {lower_bound_ms} exceeds upper bound {upper_bound_ms}"
            )));
        }
        Ok(Some(IntervalBounds {
            time_attribute,
            left_time,
            right_time,
            lower_bound_ms,
            upper_bound_ms,
        }))
    }
}
