use super::OneInputStateTransformation;

/// Entry point for building an operator from a finite local input.
pub struct OperatorTransformation;

impl OperatorTransformation {
    pub fn bootstrap_with<I: IntoIterator>(input: I) -> OneInputStateTransformation<I> {
        OneInputStateTransformation::new(input)
    }
}
