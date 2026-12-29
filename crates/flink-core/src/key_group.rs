//! Integer semantics of Flink 2.0 MathUtils and KeyGroupRangeAssignment.
use rh_common_error::{ErrorCode, Result, RhError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct KeyGroupRange {
    start: i32,
    end: i32,
}

impl KeyGroupRange {
    pub const EMPTY: Self = Self { start: 0, end: -1 };

    pub fn new(start: i32, end: i32) -> Result<Self> {
        if start < 0 || end < start || end - start == i32::MAX {
            return Err(RhError::new(
                ErrorCode::Config,
                "invalid inclusive key-group range",
            ));
        }
        Ok(Self { start, end })
    }

    pub fn of(start: i32, end: i32) -> Result<Self> {
        if start > end {
            Ok(Self::EMPTY)
        } else {
            Self::new(start, end)
        }
    }

    pub fn key_group_id(&self, index: i32) -> Option<i32> {
        (0..self.number_of_key_groups())
            .contains(&index)
            .then(|| self.start + index)
    }

    pub fn start(&self) -> i32 {
        self.start
    }
    pub fn end(&self) -> i32 {
        self.end
    }
    pub fn number_of_key_groups(&self) -> i32 {
        self.end - self.start + 1
    }
    pub fn is_empty(&self) -> bool {
        self.end < self.start
    }
    pub fn contains(&self, group: i32) -> bool {
        self.iter().contains(&group)
    }
    pub fn iter(&self) -> std::ops::RangeInclusive<i32> {
        self.start..=self.end
    }

    pub fn intersection(&self, other: Self) -> Self {
        let start = self.start.max(other.start);
        let end = self.end.min(other.end);
        if start > end {
            Self::EMPTY
        } else {
            Self { start, end }
        }
    }
}

/// Implement this for application keys using the corresponding Java hashCode.
pub trait JavaHashCode {
    fn java_hash_code(&self) -> i32;
}
impl JavaHashCode for i32 {
    fn java_hash_code(&self) -> i32 {
        *self
    }
}
impl JavaHashCode for i64 {
    fn java_hash_code(&self) -> i32 {
        (*self ^ (*self >> 32)) as i32
    }
}
impl JavaHashCode for str {
    fn java_hash_code(&self) -> i32 {
        self.encode_utf16()
            .fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(c.into()))
    }
}
impl JavaHashCode for String {
    fn java_hash_code(&self) -> i32 {
        self.as_str().java_hash_code()
    }
}

pub fn murmur_hash(code: i32) -> i32 {
    // Unsigned shifts implement Java's >>>. All arithmetic wraps at 32 bits.
    let mut x = (code as u32)
        .wrapping_mul(0xcc9e2d51)
        .rotate_left(15)
        .wrapping_mul(0x1b873593)
        .rotate_left(13)
        .wrapping_mul(5)
        .wrapping_add(0xe6546b64);
    x ^= 4;
    x = (x ^ (x >> 16)).wrapping_mul(0x85ebca6b);
    x = (x ^ (x >> 13)).wrapping_mul(0xc2b2ae35);
    ((x ^ (x >> 16)) as i32).checked_abs().unwrap_or(0)
}

pub struct KeyGroupRangeAssignment;

impl KeyGroupRangeAssignment {
    pub const DEFAULT_LOWER_BOUND_MAX_PARALLELISM: i32 = 1 << 7;
    pub const UPPER_BOUND_MAX_PARALLELISM: i32 = 1 << 15;

    pub fn check_parallelism_preconditions(p: i32) -> Result<()> {
        if !(1..=Self::UPPER_BOUND_MAX_PARALLELISM).contains(&p) {
            return Err(RhError::new(
                ErrorCode::Config,
                format!("parallelism out of bounds: {p}"),
            ));
        }
        Ok(())
    }

    fn check_layout(max: i32, p: i32) -> Result<()> {
        Self::check_parallelism_preconditions(max)?;
        if !(1..=max).contains(&p) {
            return Err(RhError::new(
                ErrorCode::Config,
                "parallelism must be in 1..=max_parallelism",
            ));
        }
        Ok(())
    }

    pub fn compute_key_group_for_key_hash(hash: i32, max: i32) -> Result<i32> {
        Self::check_parallelism_preconditions(max)?;
        Ok(murmur_hash(hash) % max)
    }

    pub fn assign_to_key_group<K: JavaHashCode + ?Sized>(key: &K, max: i32) -> Result<i32> {
        Self::compute_key_group_for_key_hash(key.java_hash_code(), max)
    }

    pub fn assign_key_to_parallel_operator<K: JavaHashCode + ?Sized>(
        key: &K,
        max: i32,
        p: i32,
    ) -> Result<i32> {
        Self::compute_operator_index_for_key_group(max, p, Self::assign_to_key_group(key, max)?)
    }

    pub fn compute_key_group_range_for_operator_index(
        max: i32,
        p: i32,
        index: i32,
    ) -> Result<KeyGroupRange> {
        Self::check_layout(max, p)?;
        if !(0..p).contains(&index) {
            return Err(RhError::new(
                ErrorCode::Config,
                "operator index out of bounds",
            ));
        }
        KeyGroupRange::new((index * max + p - 1) / p, ((index + 1) * max - 1) / p)
    }

    pub fn compute_operator_index_for_key_group(max: i32, p: i32, group: i32) -> Result<i32> {
        Self::check_layout(max, p)?;
        if !(0..max).contains(&group) {
            return Err(RhError::new(ErrorCode::Config, "key group out of bounds"));
        }
        Ok(group * p / max)
    }

    pub fn compute_default_max_parallelism(p: i32) -> Result<i32> {
        Self::check_parallelism_preconditions(p)?;
        Ok(((p + p / 2) as u32).next_power_of_two().clamp(
            Self::DEFAULT_LOWER_BOUND_MAX_PARALLELISM as u32,
            Self::UPPER_BOUND_MAX_PARALLELISM as u32,
        ) as i32)
    }
}

#[cfg(test)]
mod tests {
    use super::{KeyGroupRangeAssignment as A, *};

    #[test]
    fn java_reference_vectors() -> Result<()> {
        // Generated with release-2.0.0 cc017da9, maxParallelism=128, parallelism=3.
        for (key, hash, group, owner) in [
            (0, 593689054, 94, 2),
            (1, 68075478, 86, 2),
            (-1, 1982413648, 80, 1),
            (42, 1134849565, 29, 0),
            (-42, 189366624, 96, 2),
            // The pre-normalization bitMix values are Integer.MIN_VALUE and 0.
            (-2089875627, 0, 0, 0),
            (-1035494534, 0, 0, 0),
            (i32::MIN, 1718298732, 108, 2),
            (i32::MAX, 1653689534, 62, 1),
            (123456789, 1088346449, 81, 1),
            (894819214, 1933920042, 42, 0),
        ] {
            assert_eq!(murmur_hash(key), hash);
            assert_eq!(A::assign_to_key_group(&key, 128)?, group);
            assert_eq!(A::assign_key_to_parallel_operator(&key, 128, 3)?, owner);
        }
        assert_eq!(A::assign_to_key_group("Flink🌊", 128)?, 42);
        for (i, (start, end)) in [(0, 42), (43, 85), (86, 127)].into_iter().enumerate() {
            assert_eq!(
                A::compute_key_group_range_for_operator_index(128, 3, i as i32)?,
                KeyGroupRange::new(start, end)?
            );
        }
        Ok(())
    }

    #[test]
    fn layout_covers_each_group_exactly_once() -> Result<()> {
        for (max, p) in [
            (1, 1),
            (10, 3),
            (128, 127),
            (32768, 1),
            (32768, 21845),
            (32768, 32768),
        ] {
            let mut next = 0;
            for index in 0..p {
                let range = A::compute_key_group_range_for_operator_index(max, p, index)?;
                assert_eq!(range.start(), next);
                for group in range.iter() {
                    assert_eq!(
                        A::compute_operator_index_for_key_group(max, p, group)?,
                        index
                    );
                    next += 1;
                }
            }
            assert_eq!(next, max);
        }
        Ok(())
    }

    #[test]
    fn parallelism_bounds_and_intersections() -> Result<()> {
        for (p, expected) in [
            (1, 128),
            (85, 128),
            (86, 256),
            (171, 256),
            (172, 512),
            (21846, 32768),
            (32768, 32768),
        ] {
            assert_eq!(A::compute_default_max_parallelism(p)?, expected);
        }
        for invalid in [-1, 0, 32769, i32::MAX] {
            assert!(A::compute_default_max_parallelism(invalid).is_err());
            assert!(A::compute_key_group_for_key_hash(1, invalid).is_err());
        }
        assert!(A::compute_key_group_range_for_operator_index(4, 5, 0).is_err());
        assert!(A::compute_key_group_range_for_operator_index(4, 2, 2).is_err());
        assert!(A::compute_operator_index_for_key_group(4, 2, 4).is_err());
        assert!(KeyGroupRange::new(0, i32::MAX).is_err());
        assert_eq!(KeyGroupRange::of(0, -1)?, KeyGroupRange::EMPTY);
        let a = KeyGroupRange::new(0, 4)?;
        assert_eq!(a.key_group_id(4), Some(4));
        assert_eq!(a.key_group_id(5), None);
        assert_eq!(
            a.intersection(KeyGroupRange::new(4, 7)?),
            KeyGroupRange::new(4, 4)?
        );
        assert!(a.intersection(KeyGroupRange::new(5, 7)?).is_empty());
        Ok(())
    }
}
