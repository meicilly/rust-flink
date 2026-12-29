use super::*;
use flink_core::{
    AggregateFunction, AggregatingStateDescriptor, IntSerializer, ListStateDescriptor,
    LongSerializer, MapStateDescriptor, ReducingStateDescriptor, StringSerializer,
    ValueStateDescriptor,
};
use rh_common_error::Result;
use std::sync::Arc;

#[test]
fn key_and_namespace_use_serializer_boundaries_and_magic() -> Result<()> {
    let wire = KvStateSerializer::serialize_key_and_namespace(
        &42,
        &IntSerializer,
        &"ns".to_owned(),
        &StringSerializer,
    )?;
    assert_eq!(wire, [0, 0, 0, 42, 42, 3, b'n', b's']);
    assert_eq!(
        KvStateSerializer::deserialize_key_and_namespace(&wire, &IntSerializer, &StringSerializer)?,
        (42, "ns".to_owned())
    );
    for bad in [
        &wire[..4],
        &wire[..7],
        &[0, 0, 0, 42, 0, 1][..],
        &[0, 0, 0, 42, 42, 1, 0],
    ] {
        assert!(KvStateSerializer::deserialize_key_and_namespace(
            bad,
            &IntSerializer,
            &StringSerializer
        )
        .is_err());
    }
    Ok(())
}

#[test]
fn void_namespace_defaults_to_empty_and_supports_java_padding() -> Result<()> {
    let empty = KvStateSerializer::serialize_key(&42, &IntSerializer)?;
    assert_eq!(empty, [0, 0, 0, 42, 42]);
    let padded = KvStateSerializer::serialize_key_and_namespace(
        &42,
        &IntSerializer,
        &VoidNamespace,
        &VoidNamespaceSerializer::JAVA,
    )?;
    assert_eq!(padded, [0, 0, 0, 42, 42, 0]);
    for (serializer, wire, bad) in [
        (VoidNamespaceSerializer::EMPTY, &empty, &padded),
        (VoidNamespaceSerializer::JAVA, &padded, &empty),
    ] {
        assert_eq!(
            KvStateSerializer::deserialize_key_and_namespace(wire, &IntSerializer, &serializer)?,
            (42, VoidNamespace)
        );
        assert!(
            KvStateSerializer::deserialize_key_and_namespace(bad, &IntSerializer, &serializer)
                .is_err()
        );
    }
    Ok(())
}

#[test]
fn value_and_reducing_state_consume_exactly_one_value() -> Result<()> {
    let encoded = KvStateSerializer::serialize_value(&-2, &LongSerializer)?;
    assert_eq!(encoded, (-2i64).to_be_bytes());
    let value = ValueStateDescriptor::new("value", Arc::new(LongSerializer));
    let reduced = ReducingStateDescriptor::new(
        "reduced",
        Arc::new(LongSerializer),
        Arc::new(|_, _| panic!("already reduced")),
    );
    assert_eq!(value.create_state(&encoded)?.value(), &-2);
    assert_eq!(reduced.create_state(&encoded)?.get(), &-2);
    assert!(value.create_state(&encoded[..7]).is_err());
    assert!(reduced.create_state(&[0; 9]).is_err());
    Ok(())
}

#[test]
fn lists_consume_a_single_separator_after_each_serialized_element() -> Result<()> {
    let list = ListStateDescriptor::new("list", Arc::new(StringSerializer));
    let items = [",x".to_owned(), "y".to_owned()];
    let encoded = KvStateSerializer::serialize_list(&items, &StringSerializer)?;
    assert_eq!(encoded, [3, b',', b'x', b',', 2, b'y']);
    assert_eq!(list.create_state(&encoded)?.get(), items);
    assert!(list.create_state(&[])?.get().is_empty());
    assert!(list.create_state(&encoded[..5]).is_err());
    assert_eq!(
        list.create_state(&[2, b'a', 99, 2, b'b', 0])?.get(),
        ["a", "b"]
    );
    Ok(())
}

#[test]
fn map_entries_have_null_flags_no_count_and_last_write_wins() -> Result<()> {
    let map = MapStateDescriptor::new("map", Arc::new(IntSerializer), Arc::new(StringSerializer));
    let entries = [(1, Some("v".to_owned())), (2, None)];
    let mut bytes = KvStateSerializer::serialize_map(
        entries.iter().map(|(k, v)| (k, v)),
        &IntSerializer,
        &StringSerializer,
    )?;
    assert_eq!(bytes, [0, 0, 0, 1, 0, 2, b'v', 0, 0, 0, 2, 1]);
    let view = map.create_state(&bytes)?;
    assert_eq!(view.get(&1).map(String::as_str), Some("v"));
    assert!(view.contains(&2));
    assert_eq!(view.get(&2), None);
    assert!(!view.contains(&3));
    assert_eq!(view.entries().count(), 2);
    assert_eq!(view.keys().count(), 2);
    assert_eq!(view.values().flatten().count(), 1);
    assert!(map.create_state(&[])?.is_empty());
    assert!(map.create_state(&bytes[..4]).is_err());
    assert!(map.create_state(&bytes[..5]).is_err());
    bytes.extend_from_slice(&[0, 0, 0, 1, 1]);
    assert_eq!(map.create_state(&bytes)?.get(&1), None);
    Ok(())
}

struct FormatSum;

impl AggregateFunction<i32, i64, String> for FormatSum {
    fn create_accumulator(&self) -> i64 {
        0
    }

    fn add(&self, value: i32, acc: i64) -> Result<i64> {
        Ok(acc + i64::from(value))
    }

    fn get_result(&self, acc: i64) -> Result<String> {
        Ok(format!("sum={acc}"))
    }

    fn merge(&self, left: i64, right: i64) -> Result<i64> {
        Ok(left + right)
    }
}

#[test]
fn aggregation_deserializes_the_accumulator_then_computes_the_result() -> Result<()> {
    let descriptor =
        AggregatingStateDescriptor::new("agg", Arc::new(LongSerializer), Arc::new(FormatSum));
    let view = descriptor.create_state(&123i64.to_be_bytes())?;
    assert_eq!(view.get(), "sum=123");
    assert!(descriptor.create_state(&[0; 4]).is_err());
    Ok(())
}
