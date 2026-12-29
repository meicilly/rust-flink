use flink_table_common::{
    Column,
    FieldValue::*,
    LogicalType, RowData,
    RowKind::{self, *},
    Schema,
};
use flink_table_runtime::ChangelogSinkMaterializer;
use rh_common_error::Result;

fn row(kind: RowKind, k: i32, s: &str) -> RowData {
    RowData::with_kind(kind, vec![Int(k), VarChar(s.to_owned())])
}

#[test]
fn normalizes_first_upsert_and_final_retract() -> Result<()> {
    let mut op = ChangelogSinkMaterializer::new(vec![0])?;
    assert_eq!(
        op.process(&row(UpdateAfter, 2, "a"))?,
        Some(row(Insert, 2, "a"))
    );
    assert_eq!(
        op.process(&row(UpdateBefore, 2, "a"))?,
        Some(row(Delete, 2, "a"))
    );
    assert_eq!(op.process(&row(Delete, 2, "a"))?, None);
    assert_eq!(op.current(&[Int(2)])?, None);
    assert_eq!(op.process(&row(Insert, 2, "b"))?, Some(row(Insert, 2, "b")));
    assert_eq!(op.current(&[Int(2)])?, Some(row(Insert, 2, "b")));
    assert_eq!(op.process(&row(Delete, 2, "b"))?, Some(row(Delete, 2, "b")));
    assert!(op.current_view()?.is_empty());
    Ok(())
}

#[test]
fn late_before_or_delete_of_an_older_version_is_swallowed() -> Result<()> {
    let mut op = ChangelogSinkMaterializer::new(vec![0])?;
    op.process(&row(Insert, 1, "a"))?;
    assert_eq!(
        op.process(&row(UpdateAfter, 1, "b"))?,
        Some(row(UpdateAfter, 1, "b"))
    );
    assert_eq!(
        op.process(&row(Insert, 1, "c"))?,
        Some(row(UpdateAfter, 1, "c"))
    );
    assert_eq!(op.process(&row(UpdateBefore, 1, "a"))?, None);
    assert_eq!(op.process(&row(Delete, 1, "b"))?, None);
    assert_eq!(op.process(&row(UpdateBefore, 1, "absent"))?, None);
    assert_eq!(op.current_view()?, [row(Insert, 1, "c")]);
    assert_eq!(op.process(&row(Delete, 1, "c"))?, Some(row(Delete, 1, "c")));
    Ok(())
}

#[test]
fn restored_history_reveals_previous_version_after_tail_retraction() -> Result<()> {
    let mut op = ChangelogSinkMaterializer::new(vec![0])?;
    for value in ["a", "b", "c"] {
        op.process(&row(Insert, 1, value))?;
    }
    op.process(&row(Insert, -1, "z"))?;
    assert_eq!(op.process(&row(Delete, 1, "b"))?, None);
    let snapshot = op.snapshot()?;
    op.process(&row(Insert, 1, "d"))?;
    let mut restored = ChangelogSinkMaterializer::new(vec![0])?;
    restored.restore(snapshot)?;
    assert_eq!(
        restored.current_view()?,
        [row(Insert, -1, "z"), row(Insert, 1, "c")]
    );
    assert_eq!(
        restored.process(&row(UpdateBefore, 1, "c"))?,
        Some(row(UpdateAfter, 1, "a"))
    );
    assert_eq!(
        restored.process(&row(Delete, 1, "a"))?,
        Some(row(Delete, 1, "a"))
    );
    assert_eq!(restored.current_view()?, [row(Insert, -1, "z")]);
    Ok(())
}

#[test]
fn duplicates_retract_in_first_match_order() -> Result<()> {
    let mut op = ChangelogSinkMaterializer::new(vec![0])?;
    for value in ["same", "middle", "same"] {
        op.process(&row(Insert, 7, value))?;
    }
    assert_eq!(op.process(&row(Delete, 7, "same"))?, None);
    assert_eq!(
        op.process(&row(Delete, 7, "same"))?,
        Some(row(UpdateAfter, 7, "middle"))
    );
    assert_eq!(
        op.process(&row(Delete, 7, "middle"))?,
        Some(row(Delete, 7, "middle"))
    );
    Ok(())
}

#[test]
fn upstream_unique_key_matches_even_when_other_fields_change() -> Result<()> {
    let mut op = ChangelogSinkMaterializer::with_input_upsert_key(vec![1], vec![0])?;
    let event =
        |kind, id, s: &str| RowData::with_kind(kind, vec![BigInt(id), Int(1), VarChar(s.into())]);
    for (kind, id, s) in [(Insert, 1, "a"), (UpdateAfter, 1, "a2"), (Insert, 3, "b")] {
        assert_eq!(
            op.process(&event(kind, id, s))?,
            Some(event(if s == "a" { Insert } else { UpdateAfter }, id, s))
        );
    }
    assert_eq!(op.process(&event(Delete, 1, "a3"))?, None);
    assert_eq!(
        op.process(&event(Delete, 3, "b2"))?,
        Some(event(Delete, 3, "b2"))
    );
    assert!(op.current_view()?.is_empty());
    Ok(())
}

#[test]
fn schema_resolves_composite_keys_in_declared_order_and_rejects_null_keys() -> Result<()> {
    let schema = Schema::new(vec![
        Column::new("id", LogicalType::Int),
        Column::new("name", LogicalType::VarChar),
        Column::new("flag", LogicalType::Boolean),
    ])
    .with_primary_key(vec!["flag".into(), "id".into()]);
    let mut op = ChangelogSinkMaterializer::from_schema(&schema)?;
    let row = RowData::insert(vec![Int(9), Null, Boolean(true)]);
    op.process(&row)?;
    assert_eq!(op.current(&[Boolean(true), Int(9)])?, Some(row.clone()));
    assert_eq!(op.current(&[Boolean(false), Int(9)])?, None);
    assert!(op.current(&[Int(9)]).is_err());
    assert!(op
        .process(&RowData::insert(vec![Int(9), Null, Null]))
        .is_err());
    assert!(op.process(&RowData::insert(vec![Int(9)])).is_err());
    assert_eq!(op.current_view()?, [row]);
    assert!(ChangelogSinkMaterializer::new(vec![]).is_err());
    assert!(ChangelogSinkMaterializer::from_schema(
        &schema.with_primary_key(vec!["missing".into()])
    )
    .is_err());
    Ok(())
}

#[test]
fn non_tail_upsert_is_visible_across_checkpoint_without_reordering_history() -> Result<()> {
    let mut op = ChangelogSinkMaterializer::with_input_upsert_key(vec![0], vec![1])?;
    let event = |kind, id, n| RowData::with_kind(kind, vec![Int(4), Int(id), Int(n)]);
    op.process(&event(Insert, 1, 10))?;
    op.process(&event(Insert, 2, 20))?;
    assert_eq!(
        op.process(&event(UpdateAfter, 1, 11))?,
        Some(event(UpdateAfter, 1, 11))
    );
    let mut restored = ChangelogSinkMaterializer::with_input_upsert_key(vec![0], vec![1])?;
    restored.restore(op.snapshot()?)?;
    assert_eq!(restored.current_view()?, [event(Insert, 1, 11)]);
    assert_eq!(
        restored.process(&event(Delete, 2, 20))?,
        Some(event(UpdateAfter, 1, 11))
    );
    assert_eq!(
        restored.process(&event(Delete, 1, 11))?,
        Some(event(Delete, 1, 11))
    );
    Ok(())
}

#[test]
fn view_preserves_float_payloads_while_retractions_use_canonical_equality() -> Result<()> {
    let mut op = ChangelogSinkMaterializer::new(vec![0])?;
    let nan = f64::from_bits(0xfff8000000000055);
    let event =
        |kind, zero, special| RowData::with_kind(kind, vec![Int(9), Float(zero), Double(special)]);
    op.process(&event(Insert, -0.0, nan))?;
    op.process(&row(Insert, 9, "newer"))?;
    let mut restored = ChangelogSinkMaterializer::new(vec![0])?;
    restored.restore(op.snapshot()?)?;
    let fallback = restored.process(&row(Delete, 9, "newer"))?.unwrap();
    assert_eq!(fallback.kind, UpdateAfter);
    let [_, Float(zero), Double(special)] = fallback.fields.as_slice() else {
        panic!("wrong payload")
    };
    assert_eq!(zero.to_bits(), (-0.0f32).to_bits());
    assert_eq!(special.to_bits(), nan.to_bits());
    assert_eq!(
        restored
            .process(&event(Delete, 0.0, f64::NAN))?
            .unwrap()
            .kind,
        Delete
    );
    assert!(restored.current_view()?.is_empty());
    Ok(())
}
