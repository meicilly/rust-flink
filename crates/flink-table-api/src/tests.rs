use super::*;
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use FieldValue::{BigInt, Boolean, Double, Int, Null, VarChar};

// The in-memory catalog completes in one poll, without a runtime dependency.
fn run(future: impl Future<Output = Result<()>>) -> Result<()> {
    match std::pin::pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("local catalog unexpectedly suspended"),
    }
}

fn schema() -> Schema {
    Schema::new(vec![
        Column::new("team", LogicalType::VarChar).not_null(),
        Column::new("points", LogicalType::Int),
    ])
}

fn score(team: &str, points: FieldValue) -> RowData {
    RowData::insert(vec![VarChar(team.into()), points])
}

fn definition() -> CatalogTable {
    CatalogTable::new(schema(), Default::default())
}

#[test]
fn catalog_crud_and_conflicts() -> Result<()> {
    run(async {
        let cat = InMemoryCatalog::new("local");
        assert_eq!(cat.name(), "local");
        assert_eq!(cat.default_database(), DEFAULT_DATABASE);
        assert_eq!(cat.list_databases().await?, [DEFAULT_DATABASE]);
        cat.create_database("db", false).await?;
        assert!(cat
            .create_database("db", false)
            .await
            .unwrap_err()
            .message
            .contains("already exists"));
        cat.create_database("db", true).await?;
        assert!(cat
            .create_table("gone", "t", definition(), false)
            .await
            .is_err());
        cat.create_table("db", "t", definition(), false).await?;
        let mut other = definition();
        other.comment = Some("ignored".into());
        assert!(cat
            .create_table("db", "t", other.clone(), false)
            .await
            .is_err());
        cat.create_table("db", "t", other, true).await?;
        assert_eq!(cat.get_table("db", "t").await?, Some(definition()));
        assert_eq!(cat.list_tables("db").await?, ["t"]);
        assert!(cat.drop_database("db", false).await.is_err());
        cat.drop_table("db", "t", false).await?;
        assert_eq!(cat.get_table("db", "t").await?, None);
        assert!(cat
            .drop_table("db", "t", false)
            .await
            .unwrap_err()
            .message
            .contains("does not exist"));
        cat.drop_table("db", "t", true).await?;
        cat.drop_database("db", false).await?;
        assert!(cat.list_tables("db").await.is_err());
        assert!(cat.drop_database("db", false).await.is_err());
        cat.drop_database("db", true).await?;
        cat.drop_table("db", "t", true).await?;
        cat.create_table(DEFAULT_DATABASE, "used", definition(), false)
            .await?;
        assert!(cat.drop_database(DEFAULT_DATABASE, false).await.is_err());
        cat.drop_database_with_cascade(DEFAULT_DATABASE, false, true)
            .await?;
        assert!(cat.list_databases().await?.is_empty());
        cat.create_database(DEFAULT_DATABASE, false).await?;
        assert!(cat.list_tables(DEFAULT_DATABASE).await?.is_empty());
        Ok(())
    })
}

#[test]
fn scalar_types_aliases_comparisons_and_errors() -> Result<()> {
    let eval = |e: Expression| e.eval(&score("A", Int(5)), &schema());
    assert_eq!(
        eval(col("points").add(lit(2)).sub(1).mul(3_i64).alias("x"))?,
        BigInt(18)
    );
    assert_eq!(eval(col("points").div(2.0))?, Double(2.5));
    assert_eq!(eval(lit(5).div(2))?, Int(2));
    assert_eq!(eval(lit(1.5).add(3_i64))?, Double(4.5));
    for p in [
        col("team").eq("A"),
        col("team").neq("B".to_string()),
        col("points").lt(6),
        col("points").lte(5_i64),
        col("points").gt(4.5),
        col("points").gte(5),
        lit(9_007_199_254_740_993_i64).gt(9_007_199_254_740_992_i64),
    ] {
        assert_eq!(eval(p)?, Boolean(true));
    }
    for bad in [
        col("unknown"),
        col("team").add(1),
        lit(false).gt(1),
        lit(i32::MAX).add(1),
        lit(i64::MIN).div(-1_i64),
        col("points").div(0),
        lit(1.0).div(-0.0),
        col("points").sum(),
    ] {
        assert!(eval(bad).is_err());
    }
    Ok(())
}

#[test]
fn sql_three_valued_logic() -> Result<()> {
    let eval = |e: Expression| e.eval(&score("A", Null), &schema());
    let (t, f, n) = (Boolean(true), Boolean(false), Null);
    let values = [t.clone(), f.clone(), n.clone()];
    let and = [[&t, &f, &n], [&f, &f, &f], [&n, &f, &n]];
    let or = [[&t, &t, &t], [&t, &f, &n], [&t, &n, &n]];
    for (i, l) in values.iter().enumerate() {
        for (j, r) in values.iter().enumerate() {
            assert_eq!(&eval(lit(l.clone()).and(r.clone()))?, and[i][j]);
            assert_eq!(&eval(lit(l.clone()).or(r.clone()))?, or[i][j]);
        }
    }
    assert_eq!(eval(lit(false).not())?, t);
    assert_eq!(eval(null_lit().not())?, n);
    assert_eq!(eval(col("points").eq(null_lit()))?, n);
    assert_eq!(eval(col("points").mul(2))?, n);
    assert_eq!(eval(col("points").is_null())?, t);
    assert_eq!(eval(col("points").is_not_null())?, f);
    assert_eq!(eval(lit(false).and(lit(1).div(0).eq(0)))?, f);
    Ok(())
}

#[test]
fn chained_projection_filter_group_and_schema() -> Result<()> {
    let input = Table::from_values(
        schema(),
        vec![
            score("B", Int(5)),
            score("A", Int(8)),
            score("A", Null),
            score("B", Int(2)),
            score("A", Int(-1)),
        ],
    )?;
    let grouped = input
        .filter(col("points").gt(0))?
        .select([
            col("team").alias("side"),
            col("points").mul(2_i64).alias("p"),
        ])?
        .group_by([col("side")])
        .aggregate([
            col("p").sum().alias("sum"),
            col("p").count().alias("n"),
            col("p").min().alias("min"),
            col("p").max().alias("max"),
            col("p").avg().alias("avg"),
        ])?;
    assert_eq!(
        grouped.schema(),
        &Schema::new(vec![
            Column::new("side", LogicalType::VarChar).not_null(),
            Column::new("sum", LogicalType::BigInt),
            Column::new("n", LogicalType::BigInt).not_null(),
            Column::new("min", LogicalType::BigInt),
            Column::new("max", LogicalType::BigInt),
            Column::new("avg", LogicalType::BigInt),
        ])
    );
    let result = grouped.execute();
    assert_eq!(result.row_count(), 2);
    assert_eq!(result.status(), ExecutionStatus::Finished);
    assert_eq!(
        result.rows()[0].fields,
        [
            VarChar("B".into()),
            BigInt(14),
            BigInt(2),
            BigInt(4),
            BigInt(10),
            BigInt(7)
        ]
    );
    assert_eq!(
        result.rows()[1].fields,
        [
            VarChar("A".into()),
            BigInt(16),
            BigInt(1),
            BigInt(16),
            BigInt(16),
            BigInt(16)
        ]
    );
    assert_eq!(grouped.limit(1).execute().collect(), &result.rows()[..1]);
    assert!(result.to_string().contains("| +I | B | 14 |"));
    Ok(())
}

#[test]
fn nullable_and_empty_aggregates_and_changelog() -> Result<()> {
    let aggregations = || {
        [
            col("points").sum(),
            col("points").count(),
            col("points").min(),
            col("points").max(),
            col("points").avg(),
            lit(1).count(),
        ]
    };
    let empty = Table::from_values(schema(), vec![])?;
    assert_eq!(
        empty.select(aggregations())?.execute().rows()[0].fields,
        [Null, BigInt(0), Null, Null, Null, BigInt(0)]
    );
    assert_eq!(
        empty
            .group_by([col("team")])
            .aggregate(aggregations())?
            .execute()
            .row_count(),
        0
    );
    let input = Table::from_values(
        schema(),
        vec![
            score("A", Null),
            score("A", Int(3)),
            score("A", Int(4)),
            score("A", Int(7)),
            RowData::with_kind(RowKind::Delete, score("A", Int(7)).fields),
        ],
    )?;
    assert_eq!(
        input.select(aggregations())?.execute().rows()[0].fields,
        [Int(7), BigInt(2), Int(3), Int(4), Int(3), BigInt(3)]
    );
    assert_eq!(
        input.select([col("team")])?.execute().rows()[4].kind,
        RowKind::Delete
    );
    assert_eq!(
        input
            .select([col("points").mul(1.0).avg()])?
            .execute()
            .rows()[0]
            .fields,
        [Double(3.5)]
    );
    Ok(())
}

#[test]
fn invalid_rows_and_empty_table_plans_are_rejected() -> Result<()> {
    assert!(Table::from_values(schema(), vec![score("A", BigInt(3))]).is_err());
    assert!(Table::from_values(schema(), vec![RowData::insert(vec![])]).is_err());
    assert!(Table::from_values(schema(), vec![RowData::insert(vec![Null, Int(3)])]).is_err());
    let empty = Table::from_values(schema(), vec![])?;
    assert!(empty.filter(col("points")).is_err());
    assert!(empty.select([col("unknown")]).is_err());
    assert!(empty.select([col("team"), col("team")]).is_err());
    assert!(empty.select([col("team").avg()]).is_err());
    assert!(empty.select([col("points").sum().sum()]).is_err());
    Ok(())
}

#[test]
fn catalog_switch_views_and_table_insert() -> Result<()> {
    run(async {
        let env = TableEnvironment::new();
        let cat = Arc::new(InMemoryCatalog::with_default_database("extra", "base"));
        cat.create_database("db", false).await?;
        env.register_catalog(cat.clone())?;
        assert!(env.register_catalog(cat).is_err());
        env.use_catalog("extra")?;
        assert_eq!(env.current_database(), "base");
        env.use_database("db").await?;
        assert!(env.use_database("missing").await.is_err());
        env.create_table("scores", definition()).await?;
        let table = env.from_values(schema(), vec![score("A", Int(1))])?;
        assert_eq!(
            table.execute_insert("db.scores").await?.rows()[0].fields,
            [BigInt(1)]
        );
        env.create_temporary_view("scores", table.limit(0))?;
        assert!(env.create_temporary_view("scores", &table).is_err());
        assert_eq!(env.from_table("scores").await?.execute().row_count(), 0);
        assert!(table.execute_insert("scores").await.is_err());
        env.drop_temporary_view("scores")?;
        env.use_catalog(DEFAULT_CATALOG)?;
        assert_eq!(env.current_database(), DEFAULT_DATABASE);
        assert_eq!(
            env.from_table("extra.db.scores").await?.execute(),
            table.execute()
        );
        assert!(env.from_table("scores").await.is_err());
        assert!(env.from_table("extra..scores").await.is_err());
        env.drop_table("extra.db.scores").await?;
        assert!(env.drop_table("extra.db.scores").await.is_err());
        env.create_table("extra.db.scores", definition()).await?;
        assert_eq!(
            env.from_table("extra.db.scores")
                .await?
                .execute()
                .row_count(),
            0
        );
        Ok(())
    })
}

#[test]
fn statement_set_validates_all_targets_and_counts_per_sink() -> Result<()> {
    run(async {
        let env = TableEnvironment::new();
        env.create_table("a", definition()).await?;
        env.create_table("b", definition()).await?;
        let table = env.from_values(schema(), vec![score("A", Int(1)), score("B", Null)])?;
        let mut set = env.create_statement_set();
        set.add_insert("a", &table)?
            .add_insert("b", table.select([col("team")])?)?;
        assert!(set.execute().await.is_err());
        assert_eq!(env.from_table("a").await?.execute().row_count(), 0);
        set.add_insert("a", &table)?
            .add_insert("b", table.limit(1))?
            .add_insert("b", table.limit(1))?;
        let result = set.execute().await?;
        assert_eq!(
            result.schema().columns[0].name,
            "default_catalog.default_database.a"
        );
        assert_eq!(result.rows(), [RowData::insert(vec![BigInt(2), BigInt(2)])]);
        assert!(set.execute().await.is_err());
        assert_eq!(env.from_table("a").await?.execute(), table.execute());
        assert_eq!(
            env.from_table("b").await?.execute().collect(),
            vec![score("A", Int(1)); 2]
        );
        Ok(())
    })
}

#[test]
fn projection_preserves_renamed_constraints_and_changelog_kind() -> Result<()> {
    let ty = LogicalType::Timestamp { precision: 6 };
    let source = Schema::new(vec![
        Column::new("id", LogicalType::BigInt).not_null(),
        Column::new("at", ty.clone()),
    ])
    .with_primary_key(vec!["id".into()])
    .with_watermark_column("at");
    let table = Table::from_values(
        source,
        vec![RowData::with_kind(
            RowKind::UpdateAfter,
            vec![BigInt(1), FieldValue::Timestamp(55)],
        )],
    )?;
    let projected = table.select([col("at").alias("ts"), col("id").alias("key")])?;
    assert_eq!(
        projected.schema(),
        &Schema::new(vec![
            Column::new("ts", ty),
            Column::new("key", LogicalType::BigInt).not_null(),
        ])
        .with_primary_key(vec!["key".into()])
        .with_watermark_column("ts")
    );
    assert_eq!(projected.execute().rows()[0].kind, RowKind::UpdateAfter);
    let computed = projected.select([col("key").add(1).alias("other")])?;
    assert!(computed.schema().primary_key.is_empty());
    assert_eq!(computed.schema().watermark_column, None);
    Ok(())
}

#[test]
fn null_groups_and_signed_zeros_use_sql_grouping_semantics() -> Result<()> {
    let input = Table::from_values(
        Schema::new(vec![Column::new("key", LogicalType::Double)]),
        [Null, Double(-0.0), Double(0.0), Null]
            .into_iter()
            .map(|v| RowData::insert(vec![v]))
            .collect(),
    )?;
    let result = input
        .group_by([col("key")])
        .aggregate([
            lit(1).count(),
            col("key").count(),
            col("key").sum(),
            null_lit().avg(),
        ])?
        .execute();
    assert_eq!(result.row_count(), 2);
    assert_eq!(
        result.rows()[0].fields,
        [Null, BigInt(2), BigInt(0), Null, Null]
    );
    assert_eq!(
        result.rows()[1].fields,
        [Double(0.0), BigInt(2), BigInt(2), Double(0.0), Null]
    );
    Ok(())
}

#[test]
fn inserts_bind_paths_at_add_time_and_check_target_nullability() -> Result<()> {
    run(async {
        let env = TableEnvironment::new();
        let mut strict = definition();
        strict.schema.columns[1].nullable = false;
        env.create_table("strict", strict).await?;
        let null = env.from_values(schema(), vec![score("x", Null)])?;
        assert!(env.execute_insert("strict", null).await.is_err());
        let mut set = env.create_statement_set();
        set.add_insert(
            "strict",
            env.from_values(schema(), vec![score("x", Int(3))])?,
        )?;
        env.register_catalog(Arc::new(InMemoryCatalog::new("other")))?;
        env.use_catalog("other")?;
        env.create_table("strict", definition()).await?;
        set.execute().await?;
        assert_eq!(env.from_table("strict").await?.execute().row_count(), 0);
        let original = env
            .from_table("default_catalog.default_database.strict")
            .await?;
        assert_eq!(original.execute().collect(), [score("x", Int(3))]);
        Ok(())
    })
}
