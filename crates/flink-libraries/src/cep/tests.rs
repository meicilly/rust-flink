use super::*;
use rh_common_error::Result;
use std::time::Duration;

fn start() -> Pattern<char> {
    Pattern::begin("a").where_cond(|&c| c == 'a')
}

fn window() -> Pattern<char> {
    start()
        .followed_by("b")
        .where_cond(|&c| c == 'b')
        .within(Duration::from_millis(5))
}

#[test]
fn strict_next_drops_interrupted_paths_and_starts_at_every_event() -> Result<()> {
    let pattern = start().next("b").where_cond(|&c| c == 'b');
    let mut op = CepOperator::from_nfa(pattern.compile()?);
    for (ts, event) in "axbaa".chars().enumerate() {
        assert!(op.process_element(event, ts as i64).matches.is_empty());
    }
    let result = op.process_element('b', 5);
    assert_eq!(
        result.matches,
        [PatternMatch {
            events: [("a".into(), vec!['a']), ("b".into(), vec!['b'])].into(),
            start_timestamp_ms: 4,
            end_timestamp_ms: 5,
        }]
    );
    assert_eq!(op.active_paths(), 0);
    Ok(())
}

#[test]
fn relaxed_takes_only_first_candidate_and_any_forks_on_each() -> Result<()> {
    for any in [false, true] {
        let pattern = if any {
            start().followed_by_any("mid")
        } else {
            start().followed_by("mid")
        }
        .where_cond(|c| c.is_ascii_digit())
        .followed_by("end")
        .where_cond(|&c| c == 'z');
        let mut op = CepOperator::new(pattern)?;
        for c in "ax1y2".chars() {
            assert!(op.process_element(c, 0).matches.is_empty());
        }
        let result = op.process_element('z', 1);
        let mids: String = result.matches.iter().map(|m| m.events["mid"][0]).collect();
        assert_eq!(mids, if any { "12" } else { "1" });
        assert_eq!(op.active_paths(), usize::from(any));
    }
    Ok(())
}

#[test]
fn inclusive_window_expires_once_on_watermark_or_later_event() -> Result<()> {
    let mut op = CepOperator::new(window())?;
    op.process_element('a', 10);
    op.process_element('a', 12);
    let result = op.process_element('b', 17);
    assert_eq!(result.matches.len(), 1);
    assert_eq!(result.matches[0].start_timestamp_ms, 12);
    assert_eq!(result.timed_out.len(), 1);
    assert_eq!(result.timed_out[0].partial_match.events["a"], ['a']);
    assert_eq!(result.timed_out[0].timeout_timestamp_ms, 15);
    op.process_element('a', 20);
    assert!(op.advance_watermark(25).is_empty());
    let expired = op.advance_watermark(100);
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].timeout_timestamp_ms, 25);
    assert_eq!(expired[0].partial_match.end_timestamp_ms, 20);
    assert_eq!(op.active_paths(), 0);
    assert!(op.advance_watermark(101).is_empty());
    assert!(op.process_element('b', 102).matches.is_empty());
    Ok(())
}

#[test]
fn timeout_is_measured_from_first_event_even_after_intermediate_take() -> Result<()> {
    let pattern = window().next("c").where_cond(|&c| c == 'c');
    let mut op = CepOperator::new(pattern)?;
    op.process_element('a', -4);
    op.process_element('b', 0);
    let result = op.process_element('c', 2);
    assert!(result.matches.is_empty());
    assert_eq!(result.timed_out[0].timeout_timestamp_ms, 1);
    assert_eq!(result.timed_out[0].partial_match.events["b"], ['b']);
    assert_eq!(op.active_paths(), 0);
    Ok(())
}

#[test]
fn and_or_are_left_associative_and_short_circuit() -> Result<()> {
    let pattern = Pattern::<i32>::begin("n")
        .where_cond(|&n| n != 0)
        .where_cond(|&n| 12 / n == 3)
        .or(|&n| n == 0 || n == -1)
        .where_cond(|&n| n >= 0);
    let mut op = CepOperator::new(pattern)?;
    for n in [-1, 0, 2, 4, 5] {
        assert_eq!(
            op.process_element(n, 0).matches.len(),
            usize::from(n == 0 || n == 4)
        );
    }
    Ok(())
}

#[test]
fn optional_times_skips_the_whole_group_or_takes_exactly_n() -> Result<()> {
    let pattern = start()
        .next("digits")
        .where_cond(|c| c.is_ascii_digit())
        .times(3)
        .optional()
        .next("z")
        .where_cond(|&c| c == 'z');
    let mut op = CepOperator::new(pattern)?;
    let results: Vec<_> = "aza1za1x2y3z"
        .chars()
        .flat_map(|c| op.process_element(c, 0).matches)
        .collect();
    assert_eq!(results.len(), 2);
    assert!(!results[0].events.contains_key("digits"));
    assert_eq!(results[1].events["digits"], ['1', '2', '3']);
    Ok(())
}

#[test]
fn optional_proceed_is_taken_only_once_and_trailing_optional_emits_immediately() -> Result<()> {
    let pattern = start()
        .followed_by("b")
        .where_cond(|&c| c == 'b')
        .optional()
        .followed_by("z")
        .where_cond(|&c| c == 'z')
        .next("end")
        .where_cond(|&c| c == '!')
        .optional();
    let mut op = CepOperator::new(pattern)?;
    for c in "axyb".chars() {
        op.process_element(c, 0);
    }
    let result = op.process_element('z', 0);
    assert_eq!(result.matches.len(), 2);
    assert_eq!(
        result
            .matches
            .iter()
            .filter(|m| m.events.contains_key("b"))
            .count(),
        1
    );
    assert_eq!(op.process_element('!', 0).matches.len(), 2);
    assert_eq!(op.active_paths(), 0);
    Ok(())
}

#[test]
fn loops_have_relaxed_inner_contiguity_and_keep_all_prefixes() -> Result<()> {
    let pattern = start()
        .next("digit")
        .where_cond(|c| c.is_ascii_digit())
        .one_or_more()
        .followed_by("z")
        .where_cond(|&c| c == 'z');
    let mut op = CepOperator::new(pattern)?;
    for c in "a1x2".chars() {
        op.process_element(c, 0);
    }
    let mut results: Vec<_> = op
        .process_element('z', 1)
        .matches
        .into_iter()
        .map(|m| m.events["digit"].clone())
        .collect();
    results.sort();
    assert_eq!(results, [vec!['1'], vec!['1', '2']]);
    Ok(())
}

#[test]
fn keys_restore_independent_times_and_drop_idle_state() -> Result<()> {
    let mut op = KeyedCepOperator::new(window())?;
    op.process_element(1, 'a', 20);
    op.process_element(2, 'a', 10);
    assert!(op.process_element(3, 'b', 25).matches.is_empty());
    assert!(op.advance_watermark(12).is_empty());
    let snapshot = op.snapshot();
    assert!(KeyedCepOperator::restore(start(), snapshot.clone()).is_err());
    let mut restored = KeyedCepOperator::restore(window(), snapshot)?;
    assert!(restored.process_element(2, 'b', 12).matches.is_empty());
    let expired = restored.advance_watermark(16);
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].0, 2);
    assert_eq!(expired[0].1.timeout_timestamp_ms, 15);
    assert!(restored.process_element(2, 'b', 21).matches.is_empty());
    assert_eq!(restored.process_element(1, 'b', 25).matches.len(), 1);
    assert_eq!(restored.active_paths(), 0);
    Ok(())
}

#[test]
fn buffered_input_is_stable_at_equal_timestamps_and_rejects_late_events() -> Result<()> {
    let mut stream = PatternStream::new(window())?;
    assert!(stream.process_element('b', 15));
    assert!(stream.process_element('a', 10));
    assert!(stream.process_element('a', 20));
    assert!(stream.process_element('b', 20));
    assert!(stream.advance_watermark(14).matches.is_empty());
    assert!(!stream.process_element('a', 14));
    assert!(stream.advance_watermark(13).matches.is_empty());
    let result = stream.advance_watermark(100);
    assert_eq!(result.matches.len(), 2);
    assert_eq!(result.matches[0].end_timestamp_ms, 15);
    assert_eq!(result.matches[1].start_timestamp_ms, 20);
    assert!(result.timed_out.is_empty());
    Ok(())
}

#[test]
fn invalid_specs_fail_at_compile_time_and_large_counts_are_compact() -> Result<()> {
    for pattern in [
        Pattern::begin(" "),
        start().next("a"),
        start().times(0),
        start().times(2).one_or_more(),
        start().optional().optional(),
    ] {
        assert!(pattern.compile().is_err());
    }
    assert_eq!(start().times(usize::MAX).compile()?.states().len(), 3);
    Ok(())
}

#[test]
fn restoring_stream_keeps_pending_events_and_expiration_order() -> Result<()> {
    let mut stream = PatternStream::new(window())?;
    stream.process_element('a', 1);
    stream.process_element('a', 4);
    stream.process_element('b', 8);
    stream.advance_watermark(5);
    let mut restored = PatternStream::restore(window(), stream.snapshot())?;
    assert!(!restored.process_element('b', 5));
    let result = restored.advance_watermark(20);
    assert_eq!(result, stream.advance_watermark(20));
    assert_eq!(result.timed_out.len(), 1);
    assert_eq!(result.timed_out[0].timeout_timestamp_ms, 6);
    assert_eq!(result.matches.len(), 1);
    assert_eq!(result.matches[0].start_timestamp_ms, 4);
    assert!(restored.advance_watermark(21).matches.is_empty());
    Ok(())
}

#[test]
fn zero_window_and_extreme_timestamps_do_not_wrap() -> Result<()> {
    let mut op = CepOperator::new(window().within(Duration::ZERO))?;
    op.process_element('a', i64::MIN);
    assert_eq!(op.process_element('b', i64::MIN).matches.len(), 1);
    op.process_element('a', 10);
    let result = op.process_element('b', 11);
    assert!(result.matches.is_empty());
    assert_eq!(result.timed_out[0].timeout_timestamp_ms, 10);

    let mut op = CepOperator::new(window())?;
    op.process_element('a', i64::MAX - 2);
    assert_eq!(op.process_element('b', i64::MAX).matches.len(), 1);
    Ok(())
}

#[test]
fn a_watermark_releases_every_nondeterministic_branch_and_idle_key() -> Result<()> {
    let pattern = start()
        .followed_by_any("b")
        .where_cond(|&c| c == 'b')
        .followed_by("c")
        .where_cond(|&c| c == 'c')
        .within(Duration::from_millis(100));
    let mut op = KeyedCepOperator::new(pattern)?;
    for key in 0..10 {
        op.process_element(key, 'a', 0);
        for t in 1..=50 {
            op.process_element(key, 'b', t);
        }
    }
    assert_eq!(op.active_paths(), 510);
    assert_eq!(op.advance_watermark(101).len(), 510);
    assert_eq!(op.active_paths(), 0);
    assert!(op.advance_watermark(200).is_empty());
    assert!(op.process_element(0, 'c', 201).matches.is_empty());
    Ok(())
}

mod job_graph {
    use super::*;
    use flink_core::{IntermediateDataSetID, JobVertexID, KeyGroupRangeAssignment as Groups};
    use flink_runtime_control::{
        DistributionPattern::{AllToAll, Pointwise},
        JobGraph, LocalExecutionScheduler, ResultPartitionType,
    };
    use rh_common_error::ErrorCode;
    use serde_json::{json, Value};
    use std::collections::BTreeSet;

    fn keyed() -> CepTranslationConfig {
        CepTranslationConfig::keyed("订单匹配", 4, "account", "i32")
    }

    #[test]
    fn translation_preserves_nfa_metadata_and_buffered_input() -> Result<()> {
        let pattern = start()
            .next("digits")
            .where_cond(char::is_ascii_digit)
            .times(2)
            .optional()
            .followed_by("mid")
            .where_cond(|&c| c == 'm')
            .one_or_more()
            .followed_by_any("end")
            .where_cond(|&c| c == 'z')
            .within(Duration::from_millis(100));
        let mut stream = PatternStream::new(pattern.clone())?;
        stream.process_element('a', 10);
        stream.advance_watermark(10);
        stream.process_element('z', 14);
        stream.process_element('m', 13);
        let before = serde_json::to_value(stream.snapshot()).unwrap();
        let config = CepTranslationConfig {
            max_parallelism: Some(64),
            watermark: CepWatermarkConfig::EventTime {
                out_of_orderness_ms: 5,
                idle_timeout_ms: Some(500),
            },
            after_match_skip_strategy: AfterMatchSkipStrategy::SkipToLast("mid".into()),
            late_data_output_tag: Some("late".into()),
            timeout_output_tag: Some("expired".into()),
            checkpoint: Some(CepDistributedCheckpointConfig {
                timeout_ms: Some(30_000),
                storage: Some("file:///tmp/checkpoints".into()),
                ..CepDistributedCheckpointConfig::new(1000)
            }),
            restore_savepoint_path: Some("file:///tmp/savepoint-1".into()),
            allow_non_restored_state: true,
            ..keyed()
        };
        let encoded = stream.compile_to_job_graph(config.clone())?.to_json()?;
        let plan = TranslatedCepJobGraph::from_json(&encoded)?;
        assert_eq!(plan.to_json()?, encoded);
        assert_eq!(
            pattern.compile_to_job_graph(config.clone())?.to_json()?,
            encoded
        );
        assert_eq!(plan.config, config);
        assert_eq!(
            plan.config.watermark.watermark_for_max_timestamp(20),
            Some(14)
        );
        assert_eq!(
            plan.config.checkpoint.unwrap().mode,
            CepCheckpointingMode::ExactlyOnce
        );
        let meta = &plan.operator;
        assert_eq!(meta.id, plan.job_graph.vertices[1].operator_ids[0]);
        assert_eq!(meta.vertex_id, plan.job_graph.vertices[1].id);
        assert_eq!(meta.nfa_states, pattern.compile()?.states());
        assert_eq!(meta.nfa_state_name, "nfaStateName");
        assert_eq!(
            meta.event_queue_state_name.as_deref(),
            Some("eventQueuesStateName")
        );
        assert!(meta.timeout_handling);
        let spec = &meta.pattern;
        assert_eq!(
            spec.after_match_skip_strategy,
            config.after_match_skip_strategy
        );
        assert_eq!(spec.window_ms, Some(100));
        assert_eq!(
            spec.condition_stages,
            ["a", "digits", "mid", "end"].map(String::from).into()
        );
        let stages: Vec<_> = spec
            .stages
            .iter()
            .map(|s| (s.name.as_str(), s.contiguity, s.quantifier, s.optional))
            .collect();
        use CepContiguity::*;
        use CepQuantifier::*;
        assert_eq!(
            stages,
            [
                ("a", Next, Single, false),
                ("digits", Next, Times(2), true),
                ("mid", FollowedBy, OneOrMore, false),
                ("end", FollowedByAny, Single, false),
            ]
        );
        assert_eq!(serde_json::to_value(stream.snapshot()).unwrap(), before);
        assert_eq!(stream.advance_watermark(14).matches.len(), 1);
        Ok(())
    }

    #[test]
    fn binding_a_portable_pattern_requires_exactly_its_named_conditions() -> Result<()> {
        let pattern = start().next("any").next("b").where_cond(|&c| c == 'b');
        let plan = pattern.compile_to_job_graph(keyed())?;
        let spec = &plan.operator.pattern;
        assert!(spec
            .bind_conditions::<char, fn(&char) -> bool>(|_| None)
            .is_err());
        let mut bound = Vec::new();
        let pattern = spec.bind_conditions(|name| {
            bound.push(name.to_owned());
            let expected = name.chars().next()?;
            Some(move |&c: &char| c == expected)
        })?;
        assert_eq!(bound, ["a", "b"]);
        let mut operator = CepOperator::new(pattern)?;
        for (ts, c) in "axzay".chars().enumerate() {
            assert!(operator.process_element(c, ts as i64).matches.is_empty());
        }
        let result = operator.process_element('b', 5);
        assert_eq!(result.matches.len(), 1);
        assert_eq!(result.matches[0].events["any"], ['y']);
        Ok(())
    }

    #[test]
    fn keyed_edges_survive_native_json_and_expand_to_runtime_key_groups() -> Result<()> {
        let plan = window().compile_to_job_graph(keyed())?;
        let bytes = serde_json::to_vec(&plan.job_graph).unwrap();
        let graph: JobGraph = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(serde_json::to_vec(&graph).unwrap(), bytes);
        let ordered = graph.topologically_sorted_vertices()?;
        assert_eq!(
            ordered.iter().map(|v| v.name.as_str()).collect::<Vec<_>>(),
            ["Source", "CepOperator", "Sink"]
        );
        assert!(ordered
            .iter()
            .all(|v| v.parallelism == 4 && v.max_parallelism == Some(128)));
        let [source, cep, sink] = ordered[..] else {
            panic!("wrong chain")
        };
        let edge = &cep.inputs[0];
        assert_eq!(source.results[0].id, edge.source);
        assert_eq!(
            source.results[0].result_type,
            ResultPartitionType::PipelinedBounded
        );
        assert_eq!(edge.distribution_pattern, AllToAll);
        assert!(!edge.is_forward && !edge.is_broadcast);
        assert_eq!(edge.type_number, 0);
        assert_eq!(sink.inputs[0].distribution_pattern, Pointwise);
        assert!(sink.inputs[0].is_forward);
        let partitioner = &plan.partitioners[&edge.source];
        assert_eq!(
            partitioner,
            &CepPartitioner::KeyBy {
                selector: CepKeySelector {
                    name: "account".into(),
                    key_type: "i32".into()
                },
                parallelism: 4,
                max_parallelism: 128,
            }
        );
        assert!(plan.partitioners[&sink.inputs[0].source]
            .partition_for_key(&42)
            .is_err());

        let mut scheduler = LocalExecutionScheduler::new(&graph)?;
        scheduler.key_by(edge.source, cep.id, |key: &i32| *key)?;
        let runtime = scheduler.execution_graph();
        assert_eq!(runtime.execution_vertices().len(), 12);
        let tasks = &runtime.job_vertex(cep.id).unwrap().task_vertices;
        for key in -100..100 {
            let owner = partitioner.partition_for_key(&key)?;
            let task = runtime.execution_vertex(tasks[owner as usize]).unwrap();
            assert!(task
                .key_group_range
                .contains(Groups::assign_to_key_group(&key, 128)?));
        }
        Ok(())
    }

    #[test]
    fn submission_uses_strict_v1_fields_and_vertex_endpoints() -> Result<()> {
        let plan = window().compile_to_job_graph(CepTranslationConfig {
            checkpoint: Some(CepDistributedCheckpointConfig::new(500)),
            restore_savepoint_path: Some("/tmp/savepoint".into()),
            allow_non_restored_state: true,
            slot_sharing_group: "cep".into(),
            ..keyed()
        })?;
        let wire: Value = serde_json::from_str(&plan.to_submission_json()?).unwrap();
        let v = &plan.job_graph.vertices;
        let vertices: Vec<_> = v.iter().map(|vertex| json!({
            "id": vertex.id, "name": vertex.name, "operator_ids": vertex.operator_ids,
            "parallelism": 4, "max_parallelism": 128, "slot_sharing_group": "cep", "values": null,
        })).collect();
        assert_eq!(
            wire,
            json!({
                "schema_version": 1, "job_id": plan.config.job_id, "job_name": "订单匹配",
                "parallelism": 4, "vertices": vertices,
                "edges": [{
                    "source": v[0].id, "target": v[1].id, "data_set_id": v[0].results[0].id,
                    "type_number": 0, "is_forward": false, "is_broadcast": false,
                    "distribution_pattern": "ALL_TO_ALL", "result_type": "PIPELINED_BOUNDED",
                }, {
                    "source": v[1].id, "target": v[2].id, "data_set_id": v[1].results[0].id,
                    "type_number": 0, "is_forward": true, "is_broadcast": false,
                    "distribution_pattern": "POINTWISE", "result_type": "PIPELINED_BOUNDED",
                }],
                "checkpoint": {"enabled": true, "interval_ms": 500, "timeout_ms": null},
                "restore_savepoint_path": "/tmp/savepoint", "allow_non_restored_state": true,
            })
        );
        Ok(())
    }

    #[test]
    fn global_cep_is_serial_and_processing_time_has_no_event_queue() -> Result<()> {
        let plan = window().compile_to_job_graph(CepTranslationConfig {
            watermark: CepWatermarkConfig::ProcessingTime,
            ..Default::default()
        })?;
        let plan = TranslatedCepJobGraph::from_json(&plan.to_json()?)?;
        let v = &plan.job_graph.vertices;
        assert_eq!(v[1].name, "GlobalCepOperator");
        assert_eq!(v[1].max_parallelism, Some(1));
        assert!(v.iter().all(|v| v.parallelism == 1));
        assert!(v
            .iter()
            .flat_map(|v| &v.inputs)
            .all(|e| e.is_forward && e.distribution_pattern == Pointwise));
        assert!(plan
            .partitioners
            .values()
            .all(|p| *p == CepPartitioner::Forward));
        assert!(plan.operator.event_queue_state_name.is_none());
        assert!(!plan.operator.timeout_handling);
        assert_eq!(
            plan.operator.pattern.after_match_skip_strategy,
            AfterMatchSkipStrategy::NoSkip
        );
        assert_eq!(plan.config.watermark.watermark_for_max_timestamp(20), None);
        let wire: Value = serde_json::from_str(&plan.to_submission_json()?).unwrap();
        assert!(wire["checkpoint"].is_null());

        let keyed_one = window().compile_to_job_graph(CepTranslationConfig {
            parallelism: 1,
            ..keyed()
        })?;
        assert_eq!(
            keyed_one.job_graph.vertices[1].inputs[0].distribution_pattern,
            AllToAll
        );
        assert_eq!(
            keyed_one.operator.id,
            window().compile_to_job_graph(keyed())?.operator.id
        );
        Ok(())
    }

    #[test]
    fn translation_rejects_bad_patterns_parallelism_and_settings() {
        let mut empty = start();
        empty.stages.clear();
        for pattern in [
            empty,
            Pattern::begin("  "),
            start().next("a"),
            start().times(0),
            start().times(2).one_or_more(),
            start().optional().optional(),
        ] {
            assert_eq!(
                pattern.compile_to_job_graph(keyed()).unwrap_err().code(),
                ErrorCode::Config
            );
        }
        for config in [
            CepTranslationConfig {
                parallelism: 0,
                ..keyed()
            },
            CepTranslationConfig {
                parallelism: 2,
                ..Default::default()
            },
            CepTranslationConfig {
                max_parallelism: Some(2),
                ..Default::default()
            },
            CepTranslationConfig {
                parallelism: u32::MAX,
                ..keyed()
            },
            CepTranslationConfig {
                max_parallelism: Some(3),
                ..keyed()
            },
            CepTranslationConfig::keyed("test", 4, "", "i32"),
            CepTranslationConfig {
                checkpoint: Some(CepDistributedCheckpointConfig::new(0)),
                ..keyed()
            },
            CepTranslationConfig {
                restore_savepoint_path: Some(" ".into()),
                ..keyed()
            },
            CepTranslationConfig {
                watermark: CepWatermarkConfig::EventTime {
                    out_of_orderness_ms: 0,
                    idle_timeout_ms: Some(0),
                },
                ..keyed()
            },
            CepTranslationConfig {
                watermark: CepWatermarkConfig::ProcessingTime,
                late_data_output_tag: Some("late".into()),
                ..keyed()
            },
            CepTranslationConfig {
                after_match_skip_strategy: AfterMatchSkipStrategy::SkipToFirst("missing".into()),
                ..keyed()
            },
        ] {
            assert_eq!(
                window().compile_to_job_graph(config).unwrap_err().code(),
                ErrorCode::Config
            );
        }
    }

    #[test]
    fn invalid_topology_or_inconsistent_metadata_cannot_be_submitted_or_loaded() -> Result<()> {
        let valid = window().compile_to_job_graph(keyed())?;
        let reject = |edit: fn(&mut TranslatedCepJobGraph)| {
            let mut changed = valid.clone();
            edit(&mut changed);
            assert!(changed.validate().is_err());
            assert!(changed.to_submission_json().is_err());
            let json = serde_json::to_string(&changed).unwrap();
            assert!(TranslatedCepJobGraph::from_json(&json).is_err());
        };
        reject(|p| p.job_graph.vertices[1].parallelism = 0);
        reject(|p| p.job_graph.vertices[2].id = p.job_graph.vertices[0].id);
        reject(|p| p.job_graph.vertices[1].inputs[0].target = JobVertexID::new());
        reject(|p| p.job_graph.vertices[2].inputs[0].source = IntermediateDataSetID::new());
        reject(|p| {
            p.job_graph.vertices[1].inputs[0].source = p.job_graph.vertices[1].results[0].id
        });
        reject(|p| p.job_graph.vertices[1].inputs[0].distribution_pattern = Pointwise);
        reject(|p| p.job_graph.vertices[1].inputs[0].is_broadcast = true);
        reject(|p| p.job_graph.vertices[2].operator_ids.clear());
        reject(|p| p.partitioners.clear());
        reject(|p| p.operator.pattern.stages.clear());
        reject(|p| p.operator.nfa_states[0].transitions.clear());
        reject(|p| p.operator.pattern.condition_stages = BTreeSet::from(["unknown".into()]));
        reject(|p| p.operator.timeout_handling = true);
        assert_eq!(
            TranslatedCepJobGraph::from_json("{").unwrap_err().code(),
            ErrorCode::Serialization
        );
        Ok(())
    }
}

mod distributed {
    use super::*;
    use flink_core::OperatorID;
    use std::{collections::BTreeSet, fs};

    // Flink's Java hash vectors for maxParallelism 128 give groups 29, 62, 86 and 96.
    const KEYS: [i32; 4] = [42, i32::MAX, 1, -42];

    fn condition(name: &str) -> Option<fn(&char) -> bool> {
        match name {
            "a" => Some(|&c| c == 'a'),
            "b" => Some(|&c| c == 'b'),
            "digit" => Some(char::is_ascii_digit),
            "end" => Some(|&c| c == 'z'),
            _ => None,
        }
    }

    fn plan(pattern: &Pattern<char>) -> Result<TranslatedCepJobGraph> {
        let config = CepTranslationConfig {
            timeout_output_tag: Some("expired".into()),
            checkpoint: Some(CepDistributedCheckpointConfig::new(500)),
            ..CepTranslationConfig::keyed("distributed", 4, "account", "i32")
        };
        TranslatedCepJobGraph::from_json(&pattern.compile_to_job_graph(config)?.to_json()?)
    }

    #[derive(Clone, Copy)]
    enum Input {
        Record(i32, char, i64),
        Watermark(usize, i64),
    }
    use Input::*;

    #[derive(Clone, Default, Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct Output {
        matches: Vec<(i32, PatternMatch<char>)>,
        timeouts: Vec<(i32, TimedOutPartialMatch<char>)>,
    }

    // An aligned cut includes the input positions and committed sink output, so a
    // replay cannot publish a speculative match twice.
    #[derive(Serialize, Deserialize)]
    struct Checkpoint {
        operator_id: OperatorID,
        next_input: usize,
        watermarks: Vec<Option<i64>>,
        subtasks: Vec<BTreeMap<i32, PatternStreamSnapshot<char>>>,
        committed: Output,
    }

    /// Deterministic interleaving of all-to-all input channels. Each subtask
    /// owns independent per-key CepOperators and their timestamp queues.
    struct Job<'a> {
        partitioner: &'a CepPartitioner,
        pattern: Pattern<char>,
        watermarks: Vec<Option<i64>>,
        subtasks: Vec<BTreeMap<i32, PatternStream<char>>>,
        output: Output,
    }

    impl<'a> Job<'a> {
        fn new(plan: &'a TranslatedCepJobGraph) -> Result<Self> {
            let v = &plan.job_graph.vertices;
            Ok(Self {
                partitioner: &plan.partitioners[&v[1].inputs[0].source],
                pattern: plan.operator.pattern.bind_conditions(condition)?,
                watermarks: vec![None; v[0].parallelism as usize],
                subtasks: (0..v[1].parallelism).map(|_| BTreeMap::new()).collect(),
                output: Output::default(),
            })
        }

        fn aligned_watermark(&self) -> Option<i64> {
            // None holds back the minimum until every channel has reported.
            self.watermarks.iter().copied().min().flatten()
        }

        fn run(&mut self, input: &[Input]) -> Result<()> {
            for &item in input {
                match item {
                    Record(key, event, time) => {
                        let watermark = self.aligned_watermark();
                        let owner = self.partitioner.partition_for_key(&key)? as usize;
                        let stream = match self.subtasks[owner].entry(key) {
                            std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
                            std::collections::btree_map::Entry::Vacant(e) => {
                                let mut stream = PatternStream::new(self.pattern.clone())?;
                                if let Some(mark) = watermark {
                                    stream.advance_watermark(mark);
                                }
                                e.insert(stream)
                            }
                        };
                        assert_eq!(
                            stream.process_element(event, time),
                            watermark.is_none_or(|w| time > w)
                        );
                    }
                    Watermark(channel, time) => {
                        let previous = self.aligned_watermark();
                        self.watermarks[channel] = self.watermarks[channel].max(Some(time));
                        let Some(mark) = self.aligned_watermark().filter(|&m| Some(m) > previous)
                        else {
                            continue;
                        };
                        for subtask in &mut self.subtasks {
                            for (&key, stream) in subtask {
                                let result = stream.advance_watermark(mark);
                                self.output
                                    .matches
                                    .extend(result.matches.into_iter().map(|m| (key, m)));
                                self.output
                                    .timeouts
                                    .extend(result.timed_out.into_iter().map(|m| (key, m)));
                            }
                        }
                    }
                }
            }
            Ok(())
        }

        fn checkpoint(&self, operator_id: OperatorID, next_input: usize) -> Checkpoint {
            Checkpoint {
                operator_id,
                next_input,
                watermarks: self.watermarks.clone(),
                subtasks: self
                    .subtasks
                    .iter()
                    .map(|keys| {
                        keys.iter()
                            .map(|(&k, stream)| (k, stream.snapshot()))
                            .collect()
                    })
                    .collect(),
                committed: self.output.clone(),
            }
        }

        fn restore(plan: &'a TranslatedCepJobGraph, cp: Checkpoint) -> Result<Self> {
            let mut job = Self::new(plan)?;
            assert_eq!(cp.operator_id, plan.operator.id);
            assert_eq!(cp.subtasks.len(), job.subtasks.len());
            assert_eq!(cp.watermarks.len(), job.watermarks.len());
            job.watermarks = cp.watermarks;
            job.output = cp.committed;
            for (index, keys) in cp.subtasks.into_iter().enumerate() {
                for (key, snapshot) in keys {
                    assert_eq!(job.partitioner.partition_for_key(&key)? as usize, index);
                    job.subtasks[index]
                        .insert(key, PatternStream::restore(job.pattern.clone(), snapshot)?);
                }
            }
            Ok(job)
        }
    }

    #[test]
    fn minimum_input_watermark_orders_matches_and_expires_only_the_unmatched_key() -> Result<()> {
        let plan = plan(&window())?;
        let mut job = Job::new(&plan)?;
        for (owner, key) in KEYS.into_iter().enumerate() {
            assert_eq!(job.partitioner.partition_for_key(&key)? as usize, owner);
            job.run(&[Record(key, 'b', 14), Record(key, 'a', 10)])?;
        }
        // Key 0 shares a worker with 1. Its 'a' cannot consume the other key's 'b'.
        assert_eq!(job.partitioner.partition_for_key(&0)?, 2);
        job.run(&[
            Record(0, 'a', 11),
            Watermark(2, 50),
            Watermark(0, 30),
            Watermark(1, 40),
        ])?;
        assert_eq!(job.aligned_watermark(), None);
        assert_eq!(job.output, Output::default());
        job.run(&[Watermark(3, 12), Watermark(3, 8)])?;
        assert_eq!(job.aligned_watermark(), Some(12));
        assert_eq!(job.output, Output::default());
        job.run(&[Record(0, 'b', 12), Watermark(3, 16)])?;
        assert_eq!(job.output.matches.len(), 4);
        for ((key, result), expected) in job.output.matches.iter().zip(KEYS) {
            assert_eq!(*key, expected);
            assert_eq!(
                (result.start_timestamp_ms, result.end_timestamp_ms),
                (10, 14)
            );
            assert_eq!(result.events["a"], ['a']);
            assert_eq!(result.events["b"], ['b']);
        }
        assert!(job.output.timeouts.is_empty());
        job.run(&[Watermark(3, 17), Watermark(3, 17), Watermark(3, 50)])?;
        assert_eq!(job.output.timeouts.len(), 1);
        let (key, timeout) = &job.output.timeouts[0];
        assert_eq!((*key, timeout.timeout_timestamp_ms), (0, 16));
        assert_eq!(job.output.matches.len(), 4);
        Ok(())
    }

    #[test]
    fn disk_checkpoint_restores_branches_buffers_and_watermarks_exactly_once() -> Result<()> {
        let pattern = start()
            .followed_by_any("digit")
            .where_cond(char::is_ascii_digit)
            .followed_by("end")
            .where_cond(|&c| c == 'z')
            .within(Duration::from_millis(10));
        let plan = plan(&pattern)?;
        drop(pattern);
        let mut input = Vec::new();
        for key in KEYS {
            input.extend([
                Record(key, 'a', 0),
                Record(key, '1', 1),
                Record(key, 'z', 2),
                Record(key, 'a', 20),
                Record(key, 'z', 24),
                Record(key, '1', 21),
            ]);
        }
        // At 22 each worker has emitted a match and a timeout, has two active
        // paths (a, a1) and is still buffering 'z'. Channel 3 is the straggler.
        input.extend([
            Watermark(0, 40),
            Watermark(1, 42),
            Watermark(2, 41),
            Watermark(3, 22),
        ]);
        let cut = input.len();
        // A restored operator must still reject events at its saved watermark.
        input.extend(KEYS.map(|k| Record(k, '9', 22)));
        input.extend(KEYS.map(|k| Record(k, '2', 23)));
        input.extend([Watermark(3, 24), Watermark(3, 31), Watermark(3, 50)]);

        let mut uninterrupted = Job::new(&plan)?;
        uninterrupted.run(&input)?;
        let expected = uninterrupted.output;
        assert_eq!(expected.matches.len(), 12);
        assert_eq!(expected.timeouts.len(), 8);
        let unique: BTreeSet<_> = expected
            .matches
            .iter()
            .map(|(k, m)| (*k, m.start_timestamp_ms, m.events["digit"][0]))
            .collect();
        assert_eq!(
            unique,
            KEYS.into_iter()
                .flat_map(|k| [(k, 0, '1'), (k, 20, '1'), (k, 20, '2')])
                .collect()
        );

        let path = std::env::temp_dir().join(format!("flink-cep-{}.json", plan.job_graph.job_id));
        {
            let mut running = Job::new(&plan)?;
            running.run(&input[..cut])?;
            assert_eq!(running.output.matches.len(), 4);
            assert_eq!(running.output.timeouts.len(), 4);
            let file = fs::File::create_new(&path)?;
            serde_json::to_writer(&file, &running.checkpoint(plan.operator.id, cut)).unwrap();
            file.sync_all()?;
            // Crash after the speculative suffix has actually produced matches.
            running.run(&input[cut..input.len() - 2])?;
            assert_eq!(running.output.matches.len(), 12);
        }
        let bytes = fs::read(&path)?;
        fs::remove_file(path)?;
        let checkpoint: Checkpoint = serde_json::from_slice(&bytes).unwrap();
        let resume = checkpoint.next_input;
        let mut restarted = Job::restore(&plan, checkpoint)?;
        assert_eq!(restarted.aligned_watermark(), Some(22));
        restarted.run(&input[resume..])?;
        assert_eq!(restarted.output, expected);
        Ok(())
    }
}
