#[path = "../examples/m3/mod.rs"]
mod m3;

use flink_it::{bench, cluster_harness::ProcessClusterHarness, golden};
use flink_state::HashMapStateBackend;
use rh_common_error::Result;
use std::time::Duration;

#[test]
fn wordcount_matches_oracle_and_handles_partial_batches() -> Result<()> {
    let tmp = ProcessClusterHarness::new()?;
    let mut generated = Vec::new();
    bench::generate_wordcount(&mut generated, bench::BATCH_LINES + 1)?;
    for input in [golden::WORDCOUNT_INPUT.as_bytes(), &generated] {
        let (heap, expected) = m3::word_count(&HashMapStateBackend::default(), input)?;
        let (disk, actual) = m3::word_count(&m3::embedded(tmp.temp_dir()), input)?;
        assert_eq!(actual, expected);
        assert_eq!(heap.checksum, disk.checksum);
        assert_eq!(heap.records, disk.records);
        assert_eq!(disk.records as i64, disk.checksum);
        if input == generated {
            assert_eq!(disk.records, (bench::BATCH_LINES + 1) * 8);
            assert_eq!(actual["flink"], 2 * (bench::BATCH_LINES + 1) as i64);
        } else {
            golden::validate_wordcount(
                golden::WordCountMode::Batch,
                actual.iter().map(|(k, v)| (k.as_str(), *v as u64)),
            )?;
        }
    }
    Ok(())
}

#[test]
fn keyed_updates_match_for_uneven_key_frequencies() -> Result<()> {
    let tmp = ProcessClusterHarness::new()?;
    let heap = m3::keyed_state(&HashMapStateBackend::default(), 29, 3)?;
    let disk = m3::keyed_state(&m3::embedded(tmp.temp_dir()), 29, 3)?;
    for row in [heap, disk] {
        assert_eq!(row.records, 29);
        assert_eq!(row.checksum, 58);
        assert!(row.throughput_rps.is_finite() && row.throughput_rps > 0.0);
        assert!(row.latency_us.is_sorted());
    }
    Ok(())
}

#[test]
fn nearest_rank_and_linux_high_water_mark() -> Result<()> {
    let mut samples: Vec<_> = (1..=100).rev().map(Duration::from_micros).collect();
    assert_eq!(bench::percentiles_us(&mut samples), [50., 95., 99.]);
    let mut odd = [3, 5, 2, 4, 1].map(Duration::from_micros);
    assert_eq!(bench::percentiles_us(&mut odd), [3., 5., 5.]);
    assert_eq!(
        bench::percentiles_us(&mut [Duration::from_nanos(250)]),
        [0.25; 3]
    );
    assert_eq!(bench::percentiles_us(&mut []), [0.; 3]);
    let status = std::fs::read_to_string("/proc/self/status")?;
    let hwm = status
        .lines()
        .find(|line| line.starts_with("VmHWM:"))
        .unwrap();
    let kib: u64 = hwm.split_whitespace().nth(1).unwrap().parse().unwrap();
    assert!(kib > 0 && bench::peak_rss_mib()? >= kib as f64 / 1024.);
    Ok(())
}
