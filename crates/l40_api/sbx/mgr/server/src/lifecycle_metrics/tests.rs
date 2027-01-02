use super::*;
use crate::state::SandboxState;

#[test]
fn status_buckets_name_the_cleanup_state_and_runtime_and_zero_a_disappeared_series_once() {
    let mut sampler = StatusGaugeSampler::default();
    let initial = [
        SandboxStatusCount {
            state: SandboxState::Stopping,
            cleanup_state: Some("failed"),
            runtime: Some(RuntimeKind::Firecracker),
            runtime_version: None,
            count: 2,
        },
        SandboxStatusCount {
            state: SandboxState::Stopping,
            cleanup_state: None,
            runtime: Some(RuntimeKind::Firecracker),
            runtime_version: None,
            count: 1,
        },
    ];
    let bucket = |cleanup_state: &str| StatusBucket {
        state: "stopping".to_owned(),
        cleanup_state: cleanup_state.to_owned(),
        runtime: Some(RuntimeKind::Firecracker),
        runtime_version: None,
    };
    let mut emitted = Vec::new();
    for sample in [&initial[..], &initial[1..], &initial[1..]] {
        sampler.emit_sample(sample, |bucket, count| {
            emitted.push((bucket.clone(), count));
        });
    }

    assert_eq!(
        emitted,
        vec![
            (bucket("failed"), 2),
            (bucket("none"), 1),
            (bucket("none"), 1),
            (bucket("failed"), 0),
            (bucket("none"), 1),
        ]
    );
}

#[test]
fn paused_age_buckets_include_their_lower_bound() {
    for (age, bucket) in [
        (0, "lt_1h"),
        (HOUR - 1, "lt_1h"),
        (HOUR, "1_6h"),
        (6 * HOUR, "6_12h"),
        (12 * HOUR, "12_24h"),
        (24 * HOUR, "24_48h"),
        (48 * HOUR, "48_72h"),
        (72 * HOUR - 1, "48_72h"),
        (72 * HOUR, "gte_72h"),
        (u64::MAX, "gte_72h"),
    ] {
        assert_eq!(age_bucket(age), bucket, "{age}");
    }
}

#[test]
fn paused_ages_count_every_bucket_and_zero_a_disappeared_runtime_once() {
    let now = 100 * HOUR;
    let rows = [
        Some(now - 25 * HOUR),
        Some(now - 2 * HOUR),
        Some(now + 5),
        None,
    ]
    .map(|entered_at| PausedSandbox {
        runtime: Some(RuntimeKind::Firecracker),
        runtime_version: None,
        entered_at,
    });
    let mut sampler = PausedAgeSampler::default();
    let mut sample = |rows: &[PausedSandbox]| {
        let mut counts = Vec::new();
        let mut oldest = Vec::new();
        sampler.emit_sample(rows, now, |series| match series {
            PausedSeries::Count {
                age_bucket, count, ..
            } => counts.push((age_bucket, count)),
            PausedSeries::Oldest { seconds, .. } => oldest.push(seconds),
        });
        (counts, oldest)
    };
    let expected = |lt_1h, one_6h, day, unknown| {
        vec![
            ("lt_1h", lt_1h),
            ("1_6h", one_6h),
            ("6_12h", 0),
            ("12_24h", 0),
            ("24_48h", day),
            ("48_72h", 0),
            ("gte_72h", 0),
            ("unknown", unknown),
        ]
    };

    assert_eq!(sample(&rows), (expected(1, 1, 1, 1), vec![25 * HOUR]));
    assert_eq!(sample(&[]), (expected(0, 0, 0, 0), vec![0]));
    assert_eq!(sample(&[]), (vec![], vec![]));
}
