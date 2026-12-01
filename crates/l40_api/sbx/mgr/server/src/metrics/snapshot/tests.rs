use std::time::Instant;

use crate::proto::{ForkDiskStorageClass, StartRequest};

#[test]
fn restore_metrics_tag_the_requested_storage_class_or_default() {
    let cold = StartRequest {
        suspend_restore_storage_class: Some(ForkDiskStorageClass::Cold as i32),
        ..Default::default()
    };
    let counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    for request in [cold, StartRequest::default()] {
        super::restore_completed(
            "cross_node",
            "full",
            false,
            request.suspend_restore_storage_class().into(),
            Instant::now(),
        );
    }

    let storage_classes: Vec<_> = counters
        .finish()
        .into_iter()
        .map(|counter| {
            counter
                .tags
                .into_iter()
                .find(|tag| tag.starts_with("storage_class:"))
        })
        .collect();
    assert_eq!(
        storage_classes,
        [
            Some("storage_class:cold".to_string()),
            Some("storage_class:default".to_string()),
        ]
    );
}
