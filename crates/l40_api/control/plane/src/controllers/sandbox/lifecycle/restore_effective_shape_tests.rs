use super::*;

#[test]
fn restore_completed_details_carries_effective_shape_when_present() {
    let with_shape =
        restore_completed_event_details(Some(pplx_space_substrate::EffectiveSandboxShape {
            vcpu: Some(4),
            memory_mib: Some(3968),
            disk_mib: Some(10240),
        }));
    assert_eq!(with_shape.to_state.as_deref(), Some("started"));
    assert_eq!(with_shape.placement.as_deref(), Some("on_node"));
    assert_eq!(with_shape.effective_vcpu.as_deref(), Some("4"));
    assert_eq!(with_shape.effective_memory_mib.as_deref(), Some("3968"));
    assert_eq!(with_shape.effective_disk_mib.as_deref(), Some("10240"));

    let without_shape = restore_completed_event_details(None);
    assert_eq!(without_shape.effective_vcpu, None);
    assert_eq!(without_shape.effective_memory_mib, None);
    assert_eq!(without_shape.effective_disk_mib, None);
}
