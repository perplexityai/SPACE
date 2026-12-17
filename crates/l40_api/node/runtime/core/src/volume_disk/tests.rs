use super::{fake::FakeVolumeDisk, *};

#[tokio::test]
async fn disk_replays_are_fenced_to_one_attachment() {
    let first = DiskBinding {
        volume_id: VolumeId::new(),
        sandbox_id: SandboxId::new(),
        attach_operation_id: "first".into(),
    };
    let second = DiskBinding {
        attach_operation_id: "second".into(),
        ..first.clone()
    };
    let device = BlockDevice {
        host_path: "/dev/example-volume".into(),
        size_bytes: 512 * 1024 * 1024,
    };
    let fake = FakeVolumeDisk::default().with_device(first.volume_id, device.clone());
    let disk: &dyn VolumeDisk = &fake;
    let missing = DiskBinding {
        volume_id: VolumeId::new(),
        ..first.clone()
    };
    assert_eq!(disk.open(missing.clone()).await, Err(DiskError::NotFound));
    assert_eq!(disk.close(missing).await, Ok(()));

    fake.fail_next_open(DiskError::BackendUnavailable).await;
    assert_eq!(
        disk.open(first.clone()).await,
        Err(DiskError::BackendUnavailable)
    );
    let (opened, replay) = tokio::join!(disk.open(first.clone()), disk.open(first.clone()));
    assert_eq!(opened, Ok(device.clone()));
    assert_eq!(replay, opened);
    assert_eq!(disk.open(second.clone()).await, Err(DiskError::Busy));
    fake.fail_next_close(DiskError::BackendUnavailable).await;
    assert_eq!(
        disk.close(first.clone()).await,
        Err(DiskError::BackendUnavailable)
    );
    assert_eq!(disk.open(second.clone()).await, Err(DiskError::Busy));
    assert_eq!(disk.close(first.clone()).await, Ok(()));
    assert_eq!(disk.open(first.clone()).await, Err(DiskError::Busy));
    assert_eq!(disk.open(second.clone()).await, Ok(device));
    assert_eq!(disk.close(first.clone()).await, Ok(()));
    fake.fail_next_close(DiskError::OutcomeUnknown).await;
    assert_eq!(disk.close(second).await, Err(DiskError::OutcomeUnknown));
}
