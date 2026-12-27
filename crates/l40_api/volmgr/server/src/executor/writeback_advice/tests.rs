use std::time::Duration;

use super::*;

fn written_file(dir: &tempfile::TempDir) -> PathBuf {
    let path = dir.path().join("rootfs.ext4");
    std::fs::write(&path, vec![0x5a; 64 * 1024]).unwrap();
    path
}

#[tokio::test]
async fn submit_runs_the_real_wait_and_wait_joins_it() {
    let temp = tempfile::tempdir().unwrap();
    let path = written_file(&temp);
    let controller = WritebackAdviceController::new();

    assert_eq!(
        controller.submit(&path, "test").await,
        WritebackAdviceAdmission::Started
    );
    controller.close();
    assert!(controller.wait(Duration::from_secs(10)).await);
}

#[tokio::test]
async fn wait_does_not_return_true_while_a_wait_is_running() {
    let temp = tempfile::tempdir().unwrap();
    let path = written_file(&temp);
    let controller = WritebackAdviceController::new();
    let (release, held) = std::sync::mpsc::channel::<()>();

    assert_eq!(
        controller.submit_opened_with(
            std::fs::File::open(&path).unwrap(),
            &path,
            "test",
            move |_file, _path| {
                held.recv().unwrap();
            }
        ),
        WritebackAdviceAdmission::Started
    );
    controller.close();
    assert!(!controller.wait(Duration::from_millis(50)).await);

    release.send(()).unwrap();
    assert!(controller.wait(Duration::from_secs(10)).await);
}

#[tokio::test]
async fn submit_after_close_starts_nothing() {
    let temp = tempfile::tempdir().unwrap();
    let path = written_file(&temp);
    let controller = WritebackAdviceController::new();

    controller.close();
    assert_eq!(
        controller.submit(&path, "test").await,
        WritebackAdviceAdmission::ShuttingDown
    );
    assert!(controller.wait(Duration::from_secs(1)).await);
}

#[tokio::test]
async fn submit_at_capacity_is_skipped() {
    let temp = tempfile::tempdir().unwrap();
    let path = written_file(&temp);
    let controller = WritebackAdviceController::with_concurrency(0);

    assert_eq!(
        controller.submit(&path, "test").await,
        WritebackAdviceAdmission::AtCapacity
    );
}

#[tokio::test]
async fn submit_of_missing_file_is_skipped() {
    let temp = tempfile::tempdir().unwrap();
    let controller = WritebackAdviceController::new();

    assert_eq!(
        controller
            .submit(&temp.path().join("missing"), "test")
            .await,
        WritebackAdviceAdmission::OpenFailed
    );
}
