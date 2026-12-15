use super::*;
use std::os::unix::fs::PermissionsExt;

fn fixture(binary: PathBuf) -> (Supervisor, UnixDatagram) {
    let (vm, anchor) = UnixDatagram::pair().unwrap();
    anchor.set_nonblocking(true).unwrap();
    let sink = tokio::net::UnixDatagram::from_std(anchor.try_clone().unwrap()).unwrap();
    (
        Supervisor {
            anchor,
            sink,
            binary,
            policy: Feed::Fixture,
            sandbox: "test".into(),
        },
        vm,
    )
}

#[tokio::test]
async fn grant_discards_outage_queue_but_preserves_new_frames() {
    let (supervisor, vm) = fixture(PathBuf::new());
    let (mut worker, mut gateway) = tokio::net::UnixStream::pair().unwrap();
    vm.send(b"before startup").unwrap();
    let peer = async {
        assert_eq!(gateway.read_u32().await.unwrap(), 2);
        let mut policy = [0; 2];
        gateway.read_exact(&mut policy).await.unwrap();
        assert_eq!(&policy, b"{}");
        vm.send(b"before ready").unwrap();
        gateway.write_all(b"R").await.unwrap();
        assert_eq!(gateway.read_u8().await.unwrap(), b'G');
        vm.send(b"after grant").unwrap();
    };
    let (result, ()) = tokio::join!(supervisor.grant(&mut worker, 1, b"{}"), peer);
    result.unwrap();
    let mut buf = [0; 64];
    let n = supervisor.anchor.recv(&mut buf).unwrap();
    assert_eq!(&buf[..n], b"after grant");
    assert_eq!(
        supervisor.anchor.recv(&mut buf).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn cancellation_reaps_a_stalled_replacement_without_grant_or_respawn() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("gateway");
    // First child consumes length, two policy bytes and the grant, then exits.
    // Second child deliberately never acknowledges readiness or observes EOF.
    std::fs::write(
        &binary,
        br#"#!/bin/sh
cd "${0%/*}" || exit 1
echo "$$" >> attempts
if [ -e first ]; then exec /bin/sleep 60; fi
: > first
printf R >&1
exec /bin/dd bs=1 count=7 <&1 >/dev/null 2>/dev/null
"#,
    )
    .unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
    let (supervisor, _vm) = fixture(binary);
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let (tx, rx) = oneshot::channel();
    let (report, obs) = watch::channel(GatewayReport::Initializing);
    let mut task = tokio::spawn(async move { supervisor.supervise(tx, &cancel, &report).await });
    timeout(START, rx).await.unwrap().unwrap();
    let pids = dir.path().join("attempts");
    let replacement = timeout(START, async {
        loop {
            if let Some(pid) = std::fs::read_to_string(&pids)
                .unwrap()
                .lines()
                .nth(1)
                .and_then(|s| s.parse::<i32>().ok())
            {
                break pid;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(*obs.borrow(), GatewayReport::Restarting);
    stop.cancel();
    timeout(Duration::from_secs(3), &mut task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(std::fs::read_to_string(pids).unwrap().lines().count(), 2);
    assert_eq!(
        nix::sys::wait::waitpid(
            nix::unistd::Pid::from_raw(replacement),
            Some(nix::sys::wait::WaitPidFlag::WNOHANG)
        ),
        Err(nix::errno::Errno::ECHILD)
    );
}
