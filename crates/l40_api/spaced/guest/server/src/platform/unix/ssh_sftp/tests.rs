use russh_sftp::client::SftpSession;
use russh_sftp::server::Handler as _;

use super::*;

fn handler(home: &Path) -> SftpSessionHandler {
    SftpSessionHandler::new(home.to_path_buf())
}

#[tokio::test]
async fn refused_open_does_not_truncate_the_file() {
    let home = tempfile::tempdir().expect("tempdir");
    let path = home.path().join("kept");
    std::fs::write(&path, b"data").expect("seed file");
    let mut sftp = handler(home.path());
    for _ in 0..MAX_OPEN_HANDLES {
        sftp.open(1, "kept".into(), OpenFlags::READ, FileAttributes::empty())
            .await
            .expect("open");
    }
    let refused = sftp
        .open(
            2,
            "kept".into(),
            OpenFlags::WRITE | OpenFlags::TRUNCATE,
            FileAttributes::empty(),
        )
        .await;
    assert!(matches!(refused, Err(StatusCode::Failure)));
    assert_eq!(std::fs::read(&path).expect("read"), b"data");
}

#[tokio::test]
async fn relative_symlink_target_is_stored_as_sent_in_openssh_argument_order() {
    let home = tempfile::tempdir().expect("tempdir");
    handler(home.path())
        .symlink(1, "../shared/target".into(), "link".into())
        .await
        .expect("symlink");
    assert_eq!(
        std::fs::read_link(home.path().join("link")).expect("read link"),
        Path::new("../shared/target")
    );
}

#[tokio::test]
async fn setstat_applies_size_mode_and_times() {
    let home = tempfile::tempdir().expect("tempdir");
    let path = home.path().join("file");
    std::fs::write(&path, b"0123456789").expect("seed file");
    let mut sftp = handler(home.path());
    let attrs = FileAttributes {
        size: Some(4),
        permissions: Some(0o640),
        atime: Some(1_000),
        mtime: Some(2_000),
        ..FileAttributes::empty()
    };
    sftp.setstat(1, "file".into(), attrs)
        .await
        .expect("setstat");
    let meta = std::fs::metadata(&path).expect("metadata");
    assert_eq!(
        (meta.len(), meta.mode() & 0o7777, meta.atime(), meta.mtime()),
        (4, 0o640, 1_000, 2_000)
    );
}

#[tokio::test]
async fn session_lists_a_large_directory_and_ends_with_its_input() {
    let home = tempfile::tempdir().expect("tempdir");
    for index in 0..MAX_DIR_ENTRIES_PER_REPLY * 2 + 1 {
        std::fs::write(home.path().join(format!("f{index}")), b"").expect("seed file");
    }
    let (client, server) = tokio::io::duplex(64 * 1024);
    let served = tokio::spawn(serve(server, handler(home.path())));
    let sftp = SftpSession::new(client).await.expect("sftp session");
    let listed = sftp.read_dir(".").await.expect("read dir").count();
    assert_eq!(listed, MAX_DIR_ENTRIES_PER_REPLY * 2 + 1);
    drop(sftp);
    tokio::time::timeout(std::time::Duration::from_secs(5), served)
        .await
        .expect("the worker must end with its input")
        .expect("join");
}

#[tokio::test]
async fn setstat_reports_a_refused_owner() {
    if !pplx_space_test_env::unprivileged_or_skip("be refused a change of owner") {
        return;
    }
    let home = tempfile::tempdir().expect("tempdir");
    std::fs::write(home.path().join("file"), b"data").expect("seed file");
    let to_root = FileAttributes {
        uid: Some(0),
        gid: Some(0),
        ..FileAttributes::empty()
    };
    assert!(matches!(
        handler(home.path())
            .setstat(1, "file".into(), to_root)
            .await,
        Err(StatusCode::PermissionDenied | StatusCode::Failure)
    ));
}

#[tokio::test]
async fn only_posix_rename_replaces_an_existing_file() {
    let home = tempfile::tempdir().expect("tempdir");
    let read = |name| std::fs::read(home.path().join(name)).ok();
    std::fs::write(home.path().join("upload"), b"new").expect("seed upload");
    std::fs::write(home.path().join("kept"), b"old").expect("seed kept");
    let mut sftp = handler(home.path());

    let refused = sftp.rename(1, "upload".into(), "kept".into()).await;
    assert!(matches!(refused, Err(StatusCode::Failure)));
    assert_eq!(
        (read("upload"), read("kept")),
        (Some(b"new".to_vec()), Some(b"old".to_vec()))
    );

    sftp.rename(2, "upload".into(), "moved".into())
        .await
        .expect("rename to a free name");
    let mut names = Vec::new();
    for name in ["moved", "kept"] {
        names.extend(u32::try_from(name.len()).expect("length").to_be_bytes());
        names.extend(name.as_bytes());
    }
    sftp.extended(3, POSIX_RENAME.into(), names)
        .await
        .expect("posix rename");
    assert_eq!((read("moved"), read("kept")), (None, Some(b"new".to_vec())));

    let truncated = sftp
        .extended(4, POSIX_RENAME.into(), vec![0, 0, 0, 9])
        .await;
    assert!(matches!(truncated, Err(StatusCode::BadMessage)));
}
