use std::fs::{self, File, Permissions};
use std::os::unix::fs::PermissionsExt as _;

use pplx_space_disk_record::LocalFile;
use rustix::fs::{XattrFlags, fsetxattr};
use sha2::{Digest as _, Sha256};

use super::*;
use crate::mark::Identity;

const BYTES: &[u8] = b"the bytes of one layer";

/// Every file of these tests is there, so nothing is read from the source.
struct NoSource;

#[async_trait]
impl LayerSource for NoSource {
    async fn read(
        &self,
        _: &str,
        _: &Layer,
        _: u64,
        _: u64,
    ) -> Result<Box<dyn LayerStream>, SourceError> {
        Err(SourceError::Failed)
    }
}

/// A folder with the file of one local layer, not stored.
fn folder(digest: bool) -> (tempfile::TempDir, Layer) {
    let folder = tempfile::tempdir().unwrap();
    fs::write(folder.path().join("sealed"), BYTES).unwrap();
    let layer = Layer {
        id: Uuid::from_u128(1),
        size: BYTES.len() as u64,
        key: None,
        stored: false,
        local: Some(LocalFile {
            file: "sealed".into(),
            digest: digest.then(|| hex::encode(Sha256::digest(BYTES))),
        }),
        object: None,
    };
    (folder, layer)
}

async fn fetch(
    volume: &str,
    folder: &Path,
    layer: &Layer,
    total: Duration,
) -> Result<Vec<Fetched>, FetchError> {
    let write = WriteFile {
        id: Uuid::from_u128(2),
        parent: Some(layer.id),
        data: "write.data".into(),
        index: "write.index".into(),
    };
    let limits = Limits {
        reserve_bytes: 0,
        total,
        ..Limits::default()
    };
    let layers = std::slice::from_ref(layer);
    fetch_layers(volume, folder, layers, &write, Arc::new(NoSource), limits).await
}

#[tokio::test]
async fn files_that_are_not_read_are_under_the_total_limit_too() {
    for (digest, checked) in [(true, Checked::Marked), (false, Checked::SizeOnly)] {
        let (folder, layer) = folder(digest);
        let volume = format!("late-{digest}");
        let long = Duration::from_secs(60);
        // The first call over a file with a digest hashes and marks it.
        fetch(&volume, folder.path(), &layer, long).await.unwrap();
        let again = fetch(&volume, folder.path(), &layer, long).await.unwrap();
        assert_eq!(again[0].checked, checked);
        let side = folder.path().join(format!(".fetch-{}", Uuid::from_u128(9)));
        fs::write(&side, b"left").unwrap();

        let late = fetch(&volume, folder.path(), &layer, Duration::ZERO).await;
        let timed_out = matches!(
            late,
            Err(FetchError::Layer {
                reason: Reason::TimedOut,
                ..
            })
        );
        assert!(timed_out, "{checked:?}: {late:?}");
        assert!(side.exists(), "no look for side files after the limit");
    }
}

#[tokio::test]
async fn an_empty_list_is_under_the_total_limit_too() {
    let folder = tempfile::tempdir().unwrap();
    let write = WriteFile {
        id: Uuid::from_u128(2),
        parent: None,
        data: "write.data".into(),
        index: "write.index".into(),
    };
    let limits = Limits {
        reserve_bytes: 0,
        total: Duration::ZERO,
        ..Limits::default()
    };
    let source = Arc::new(NoSource);
    let late = fetch_layers("empty", folder.path(), &[], &write, source, limits).await;
    assert_eq!(late, Err(FetchError::TimedOut));
}

#[tokio::test]
async fn a_saved_mode_that_cannot_be_read_ends_the_call() {
    let (folder, layer) = folder(true);
    let path = folder.path().join("sealed");
    // What an interrupted rewrite of a read-only file leaves. The value is
    // too long for the read, which fails for that.
    let file = File::open(&path).unwrap();
    let name = "user.pplx.space.layer-mode";
    fsetxattr(&file, name, &[b'0'; 17], XattrFlags::empty()).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o1600)).unwrap();

    let long = Duration::from_secs(60);
    let answer = fetch("mode", folder.path(), &layer, long).await;
    let refused = matches!(
        answer,
        Err(FetchError::Layer {
            reason: Reason::Io(_),
            ..
        })
    );
    assert!(refused, "{answer:?}");
    // The same file, not a copy of it with the mode of the moment.
    let inode = |file: &File| Identity::of(file).unwrap();
    assert_eq!(inode(&File::open(&path).unwrap()), inode(&file));
}
