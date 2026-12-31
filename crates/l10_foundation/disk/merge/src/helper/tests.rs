//! The steps of the helper over real files, with a stand-in for the three
//! steps on layer files: a layer is a file of bytes, and a merged layer is
//! the bytes of the run joined.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};

use pplx_space_disk_pieces::PieceList;
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use uuid::Uuid;

use crate::{
    BuildOutcome, BuildRequest, EXIT_BAD_REQUEST, EXIT_BUILT, EXIT_FAILED, EXIT_LOW_GAIN,
    EXIT_MISMATCH, EXIT_NO_ROOM, EXIT_UNMERGEABLE, HeldBuild, HelperError, JOB_FILE, LayerFiles,
    LeastGain, MAX_LAYERS, MergedIds, SourceLayer, build_outcome, merged_file_name, output_bound,
    read_request, run_helper, write_request,
};

const OLDER: &[u8] = b"older layer;";
const NEWER: &[u8] = b"newer layer;";
const JOINED: &[u8] = b"older layer;newer layer;";
/// The merged file of the cases, whose merged id is 9.
const MERGED: &str = "merge-00000000-0000-0000-0000-000000000009.layer";
const MERGED_TMP: &str = "merge-00000000-0000-0000-0000-000000000009.layer.tmp";

fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

fn sha(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The SHA-256 of the piece list of `bytes`.
fn root(bytes: &[u8]) -> String {
    let list = PieceList::read_layer(bytes).unwrap();
    list.root()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum At {
    Open,
    Digest,
    Plan,
    Build,
    Compare,
}

struct Files {
    store: PathBuf,
    fail: Option<At>,
    mappings: u64,
    differs: bool,
    wrong_byte: bool,
    /// The build makes its target a link to `/dev/null`, which takes no sync.
    unsyncable: bool,
    /// What the layers say their virtual sizes are, in the order asked.
    virtual_sizes: Vec<u64>,
    asked: Cell<usize>,
    no_room: bool,
    held: Cell<u64>,
    digests: Cell<u32>,
    builds: Cell<u32>,
}

impl Files {
    fn check(&self, at: At) -> Result<(), String> {
        if self.fail == Some(at) {
            return Err(format!("{at:?} fails"));
        }
        Ok(())
    }
}

fn joined(run: &[PathBuf]) -> Result<Vec<u8>, String> {
    let mut all = Vec::new();
    for path in run {
        all.extend(fs::read(path).map_err(|error| error.to_string())?);
    }
    Ok(all)
}

impl LayerFiles for Files {
    type Source = PathBuf;

    fn open(&self, directory: &Path, layer: &SourceLayer) -> Result<PathBuf, String> {
        self.check(At::Open)?;
        let own = layer.file.as_ref().map(|file| directory.join(file));
        match own.filter(|path| path.exists()) {
            Some(source) => Ok(source),
            None => Ok(self.store.join(layer.key.as_ref().ok_or("no key")?)),
        }
    }

    fn digest(&self, source: &PathBuf) -> Result<String, String> {
        self.digests.set(self.digests.get() + 1);
        self.check(At::Digest)?;
        Ok(sha(&joined(std::slice::from_ref(source))?))
    }

    fn list_sha256(&self, source: &PathBuf) -> Result<Option<String>, String> {
        Ok(Some(root(&joined(std::slice::from_ref(source))?)))
    }

    fn virtual_size(&self, _source: &PathBuf) -> Result<Option<u64>, String> {
        let asked = self.asked.replace(self.asked.get() + 1);
        Ok(self.virtual_sizes.get(asked).copied())
    }

    fn build_held(
        &self,
        run: &[PathBuf],
        target: &Path,
        named: &MergedIds<'_>,
        hold: u64,
    ) -> Result<HeldBuild, String> {
        self.held.set(hold);
        if self.no_room {
            return Ok(HeldBuild::NoRoom);
        }
        self.build(run, target, named).map(|()| HeldBuild::Built)
    }

    fn plan(&self, _run: &[PathBuf]) -> Result<u64, String> {
        self.check(At::Plan)?;
        Ok(self.mappings)
    }

    fn build(&self, run: &[PathBuf], target: &Path, _named: &MergedIds<'_>) -> Result<(), String> {
        self.builds.set(self.builds.get() + 1);
        if self.unsyncable {
            return symlink("/dev/null", target).map_err(|error| error.to_string());
        }
        let mut bytes = joined(run)?;
        if self.wrong_byte
            && let Some(first) = bytes.first_mut()
        {
            *first ^= 1;
        }
        // The trait promises a path that does not exist.
        let mut file = File::create_new(target).map_err(|error| error.to_string())?;
        file.write_all(&bytes).map_err(|error| error.to_string())?;
        // A failed build leaves the part it wrote.
        self.check(At::Build)
    }

    fn equals_run(&self, run: &[PathBuf], target: &Path) -> Result<bool, String> {
        self.check(At::Compare)?;
        if self.unsyncable {
            // Nothing to read back: the case is about the step after this one.
            return Ok(true);
        }
        let built = fs::read(target).map_err(|error| error.to_string())?;
        Ok(!self.differs && built == joined(run)?)
    }
}

/// A volume directory with the older layer of the run as a file of the node,
/// and a store that has the newer one.
struct Case {
    directory: TempDir,
    store: TempDir,
    request: BuildRequest,
    files: Files,
}

fn source(n: u128, file: Option<&str>, key: Option<&str>, bytes: &[u8]) -> SourceLayer {
    SourceLayer {
        id: id(n),
        size: bytes.len() as u64,
        mappings: Some(50),
        digest: Some(sha(bytes)),
        file: file.map(str::to_owned),
        key: key.map(str::to_owned),
    }
}

impl Case {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let store = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("1.layer"), OLDER).unwrap();
        fs::write(store.path().join("key-2"), NEWER).unwrap();
        let request = BuildRequest {
            under_stands_for: Vec::new(),
            stands_for: vec![id(2)],
            directory: directory.path().to_owned(),
            run: vec![
                source(1, Some("1.layer"), None, OLDER),
                source(2, None, Some("key-2"), NEWER),
            ],
            merged: id(9),
            file: MERGED.to_owned(),
            under: Some(id(8)),
            least_gain: None,
            name_by_piece_list: false,
        };
        let files = Files {
            store: store.path().to_owned(),
            fail: None,
            mappings: 1,
            differs: false,
            wrong_byte: false,
            unsyncable: false,
            virtual_sizes: Vec::new(),
            asked: Cell::new(0),
            no_room: false,
            held: Cell::new(0),
            digests: Cell::new(0),
            builds: Cell::new(0),
        };
        Self {
            directory,
            store,
            request,
            files,
        }
    }

    fn run(&self) -> (i32, Vec<u8>) {
        let mut answer = Vec::new();
        let code = run_helper(&self.request, &self.files, &mut answer);
        (code, answer)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.directory.path().join(name)
    }

    fn leftovers(&self) -> (Option<Vec<u8>>, bool) {
        (
            fs::read(self.path(MERGED)).ok(),
            self.path(MERGED_TMP).exists(),
        )
    }

    fn reason(&self) -> String {
        let (code, answer) = self.run();
        assert_eq!(code, EXIT_FAILED);
        assert_eq!(self.leftovers(), (None, false));
        match build_outcome(Some(code), &answer) {
            BuildOutcome::Failed { reason } => reason,
            other => panic!("{other:?}"),
        }
    }

    fn assert_built(&self) {
        let (code, answer) = self.run();
        assert_eq!(code, EXIT_BUILT, "{}", String::from_utf8_lossy(&answer));
        assert_eq!(self.leftovers(), (Some(JOINED.to_vec()), false));
        let line = format!(
            "{{\"version\":1,\"outcome\":\"built\",\"size\":{},\"digest\":\"{}\"}}\n",
            JOINED.len(),
            sha(JOINED)
        );
        assert_eq!(String::from_utf8_lossy(&answer), line);
        assert_eq!(
            build_outcome(Some(code), &answer),
            BuildOutcome::Built {
                size: JOINED.len() as u64,
                digest: sha(JOINED),
            }
        );
    }
}

#[test]
fn builds_the_file_and_answers_its_size_and_digest() {
    Case::new().assert_built();
}

#[test]
fn a_failure_at_any_call_leaves_no_file_and_the_next_try_builds() {
    for at in [At::Open, At::Digest, At::Plan, At::Build, At::Compare] {
        let mut case = Case::new();
        case.request.least_gain = Some(LeastGain {
            run_mappings: 100,
            per_cent: 10,
        });
        case.files.fail = Some(at);
        let reason = case.reason();
        assert!(reason.contains(&format!("{at:?} fails")), "{reason}");
        case.files.fail = None;
        case.assert_built();
    }
}

#[test]
fn a_rename_that_fails_leaves_no_temporary_file() {
    let case = Case::new();
    let blocker = case.path(MERGED);
    fs::create_dir(&blocker).unwrap();
    fs::write(blocker.join("inside"), b"x").unwrap();
    let (code, _) = case.run();
    assert_eq!(code, EXIT_FAILED);
    assert!(!case.path(MERGED_TMP).exists());
    assert!(blocker.join("inside").exists());
    fs::remove_dir_all(&blocker).unwrap();
    case.assert_built();
}

#[test]
fn a_file_that_cannot_be_synced_is_not_put_in_place() {
    // If this sync worked, the case would show nothing.
    File::open("/dev/null").unwrap().sync_all().unwrap_err();
    let mut case = Case::new();
    case.files.unsyncable = true;
    let reason = case.reason();
    assert!(reason.contains("cannot sync the merged file"), "{reason}");
}

// Root opens a directory whatever its mode says, so run it by name as an
// ordinary user; as root it reports a skip.
#[test]
#[ignore = "requires a non-root user to be refused the open of a directory"]
fn a_directory_that_cannot_be_synced_fails_after_the_rename() {
    if !pplx_space_test_env::unprivileged_or_skip("be refused the open of a directory") {
        return;
    }
    assert_a_failed_directory_sync_fails();
}

fn assert_a_failed_directory_sync_fails() {
    let case = Case::new();
    let set_mode = |mode| {
        let permissions = fs::Permissions::from_mode(mode);
        fs::set_permissions(case.directory.path(), permissions).unwrap();
    };
    // Files can still be made and renamed there, but the directory cannot be
    // opened to sync it.
    set_mode(0o333);
    let blocked = File::open(case.directory.path()).is_err();
    let (code, answer) = case.run();
    set_mode(0o700);
    assert!(blocked, "the directory can still be opened");
    assert_eq!(code, EXIT_FAILED, "{}", String::from_utf8_lossy(&answer));
    assert_eq!(case.leftovers(), (Some(JOINED.to_vec()), false));
    // The next try replaces the file.
    case.assert_built();
}

/// Runs `test` on a thread without the capabilities that let root pass a file
/// mode, so that the mode refuses root too.
#[cfg(target_os = "linux")]
fn with_file_modes_enforced(test: fn()) {
    use rustix::thread::{CapabilitySet, capabilities, set_capabilities};
    let run = std::thread::spawn(move || {
        let mut sets = capabilities(None).unwrap();
        sets.effective
            .remove(CapabilitySet::DAC_OVERRIDE | CapabilitySet::DAC_READ_SEARCH);
        set_capabilities(None, sets).unwrap();
        test();
    });
    if let Err(panic) = run.join() {
        std::panic::resume_unwind(panic);
    }
}

/// The same rule for a run as root, where the test of it above is skipped.
#[cfg(target_os = "linux")]
#[test]
fn a_directory_that_cannot_be_synced_fails_after_the_rename_also_for_root() {
    with_file_modes_enforced(assert_a_failed_directory_sync_fails);
}

#[test]
fn each_end_has_the_exit_code_that_the_readme_gives() {
    assert_eq!(
        [
            EXIT_BUILT,
            EXIT_FAILED,
            EXIT_BAD_REQUEST,
            EXIT_MISMATCH,
            EXIT_LOW_GAIN
        ],
        [0, 1, 2, 10, 11]
    );

    assert_eq!(Case::new().run().0, 0);
    let mut failed = Case::new();
    failed.files.fail = Some(At::Build);
    assert_eq!(failed.run().0, 1);
    let mut bad_request = Case::new();
    bad_request.request.run.truncate(1);
    assert_eq!(bad_request.run().0, 2);
    let mut mismatch = Case::new();
    mismatch.files.differs = true;
    assert_eq!(mismatch.run().0, 10);
    let mut low_gain = Case::new();
    low_gain.request.least_gain = Some(LeastGain {
        run_mappings: 100,
        per_cent: 100,
    });
    assert_eq!(low_gain.run().0, 11);
}

#[test]
fn a_try_replaces_what_a_killed_process_left() {
    for (temporary, last) in [(true, false), (false, true), (true, true)] {
        let case = Case::new();
        if temporary {
            fs::write(case.path(MERGED_TMP), b"part").unwrap();
        }
        if last {
            fs::write(case.path(MERGED), b"old").unwrap();
        }
        case.assert_built();
    }
}

#[test]
fn a_difference_removes_the_new_file_and_an_older_one() {
    for wrong_byte in [false, true] {
        let mut case = Case::new();
        case.files.wrong_byte = wrong_byte;
        case.files.differs = !wrong_byte;
        fs::write(case.path(MERGED), b"old").unwrap();
        let (code, answer) = case.run();
        assert_eq!(code, EXIT_MISMATCH);
        assert_eq!(answer, b"{\"version\":1,\"outcome\":\"mismatch\"}\n");
        assert_eq!(case.leftovers(), (None, false));
        assert_eq!(build_outcome(Some(code), &answer), BuildOutcome::Mismatch);
    }
}

/// A volume may be served from its directory while the helper runs.
#[test]
fn only_the_new_file_and_its_temporary_one_are_touched() {
    for (differs, code) in [(false, EXIT_BUILT), (true, EXIT_MISMATCH)] {
        let mut case = Case::new();
        case.files.differs = differs;
        for name in [
            "write.data",
            "write.index",
            "merge-other.layer",
            "merge-other.layer.tmp",
        ] {
            fs::write(case.path(name), name).unwrap();
        }
        let others = || {
            let mut found = BTreeMap::new();
            for entry in fs::read_dir(case.directory.path()).unwrap() {
                let entry = entry.unwrap();
                let name = entry.file_name().into_string().unwrap();
                if name != MERGED && name != MERGED_TMP {
                    let inode = entry.metadata().unwrap().ino();
                    found.insert(name, (inode, fs::read(entry.path()).unwrap()));
                }
            }
            found
        };
        let before = others();
        assert_eq!(case.run().0, code);
        assert_eq!(others(), before);
    }
}

#[test]
fn a_plan_that_gains_too_little_writes_no_file() {
    // Ten per cent fewer than 100 is 90 or fewer.
    for (mappings, enough) in [(90, true), (91, false)] {
        let mut case = Case::new();
        case.files.mappings = mappings;
        case.request.least_gain = Some(LeastGain {
            run_mappings: 100,
            per_cent: 10,
        });
        if enough {
            case.assert_built();
            continue;
        }
        fs::write(case.path(MERGED), b"old").unwrap();
        let (code, answer) = case.run();
        assert_eq!(code, EXIT_LOW_GAIN);
        assert_eq!(
            answer,
            b"{\"version\":1,\"outcome\":\"low_gain\",\"mappings\":91}\n"
        );
        assert_eq!(case.files.builds.get(), 0);
        assert_eq!(case.leftovers(), (None, false));
        assert_eq!(
            build_outcome(Some(code), &answer),
            BuildOutcome::LowGain { mappings: 91 }
        );
    }
}

#[test]
fn a_layer_from_the_store_must_have_its_digest() {
    let case = Case::new();
    fs::write(case.store.path().join("key-2"), b"other bytes").unwrap();
    let reason = case.reason();
    assert!(reason.contains(&id(2).to_string()), "{reason}");

    let mut case = Case::new();
    case.request.run[1].digest = None;
    let reason = case.reason();
    assert!(reason.contains(&id(2).to_string()), "{reason}");
    assert_eq!(case.files.builds.get(), 0);
}

#[test]
fn a_layer_from_the_store_may_be_named_by_its_piece_list() {
    let mut case = Case::new();
    case.request.run[1].digest = Some(root(NEWER));
    case.assert_built();
}

#[test]
fn the_merged_layer_is_named_by_its_piece_list_when_asked() {
    let mut case = Case::new();
    case.request.name_by_piece_list = true;
    let (code, answer) = case.run();
    assert_eq!(
        build_outcome(Some(code), &answer),
        BuildOutcome::Built {
            size: JOINED.len() as u64,
            digest: root(JOINED),
        }
    );
}

#[test]
fn a_file_of_the_node_must_have_its_digest() {
    let case = Case::new();
    case.assert_built();
    assert_eq!(case.files.digests.get(), 2);

    let case = Case::new();
    fs::write(case.path("1.layer"), b"other bytes").unwrap();
    let reason = case.reason();
    assert!(reason.contains(&id(1).to_string()), "{reason}");
    assert_eq!(case.files.builds.get(), 0);
}

#[test]
fn a_request_reads_back_as_written() {
    let mut request = Case::new().request;
    request.name_by_piece_list = true;
    request.least_gain = Some(LeastGain {
        run_mappings: 100,
        per_cent: 100,
    });
    // A run that starts at the oldest layer has none under it.
    let mut oldest = Case::new().request;
    oldest.under = None;
    for request in [request, oldest, Case::new().request] {
        let mut wire = Vec::new();
        write_request(&request, &mut wire).unwrap();
        assert_eq!(read_request(&mut wire.as_slice()).unwrap(), request);
    }
}

fn refused(input: &[u8]) -> String {
    match read_request(&mut &*input) {
        Err(HelperError::BadRequest { reason }) => reason,
        other => panic!("{other:?}"),
    }
}

/// A name for the case, a change that makes the request bad, and words that
/// the refusal must hold.
type Refusal = (&'static str, fn(&mut BuildRequest), &'static str);

fn layer_without_source(request: &mut BuildRequest) {
    request.run[1].key = None;
}

const REFUSALS: &[Refusal] = &[
    ("one layer", |r| r.run.truncate(1), "run:"),
    (
        "too many layers",
        |r| {
            let one = r.run[1].clone();
            r.run = (0..MAX_LAYERS as u128)
                .map(|n| SourceLayer {
                    id: id(100 + n),
                    ..one.clone()
                })
                .collect();
        },
        "run:",
    ),
    ("an id twice", |r| r.run[1].id = id(1), "twice"),
    ("merged in the run", |r| r.merged = id(2), "merged:"),
    ("merged is under", |r| r.under = Some(id(9)), "merged:"),
    ("under in the run", |r| r.under = Some(id(1)), "under:"),
    (
        "empty file",
        |r| r.run[0].file = Some(String::new()),
        "run.file:",
    ),
    ("dot", |r| r.run[0].file = Some(".".to_owned()), "run.file:"),
    (
        "dot dot",
        |r| r.run[0].file = Some("..".to_owned()),
        "run.file:",
    ),
    (
        "slash",
        |r| r.run[0].file = Some("../1.layer".to_owned()),
        "run.file:",
    ),
    (
        "backslash",
        |r| r.run[0].file = Some("a\\b".to_owned()),
        "run.file:",
    ),
    (
        "nul",
        |r| r.run[0].file = Some("a\0b".to_owned()),
        "run.file:",
    ),
    (
        "long",
        |r| r.run[0].file = Some("a".repeat(256)),
        "run.file:",
    ),
    (
        "the merged name is a source",
        |r| r.run[0].file = Some(MERGED.to_owned()),
        "run.file:",
    ),
    (
        "the temporary name is a source",
        |r| r.run[0].file = Some(MERGED_TMP.to_owned()),
        "run.file:",
    ),
    (
        "one file for two layers",
        |r| r.run[1].file = r.run[0].file.clone(),
        "run.file: layer 00000000-0000-0000-0000-000000000002",
    ),
    (
        "one key for two layers",
        |r| r.run[0].key = r.run[1].key.clone(),
        "run.key: layer 00000000-0000-0000-0000-000000000002",
    ),
    ("neither", layer_without_source, "neither"),
    (
        "short digest",
        |r| r.run[0].digest = Some("ab".to_owned()),
        "run.digest:",
    ),
    (
        "upper case digest",
        |r| r.run[0].digest = Some("A".repeat(64)),
        "run.digest:",
    ),
    (
        "no gain",
        |r| {
            r.least_gain = Some(LeastGain {
                run_mappings: 1,
                per_cent: 0,
            });
        },
        "least_gain.per_cent:",
    ),
    (
        "over all",
        |r| {
            r.least_gain = Some(LeastGain {
                run_mappings: 1,
                per_cent: 101,
            });
        },
        "least_gain.per_cent:",
    ),
];

#[test]
fn a_bad_request_is_refused_by_the_read_and_by_the_run() {
    for (name, change, words) in REFUSALS {
        let mut case = Case::new();
        change(&mut case.request);
        let mut wire = Vec::new();
        write_request(&case.request, &mut wire).unwrap();
        let reason = refused(&wire);
        assert!(reason.contains(words), "{name}: {reason}");

        let (code, answer) = case.run();
        assert_eq!(code, EXIT_BAD_REQUEST, "{name}");
        let answer = String::from_utf8_lossy(&answer).into_owned();
        assert!(answer.contains(words), "{name}: {answer}");
        assert_eq!(case.files.builds.get(), 0, "{name}");
        assert_eq!(fs::read(case.path("1.layer")).unwrap(), OLDER, "{name}");
    }
}

#[test]
fn mappings_that_sum_past_a_u64_are_refused_before_any_file_is_touched() {
    let mut case = Case::new();
    fs::write(case.path(MERGED_TMP), b"left over").unwrap();
    case.request.run[0].mappings = Some(u64::MAX);
    case.request.run[1].mappings = Some(1);

    let (code, answer) = case.run();

    let answer = String::from_utf8_lossy(&answer).into_owned();
    assert_eq!(code, EXIT_BAD_REQUEST, "{answer}");
    assert!(answer.contains("run.mappings:"), "{answer}");
    assert_eq!(fs::read(case.path(MERGED_TMP)).unwrap(), b"left over");
    assert_eq!(case.files.builds.get(), 0);
    let mut wire = Vec::new();
    write_request(&case.request, &mut wire).unwrap();
    assert!(refused(&wire).contains("run.mappings:"));
}

#[test]
fn a_gain_with_another_sum_than_the_run_is_refused_before_any_file_is_touched() {
    let mut case = Case::new();
    fs::write(case.path(MERGED_TMP), b"left over").unwrap();
    assert_eq!(case.request.run[0].mappings, Some(50));
    assert_eq!(case.request.run[1].mappings, Some(50));
    // Above the sum of 100, and below it.
    for run_mappings in [1000, 99] {
        case.request.least_gain = Some(LeastGain {
            run_mappings,
            per_cent: 10,
        });

        let (code, answer) = case.run();

        let answer = String::from_utf8_lossy(&answer).into_owned();
        assert_eq!(code, EXIT_BAD_REQUEST, "{run_mappings}: {answer}");
        assert!(answer.contains("least_gain.run_mappings:"), "{answer}");
        assert_eq!(fs::read(case.path(MERGED_TMP)).unwrap(), b"left over");
        assert_eq!(case.files.builds.get(), 0);
        let mut wire = Vec::new();
        write_request(&case.request, &mut wire).unwrap();
        assert!(refused(&wire).contains("least_gain.run_mappings:"));
    }
}

#[test]
fn unknown_mappings_cross_the_request_and_allow_no_gain() {
    let mut case = Case::new();
    case.request.run[0].mappings = None;
    let mut wire = Vec::new();
    write_request(&case.request, &mut wire).unwrap();
    assert_eq!(read_request(&mut wire.as_slice()).unwrap(), case.request);
    case.assert_built();

    case.request.least_gain = Some(LeastGain {
        run_mappings: 50,
        per_cent: 10,
    });
    let mut wire = Vec::new();
    write_request(&case.request, &mut wire).unwrap();
    assert!(refused(&wire).contains("least_gain: "));
}

#[test]
fn mappings_that_sum_to_the_largest_u64_are_accepted() {
    let mut case = Case::new();
    case.request.run[0].mappings = Some(u64::MAX - 1);
    case.request.run[1].mappings = Some(1);
    case.request.least_gain = Some(LeastGain {
        run_mappings: u64::MAX,
        per_cent: 10,
    });
    case.assert_built();
}

#[test]
fn the_file_of_a_request_is_that_of_its_merged_layer() {
    for file in [JOB_FILE.to_owned(), merged_file_name(id(7))] {
        let mut case = Case::new();
        fs::write(case.path(JOB_FILE), b"the job").unwrap();
        case.request.file = file;
        let mut wire = Vec::new();
        write_request(&case.request, &mut wire).unwrap();
        assert_eq!(refused(&wire), "file: not the name of the merged layer");
        let (code, _) = case.run();
        assert_eq!(code, EXIT_BAD_REQUEST);
        assert_eq!(fs::read(case.path(JOB_FILE)).unwrap(), b"the job");
    }
}

#[test]
fn a_request_of_another_shape_is_refused() {
    let mut wire = Vec::new();
    write_request(&Case::new().request, &mut wire).unwrap();
    let text = String::from_utf8(wire).unwrap();
    for (from, to, words) in [
        ("\"version\":1", "\"version\":2", "version"),
        ("\"version\":1", "\"version\":1,\"extra\":0", "extra"),
        ("\"size\":12", "\"size\":12,\"more\":0", "more"),
    ] {
        assert!(text.contains(from), "{text}");
        let reason = refused(text.replacen(from, to, 1).as_bytes());
        assert!(reason.contains(words), "{reason}");
    }
    let mut long = text.clone().into_bytes();
    long.resize(4 * 1024 * 1024, b' ');
    read_request(&mut long.as_slice()).unwrap();
    long.push(b' ');
    let reason = refused(&long);
    assert!(reason.contains("longer than"), "{reason}");
}

#[test]
fn a_directory_that_is_not_there_is_a_bad_request() {
    let mut case = Case::new();
    case.request.directory = case.path("none");
    let (code, answer) = case.run();
    assert_eq!(code, EXIT_BAD_REQUEST);
    assert!(String::from_utf8_lossy(&answer).contains("directory:"));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Says {
    Built,
    Mismatch,
    LowGain,
    Nothing,
}

#[test]
fn an_outcome_needs_the_exit_code_and_the_answer_to_agree() {
    let digest = "a".repeat(64);
    let built =
        format!("{{\"version\":1,\"outcome\":\"built\",\"size\":5,\"digest\":\"{digest}\"}}\n");
    let mismatch = "{\"version\":1,\"outcome\":\"mismatch\"}\n";
    let low_gain = "{\"version\":1,\"outcome\":\"low_gain\",\"mappings\":7}\n";
    let failed = "{\"version\":1,\"outcome\":\"failed\",\"reason\":\"no space\"}\n";
    let answers = [
        (String::new(), Says::Nothing),
        (built.clone(), Says::Built),
        (mismatch.to_owned(), Says::Mismatch),
        (low_gain.to_owned(), Says::LowGain),
        (failed.to_owned(), Says::Nothing),
        ("not an answer\n".to_owned(), Says::Nothing),
        (built.replace(&digest, "abc"), Says::Nothing),
        // The last line that is not empty counts.
        (format!("{built}{mismatch}\n"), Says::Mismatch),
        (format!("{mismatch}{built}"), Says::Built),
        (
            built.replace("\"version\":1", "\"version\":2"),
            Says::Nothing,
        ),
    ];
    let codes = [
        None,
        Some(0),
        Some(1),
        Some(2),
        Some(10),
        Some(11),
        Some(137),
    ];
    for code in codes {
        for (answer, says) in &answers {
            let outcome = build_outcome(code, answer.as_bytes());
            let expected = match (code, says) {
                (Some(0), Says::Built) => Some(BuildOutcome::Built {
                    size: 5,
                    digest: digest.clone(),
                }),
                (Some(10), Says::Mismatch) => Some(BuildOutcome::Mismatch),
                (Some(11), Says::LowGain) => Some(BuildOutcome::LowGain { mappings: 7 }),
                _ => None,
            };
            if let Some(expected) = expected {
                assert_eq!(outcome, expected, "{code:?} {answer}");
                continue;
            }
            let BuildOutcome::Failed { reason } = outcome else {
                panic!("{code:?} {answer}: {outcome:?}");
            };
            let named = code.map_or("no exit code".to_owned(), |code| format!("code {code}"));
            assert!(reason.contains(&named), "{reason}");
            if answer == failed {
                assert!(reason.contains("no space"), "{reason}");
            }
        }
    }
}

#[test]
fn an_answer_that_is_too_long_counts_for_nothing() {
    let mut answer = vec![b'\n'; 64 * 1024];
    answer.extend_from_slice(b"{\"version\":1,\"outcome\":\"mismatch\"}");
    assert!(matches!(
        build_outcome(Some(EXIT_MISMATCH), &answer),
        BuildOutcome::Failed { .. }
    ));
}

#[test]
fn a_reason_is_one_short_line() {
    struct Loud;
    impl LayerFiles for Loud {
        type Source = ();
        fn open(&self, _: &Path, _: &SourceLayer) -> Result<(), String> {
            Err("\n\u{e9}".repeat(1000))
        }
        fn digest(&self, (): &()) -> Result<String, String> {
            Err(String::new())
        }
        fn plan(&self, _: &[()]) -> Result<u64, String> {
            Err(String::new())
        }
        fn build(&self, _: &[()], _: &Path, _: &MergedIds<'_>) -> Result<(), String> {
            Err(String::new())
        }
        fn equals_run(&self, _: &[()], _: &Path) -> Result<bool, String> {
            Err(String::new())
        }
    }
    let case = Case::new();
    let mut answer = Vec::new();
    assert_eq!(run_helper(&case.request, &Loud, &mut answer), EXIT_FAILED);
    let value: serde_json::Value = serde_json::from_slice(&answer).unwrap();
    let reason = value["reason"].as_str().unwrap();
    assert!(
        reason.len() <= 512 && reason.len() > 500,
        "{}",
        reason.len()
    );
    assert!(!reason.chars().any(char::is_control));
}

#[test]
fn an_answer_that_cannot_be_written_is_a_failure() {
    struct Closed;
    impl Write for Closed {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::ErrorKind::BrokenPipe.into())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let case = Case::new();
    assert_eq!(
        run_helper(&case.request, &case.files, &mut Closed),
        EXIT_FAILED
    );
}

#[test]
fn a_run_that_can_never_be_merged_is_answered_as_such() {
    for sizes in [[512, 1024], [0, 0]] {
        let mut case = Case::new();
        case.files.virtual_sizes = sizes.to_vec();
        let mut answer = Vec::new();

        let code = run_helper(&case.request, &case.files, &mut answer);

        assert_eq!(code, EXIT_UNMERGEABLE, "{sizes:?}");
        assert_eq!(case.files.builds.get(), 0);
        assert_eq!(case.leftovers(), (None, false));
        let outcome = build_outcome(Some(code), &answer);
        assert!(
            matches!(&outcome, BuildOutcome::Unmergeable { reason } if reason.contains("virtual size")),
            "{outcome:?}"
        );
    }
}

#[test]
fn the_build_holds_the_bound_of_the_merged_file_or_says_no_room() {
    // The files of the two layers, 16 bytes for each of 50 mappings of each,
    // and 64 KiB. A layer of unknown mappings counts its file twice.
    let (older, newer) = (OLDER.len() as u64, NEWER.len() as u64);
    for (mappings, index) in [(Some(50), 800), (None, older)] {
        let mut case = Case::new();
        case.request.run[0].mappings = mappings;
        let mut answer = Vec::new();
        assert_eq!(
            run_helper(&case.request, &case.files, &mut answer),
            EXIT_BUILT
        );
        let newer_index = 800;
        let held = older + index + newer + newer_index + (64 << 10);
        assert_eq!(case.files.held.get(), held, "{mappings:?}");
        assert_eq!(output_bound(&case.request.run), held, "{mappings:?}");
    }

    let mut case = Case::new();
    case.files.no_room = true;
    let mut answer = Vec::new();
    let code = run_helper(&case.request, &case.files, &mut answer);
    assert_eq!(code, EXIT_NO_ROOM);
    assert_eq!(case.leftovers(), (None, false));
    let outcome = build_outcome(Some(code), &answer);
    assert!(
        matches!(outcome, BuildOutcome::NoRoom { .. }),
        "{outcome:?}"
    );
}
