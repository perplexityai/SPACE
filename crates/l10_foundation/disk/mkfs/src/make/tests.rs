use std::{
    fs::{self, File},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    process::{Child, Command},
    thread,
    time::Duration,
};

use tempfile::TempDir;

use super::*;
use crate::{
    Asked, NewWriteFile, ReadBack, Served, Tool, bounded,
    child::tests::{hold_clock, move_clock_to, sleeper, stand_in, state, tool, wait_for},
    superblock,
};

const SIZE: u64 = 128 << 20;
const UUID: Uuid = Uuid::from_u128(0x0192_f0c0_1111_7222_8333_4444_5555_6666);

struct Image {
    dir: TempDir,
    path: PathBuf,
    file: File,
}

fn image(size: u64) -> Image {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("image");
    let file = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    file.set_len(size).unwrap();
    Image { dir, path, file }
}

fn wanted() -> Wanted {
    Wanted {
        uuid: UUID,
        root_uid: 1234,
        root_gid: 5678,
        mke2fs: tool("mkfs.ext4"),
        e2fsck: tool("e2fsck"),
        time_limit: Duration::from_secs(60),
    }
}

const OWNER_TAG: u64 = 0x1122_3344_5566_7788;

fn new_write_file(image: &Image, size: u64) -> NewWriteFile {
    NewWriteFile::of_a_new_make_serve(&image.path, 259, 7, 7, size, OWNER_TAG)
}

const SERVED: Served = Served {
    major: 259,
    minor: 7,
    device_id: 7,
    owner_tag: OWNER_TAG,
};

/// Stands in for the device number of the path: an image has none.
fn number_asked_for(_: &Path) -> Option<u64> {
    Some(libc::makedev(259, 7))
}

/// Makes with a serve and a path that answer as given.
fn make_while(
    image: &Image,
    wanted: &Wanted,
    mut ask: impl FnMut() -> Option<Served>,
    mut number_at: impl FnMut(&Path) -> Option<u64>,
) -> Result<Made, MkfsError> {
    let file = new_write_file(image, SIZE);
    let serve = Serve {
        file: &file,
        ask: &mut ask,
        number_at: &mut number_at,
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    make_and_read_back(&image.file, serve, wanted, deadline, Child::kill)
}

fn make(image: &Image, size: u64, wanted: &Wanted, limit: Duration) -> Result<Made, MkfsError> {
    let file = new_write_file(image, size);
    let serve = Serve {
        file: &file,
        ask: &mut || Some(SERVED),
        number_at: &mut number_asked_for,
    };
    make_and_read_back(
        &image.file,
        serve,
        wanted,
        Instant::now() + limit,
        Child::kill,
    )
}

/// Makes with a serve whose last answer comes `after` the deadline, or that
/// before it.
fn make_with_last_answer(after_deadline: bool) -> Result<Made, MkfsError> {
    let image = image(SIZE);
    let file = new_write_file(&image, SIZE);
    let deadline = Instant::now() + Duration::from_secs(5);
    let answered_at = if after_deadline {
        deadline + Duration::from_millis(10)
    } else {
        deadline - Duration::from_secs(2)
    };
    let mut asked = 0;
    let serve = Serve {
        file: &file,
        ask: &mut || {
            asked += 1;
            if asked == 2 {
                move_clock_to(answered_at);
            }
            Some(SERVED)
        },
        number_at: &mut number_asked_for,
    };
    make_and_read_back(&image.file, serve, &wanted(), deadline, Child::kill)
}

#[test]
fn a_last_answer_after_the_limit_is_not_made() {
    let result = make_with_last_answer(true);

    assert!(
        matches!(result, Err(MkfsError::TimedOut(Tool::E2fsck))),
        "{result:?}"
    );
}

#[test]
fn a_last_answer_just_inside_the_limit_is_made() {
    let result = make_with_last_answer(false);

    assert!(result.is_ok(), "{result:?}");
}

fn changed_answers() -> [Option<Served>; 5] {
    [
        None,
        Some(Served {
            owner_tag: OWNER_TAG + 1,
            ..SERVED
        }),
        Some(Served {
            major: 260,
            ..SERVED
        }),
        Some(Served { minor: 8, ..SERVED }),
        Some(Served {
            device_id: 8,
            ..SERVED
        }),
    ]
}

fn superblock_of(image: &Image) -> Vec<u8> {
    let mut start = vec![0; 2048];
    image.file.read_exact_at(&mut start, 0).unwrap();
    start
}

#[test]
fn makes_the_file_system_asked_for_on_a_regular_file() {
    let image = image(SIZE);

    let made = make(&image, SIZE, &wanted(), Duration::from_secs(60)).unwrap();

    assert_eq!(
        made,
        Made {
            blocks: SIZE / 4096
        }
    );
    let start = superblock_of(&image);
    let word = |at: usize| u32::from_le_bytes(start[1024 + at..][..4].try_into().unwrap());
    // has_journal ext_attr resize_inode dir_index
    assert_eq!(word(0x5C), 0x3C);
    // filetype extent 64bit flex_bg
    assert_eq!(word(0x60), 0x2C2);
    // sparse_super large_file huge_file dir_nlink extra_isize metadata_csum
    assert_eq!(word(0x64), 0x46B);
    let root = Command::new(tool("debugfs"))
        .args(["-R", "stat <2>"])
        .arg(&image.path)
        .output()
        .unwrap();
    let root = String::from_utf8(root.stdout).unwrap();
    let owner: Vec<&str> = root
        .lines()
        .find(|line| line.starts_with("User:"))
        .unwrap()
        .split_whitespace()
        .take(4)
        .collect();
    assert_eq!(owner, ["User:", "1234", "Group:", "5678"]);
}

#[test]
fn a_start_that_is_not_zero_is_refused_and_nothing_is_written() {
    let image = image(SIZE);
    image.file.write_all_at(&[1], (1 << 20) - 1).unwrap();
    let before = fs::read(&image.path).unwrap();

    let refused = make(&image, SIZE, &wanted(), Duration::from_secs(60));

    assert!(
        matches!(refused, Err(MkfsError::NotZero { offset: 0xF_FFFF })),
        "{refused:?}"
    );
    assert!(fs::read(&image.path).unwrap() == before);
}

/// The limit of the checks, kept here so that it is not forgotten: only the
/// type the caller passes stands between old bytes and a made file system.
#[test]
fn old_bytes_behind_the_first_mib_are_not_seen_by_any_check() {
    let image = image(SIZE);
    let junk = vec![0xA5; 1 << 20];
    for at in (1..SIZE >> 20).map(|mib| mib << 20) {
        image.file.write_all_at(&junk, at).unwrap();
    }

    make(&image, SIZE, &wanted(), Duration::from_secs(60)).unwrap();
}

#[test]
fn a_tool_that_exits_with_0_and_makes_nothing_is_not_made() {
    let image = image(SIZE);
    let mut wanted = wanted();
    wanted.mke2fs = PathBuf::from("/bin/true");

    let result = make(&image, SIZE, &wanted, Duration::from_secs(60));

    assert!(
        matches!(result, Err(MkfsError::NotReadBack(ReadBack::Magic))),
        "{result:?}"
    );
}

#[test]
fn a_read_back_with_another_uuid_or_block_count_is_refused() {
    let made = image(SIZE);
    make(&made, SIZE, &wanted(), Duration::from_secs(60)).unwrap();
    let start = superblock_of(&made);

    assert_eq!(
        superblock::judge(&start, Uuid::from_u128(1), SIZE),
        Err(ReadBack::Uuid)
    );
    let mut high = start.clone();
    high[1024 + 0x150] = 1;
    assert_eq!(
        superblock::judge(&high, UUID, SIZE),
        Err(ReadBack::BlockCount {
            found: (1 << 32) + SIZE / 4096,
            wanted: SIZE / 4096
        })
    );
    let mut unclean = start;
    unclean[1024 + 0x3A] = 0;
    assert_eq!(
        superblock::judge(&unclean, UUID, SIZE),
        Err(ReadBack::State)
    );

    // mke2fs leaves off a last block group of one block.
    let odd = image(SIZE + 4096);
    let result = make(&odd, SIZE + 4096, &wanted(), Duration::from_secs(60));
    assert!(
        matches!(
            result,
            Err(MkfsError::NotReadBack(ReadBack::BlockCount { .. }))
        ),
        "{result:?}"
    );
}

#[test]
fn a_failed_tool_is_its_own_error() {
    let image = image(SIZE);
    let mut bad_make = wanted();
    bad_make.mke2fs = stand_in(image.dir.path(), "mke2fs", "echo no room >&2\nexit 1");
    let mut bad_check = wanted();
    bad_check.e2fsck = stand_in(image.dir.path(), "e2fsck", "echo bad inode\nexit 4");

    let result = make(&image, SIZE, &bad_make, Duration::from_secs(60));
    assert!(
        matches!(&result, Err(MkfsError::MakeFailed { output, .. }) if output == "no room"),
        "{result:?}"
    );
    let result = make(&image, SIZE, &bad_check, Duration::from_secs(60));
    assert!(
        matches!(&result, Err(MkfsError::CheckFailed { output, .. }) if output == "bad inode"),
        "{result:?}"
    );
}

#[test]
fn each_tool_is_killed_at_the_time_limit() {
    // Side by side, so that the test waits for one limit only.
    thread::scope(|scope| {
        for tool in [Tool::Mke2fs, Tool::E2fsck] {
            scope.spawn(move || {
                let image = image(SIZE);
                let (program, pid) = sleeper(image.dir.path(), 30);
                let mut wanted = wanted();
                match tool {
                    Tool::Mke2fs => wanted.mke2fs = program,
                    Tool::E2fsck => wanted.e2fsck = program,
                }

                let result = make(&image, SIZE, &wanted, Duration::from_millis(1500));

                assert!(
                    matches!(result, Err(MkfsError::TimedOut(ran)) if ran == tool),
                    "{result:?}"
                );
                assert_eq!(state(&pid), None);
            });
        }
    });
}

/// Runs the work as the public call does, with a kill that does nothing: the
/// tool is then like one the kernel cannot stop yet. It runs until the test
/// releases it, or for about a minute if the test fails first.
fn unkillable(dir: &Path) -> (MkfsError, PathBuf, PathBuf) {
    let image = image(SIZE);
    let pid = dir.join("pid");
    let release = dir.join("release");
    let program = stand_in(
        dir,
        "held",
        &format!(
            "PATH=/usr/bin:/bin\necho $$ > '{0}.new' && mv '{0}.new' '{0}'\nn=0\n\
             while [ ! -e '{1}' ] && [ $n -lt 6000 ]; do sleep 0.01; n=$((n+1)); done",
            pid.display(),
            release.display()
        ),
    );
    let mut wanted = wanted();
    wanted.mke2fs = program;
    let error = bounded(Duration::from_millis(1200), move || {
        let deadline = Instant::now() + Duration::from_secs(1);
        let file = new_write_file(&image, SIZE);
        let serve = Serve {
            file: &file,
            ask: &mut || Some(SERVED),
            number_at: &mut number_asked_for,
        };
        make_and_read_back(&image.file, serve, &wanted, deadline, |_| Ok(()))
    })
    .expect_err("the tool is still held");
    (error, pid, release)
}

#[test]
fn a_tool_that_does_not_go_is_handed_back_and_reaped_later() {
    let dir = TempDir::new().unwrap();

    let (error, pid, release) = unkillable(dir.path());

    let MkfsError::NotKnownStillRunning(mut running) = error else {
        panic!("{error:?}");
    };
    assert!(!running.child_ended());
    assert!(state(&pid).is_some());
    fs::write(release, "").unwrap();
    wait_for("the tool to end", || running.child_ended());
    assert_eq!(state(&pid), None);
}

#[test]
fn a_tool_is_reaped_when_the_handle_is_dropped() {
    let dir = TempDir::new().unwrap();

    let (error, pid, release) = unkillable(dir.path());
    assert!(state(&pid).is_some());
    drop(error);
    assert!(state(&pid).is_some());
    fs::write(release, "").unwrap();

    wait_for("the tool to be reaped", || state(&pid).is_none());
}

#[test]
fn a_serve_that_changed_before_mke2fs_is_refused_and_nothing_is_written() {
    let image = image(SIZE);

    for answer in changed_answers() {
        let result = make_while(&image, &wanted(), || answer, number_asked_for);

        assert!(
            matches!(result, Err(MkfsError::NotStillServed { at: Asked::BeforeMake, served }) if served == answer),
            "{result:?}"
        );
    }
    for number in [None, Some(libc::makedev(259, 8))] {
        let result = make_while(&image, &wanted(), || Some(SERVED), |_| number);

        assert!(
            matches!(
                result,
                Err(MkfsError::PathChanged {
                    at: Asked::BeforeMake
                })
            ),
            "{result:?}"
        );
    }
    assert!(fs::read(&image.path).unwrap().iter().all(|byte| *byte == 0));
}

#[test]
fn a_serve_that_changed_during_the_make_is_not_made() {
    for answer in changed_answers() {
        let image = image(SIZE);
        let checked = image.dir.path().join("checked");
        let mut wanted = wanted();
        let body = format!(
            "[ \"$1\" = -V ] || : > '{}'\nexec '{}' \"$@\"",
            checked.display(),
            wanted.e2fsck.display()
        );
        wanted.e2fsck = stand_in(image.dir.path(), "e2fsck", &body);
        let mut asked = Vec::new();

        let result = make_while(
            &image,
            &wanted,
            || {
                asked.push(checked.exists());
                if asked.len() == 1 {
                    Some(SERVED)
                } else {
                    answer
                }
            },
            number_asked_for,
        );

        assert!(
            matches!(result, Err(MkfsError::NotStillServed { at: Asked::BeforeMade, served }) if served == answer),
            "{result:?}"
        );
        // The second question comes after e2fsck has run.
        assert_eq!(asked, [false, true]);
    }
}

#[test]
fn a_path_that_changed_during_the_make_is_not_made() {
    for number in [None, Some(libc::makedev(259, 8))] {
        let image = image(SIZE);
        let mut asked = 0;

        let result = make_while(
            &image,
            &wanted(),
            || Some(SERVED),
            |path| {
                asked += 1;
                if asked == 1 {
                    number_asked_for(path)
                } else {
                    number
                }
            },
        );

        assert!(
            matches!(
                result,
                Err(MkfsError::PathChanged {
                    at: Asked::BeforeMade
                })
            ),
            "{result:?}"
        );
    }
}

fn try_tools(args: &[String]) -> Result<(), MkfsError> {
    let deadline = Instant::now() + Duration::from_secs(60);
    check_tools(&wanted(), SIZE, args, deadline, Child::kill)
}

#[test]
fn mke2fs_must_know_every_feature_and_extended_option() {
    let real = mke2fs_args(&wanted());
    try_tools(&real).unwrap();

    for (known, unknown) in [
        ("metadata_csum", "metadata_csum,no_such_feature"),
        ("nodiscard", "nodiscard,no_such_word"),
    ] {
        let args = real.clone().map(|arg| arg.replace(known, unknown));
        let name = unknown.split(',').nth(1).unwrap();

        let result = try_tools(&args);

        assert!(
            matches!(&result, Err(MkfsError::ToolRefused { tool: Tool::Mke2fs, output, .. }) if output.contains(name)),
            "{result:?}"
        );
    }
}

#[test]
fn a_read_back_with_other_features_is_refused() {
    let made = image(SIZE);
    make(&made, SIZE, &wanted(), Duration::from_secs(60)).unwrap();
    let start = superblock_of(&made);
    superblock::judge(&start, UUID, SIZE).unwrap();

    // The compat, incompat and read-only compat feature words.
    for word in [0x5C, 0x60, 0x64] {
        let at = 1024 + word;
        let mut one_more = start.clone();
        one_more[at + 3] ^= 0x80;
        let mut one_fewer = start.clone();
        one_fewer[at] &= one_fewer[at] - 1;

        for superblock in [one_more, one_fewer] {
            let result = superblock::judge(&superblock, UUID, SIZE);

            assert!(
                matches!(&result, Err(error) if error.to_string().starts_with("other features")),
                "{word:#x}: {result:?}"
            );
        }
    }
}

fn helper_file() -> NewWriteFile {
    NewWriteFile::of_a_new_make_serve("/dev/ublkb7", 259, 7, 7, 1 << 30, OWNER_TAG)
}

fn helper_wanted(time_limit: Duration) -> Wanted {
    Wanted {
        uuid: UUID,
        root_uid: 1000,
        root_gid: 1001,
        mke2fs: "/usr/sbin/mke2fs".into(),
        e2fsck: "/usr/sbin/e2fsck".into(),
        time_limit,
    }
}

#[test]
fn a_helper_gets_the_make_as_asked_and_a_serve_changed_meanwhile_is_not_made() {
    hold_clock();
    let wanted = helper_wanted(Duration::from_secs(9));
    let served = std::cell::Cell::new(Some(SERVED));
    let made = crate::make_in_helper(
        helper_file(),
        wanted.clone(),
        || served.get(),
        |call| {
            let (given, asked) = crate::helper::parse(&call.args).unwrap();
            assert_eq!(format!("{given:?}"), format!("{:?}", helper_file()));
            assert_eq!(format!("{asked:?}"), format!("{wanted:?}"));
            served.set(None);
            Ok(Made { blocks: 1 })
        },
    );
    assert!(matches!(
        made,
        Err(MkfsError::NotStillServed {
            at: Asked::BeforeMade,
            ..
        })
    ));

    let made = crate::make_in_helper(
        helper_file(),
        wanted,
        || None,
        |_| panic!("a helper was started for a serve that is gone"),
    );
    assert!(matches!(
        made,
        Err(MkfsError::NotStillServed {
            at: Asked::BeforeMake,
            ..
        })
    ));
}

#[test]
fn a_late_answer_for_a_helper_make_is_not_made() {
    let limit = Duration::from_secs(5);
    let made = crate::make_in_helper(
        helper_file(),
        helper_wanted(limit),
        || Some(SERVED),
        |_| {
            move_clock_to(crate::child::now() + limit);
            Ok(Made { blocks: 1 })
        },
    );
    assert!(
        matches!(made, Err(MkfsError::TimedOut(Tool::E2fsck))),
        "{made:?}"
    );
}

#[test]
fn the_time_limit_of_a_helper_make_reads_back_in_range() {
    let day = Duration::from_secs(24 * 60 * 60);
    let cases = [
        (Duration::MAX, day, day),
        (
            Duration::from_micros(1),
            Duration::from_micros(1),
            Duration::from_micros(1),
        ),
    ];
    hold_clock();
    for (wanted, limit, read) in cases {
        let mut seen = None;
        // The short limit has passed by the answer, so the result is not looked at.
        let _ = crate::make_in_helper(
            helper_file(),
            helper_wanted(wanted),
            || Some(SERVED),
            |call| {
                let parsed = crate::helper::parse(&call.args);
                seen = Some((call.limit, parsed.map(|(_, wanted)| wanted.time_limit)));
                Ok(Made { blocks: 1 })
            },
        );
        assert_eq!(seen, Some((limit, Some(read))), "{wanted:?}");
    }
}

/// Makes on the image as the helper does, with a caller that answers its ask as
/// `told` says. Returns how often it asked.
fn make_as_helper(
    image: &Image,
    told: Option<bool>,
    go: &Path,
    wait: Duration,
) -> (Result<Made, MkfsError>, u32) {
    let mut asked = 0;
    let still_served =
        crate::helper::serve_by_asking(SERVED, go.to_owned(), Instant::now() + wait, || {
            asked += 1;
            assert_eq!(superblock_of(image), [0; 2048], "written before the ask");
            if let Some(write) = told {
                crate::tell_helper(go, write).unwrap();
            }
        });
    let made = make_while(image, &wanted(), still_served, number_asked_for);
    (made, asked)
}

fn refused_before_mke2fs(made: &Result<Made, MkfsError>) -> bool {
    matches!(
        made,
        Err(MkfsError::NotStillServed {
            at: Asked::BeforeMake,
            served: None,
        })
    )
}

#[test]
fn a_helper_writes_nothing_until_it_is_told_to() {
    let cases = [
        (Some(true), Duration::from_secs(60)),
        (Some(false), Duration::from_secs(60)),
        (None, Duration::from_millis(200)),
    ];
    for (told, wait) in cases {
        let image = image(SIZE);
        let go = image.dir.path().join("go");
        let (made, asked) = make_as_helper(&image, told, &go, wait);
        assert_eq!(asked, 1, "{told:?}");
        if told == Some(true) {
            assert!(made.is_ok(), "{made:?}");
        } else {
            assert!(refused_before_mke2fs(&made), "{told:?}: {made:?}");
            assert_eq!(superblock_of(&image), [0; 2048], "{told:?}");
        }
    }
}

#[test]
fn a_go_that_is_there_before_the_ask_is_no_go() {
    let image = image(SIZE);
    let go = image.dir.path().join("go");
    crate::tell_helper(&go, true).unwrap();
    let (made, asked) = make_as_helper(&image, None, &go, Duration::from_secs(60));
    assert!(refused_before_mke2fs(&made), "{made:?}");
    assert_eq!(asked, 0);
    assert_eq!(superblock_of(&image), [0; 2048]);
}

#[test]
fn a_helper_that_asked_writes_only_on_a_whole_go() {
    let dir = tempfile::tempdir().unwrap();
    let cases: [(Option<&str>, bool); 4] = [
        (Some("go\n"), true),
        (Some("no\n"), false),
        (Some("go"), false),
        (None, false),
    ];
    for (number, (said, write)) in cases.into_iter().enumerate() {
        let go = dir.path().join(number.to_string());
        if let Some(said) = said {
            fs::write(&go, said).unwrap();
        }
        let deadline = Instant::now() + Duration::from_millis(200);
        assert_eq!(
            crate::helper::told_to_write(&go, deadline),
            write,
            "{said:?}"
        );
    }
}

#[test]
fn what_a_helper_said_reads_as_its_answer() {
    let held = "failed the time limit passed and a tool still holds the device\n";
    for before in ["", "ask\n"] {
        let read = |line: &str| crate::helper_answer(format!("{before}{line}").as_bytes(), || true);
        assert!(matches!(read("made 7\n"), Some(Ok(Made { blocks: 7 }))));
        assert!(
            matches!(read("failed why\n"), Some(Err(MkfsError::InHelper(why))) if why == "why")
        );
        assert!(matches!(
            read(held),
            Some(Err(MkfsError::NotKnownStillRunning(_)))
        ));
        assert!(read("made 7").is_none());
    }
    assert!(crate::helper_answer(b"ask\n", || true).is_none());
    assert!(crate::helper_asks(b"ask\n"));
    assert!(!crate::helper_asks(b"ask"));
    assert!(!crate::helper_asks(b"made 7\n"));

    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go");
    crate::tell_helper(&go, false).unwrap();
    assert!(crate::tell_helper(&go, true).is_err());
    assert_eq!(fs::read(&go).unwrap(), b"no\n");
}

#[test]
fn a_held_tool_of_a_helper_is_still_running_until_the_helper_exits() {
    let gone = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = gone.clone();
    let made = crate::make_in_helper(
        helper_file(),
        helper_wanted(Duration::from_secs(9)),
        || Some(SERVED),
        |_| {
            let exited = move || seen.load(std::sync::atomic::Ordering::Relaxed);
            let said = b"ask\nfailed the time limit passed and a tool still holds the device\n";
            crate::helper_answer(said, exited).unwrap()
        },
    );
    let Err(MkfsError::NotKnownStillRunning(mut tool)) = made else {
        panic!("{made:?}");
    };
    assert!(!tool.child_ended());
    gone.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(tool.child_ended());
}

#[test]
fn a_go_read_after_the_deadline_is_no_go() {
    let dir = tempfile::tempdir().unwrap();
    let go = dir.path().join("go");
    crate::tell_helper(&go, true).unwrap();
    assert!(!crate::helper::told_to_write(&go, Instant::now()));
}

#[test]
fn a_helper_is_not_started_once_the_first_ask_used_up_the_limit() {
    let limit = Duration::from_secs(5);
    let made = crate::make_in_helper(
        helper_file(),
        helper_wanted(limit),
        || {
            move_clock_to(crate::child::now() + limit);
            Some(SERVED)
        },
        |_| panic!("a helper was started after the limit"),
    );
    assert!(
        matches!(made, Err(MkfsError::TimedOut(Tool::Mke2fs))),
        "{made:?}"
    );
}

#[test]
fn a_helper_gets_only_what_is_left_of_the_limit() {
    let mut asked = 0;
    let mut seen = None;
    let made = crate::make_in_helper(
        helper_file(),
        helper_wanted(Duration::from_secs(60)),
        || {
            asked += 1;
            if asked == 1 {
                move_clock_to(crate::child::now() + Duration::from_secs(40));
            }
            Some(SERVED)
        },
        |call| {
            let parsed = crate::helper::parse(&call.args);
            seen = parsed.map(|(_, wanted)| (call.limit, wanted.time_limit));
            Ok(Made { blocks: 1 })
        },
    );
    assert!(made.is_ok(), "{made:?}");
    let (runner, helper) = seen.unwrap();
    let left = Duration::from_secs(10)..=Duration::from_secs(20);
    assert!(left.contains(&runner), "{runner:?}");
    assert!(left.contains(&helper), "{helper:?}");
}

/// The limit that a helper reads when it starts `late` after its caller.
fn read_by_a_helper_that_starts(late: Duration, limit: Duration) -> Duration {
    let mut read = None;
    let _ = crate::make_in_helper(
        helper_file(),
        helper_wanted(limit),
        || Some(SERVED),
        |call| {
            move_clock_to(crate::child::now() + late);
            read = crate::helper::parse(&call.args).map(|(_, wanted)| wanted.time_limit);
            Ok(Made { blocks: 1 })
        },
    );
    read.unwrap()
}

#[test]
fn a_helper_that_starts_late_has_only_what_is_left() {
    let limit = Duration::from_secs(60);
    let read = read_by_a_helper_that_starts(Duration::from_secs(40), limit);
    let left = Duration::from_secs(10)..=Duration::from_secs(20);
    assert!(left.contains(&read), "{read:?}");

    let read = read_by_a_helper_that_starts(limit, limit);
    assert_eq!(read, Duration::ZERO);
}

#[test]
fn a_limit_under_a_millisecond_is_not_rounded_up_for_a_helper() {
    hold_clock();
    let limit = Duration::from_micros(500);
    assert_eq!(read_by_a_helper_that_starts(Duration::ZERO, limit), limit);
}
