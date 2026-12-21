use std::fmt::Debug;
use std::mem::{align_of, offset_of, size_of};

use super::*;

/// What a C compiler reports for the mirrored header: every constant's value
/// and every struct's size, alignment, field offsets and field sizes.
const EXPECTED: &str = include_str!("expected-v6.18.txt");
const SOURCE: &str = include_str!("lib.rs");

/// Names each constant once, with its Rust type. The value in the record
/// comes from the crate.
macro_rules! constants {
    ($($name:ident: $ty:ty,)*) => {
        #[expect(clippy::cast_sign_loss, reason = "a negative value is recorded as its 64-bit two's complement")]
        fn constant_records() -> Vec<String> {
            vec![$(format!("const {} 0x{:016x}", stringify!($name), $name as i64 as u64)),*]
        }

        #[test]
        fn constant_types() {
            $(const _: $ty = $name;)*
            assert_eq!([$(stringify!($name)),*].len(), 46);
        }
    };
}

constants! {
    UBLK_CMD_GET_QUEUE_AFFINITY: u32,
    UBLK_CMD_GET_DEV_INFO: u32,
    UBLK_CMD_ADD_DEV: u32,
    UBLK_CMD_DEL_DEV: u32,
    UBLK_CMD_START_DEV: u32,
    UBLK_CMD_STOP_DEV: u32,
    UBLK_CMD_SET_PARAMS: u32,
    UBLK_CMD_GET_PARAMS: u32,
    UBLK_CMD_START_USER_RECOVERY: u32,
    UBLK_CMD_END_USER_RECOVERY: u32,
    UBLK_CMD_GET_DEV_INFO2: u32,
    UBLK_U_CMD_GET_QUEUE_AFFINITY: u32,
    UBLK_U_CMD_GET_DEV_INFO: u32,
    UBLK_U_CMD_ADD_DEV: u32,
    UBLK_U_CMD_DEL_DEV: u32,
    UBLK_U_CMD_START_DEV: u32,
    UBLK_U_CMD_STOP_DEV: u32,
    UBLK_U_CMD_SET_PARAMS: u32,
    UBLK_U_CMD_GET_PARAMS: u32,
    UBLK_U_CMD_START_USER_RECOVERY: u32,
    UBLK_U_CMD_END_USER_RECOVERY: u32,
    UBLK_U_CMD_GET_DEV_INFO2: u32,
    UBLK_U_CMD_GET_FEATURES: u32,
    UBLK_U_CMD_DEL_DEV_ASYNC: u32,
    UBLK_U_CMD_UPDATE_SIZE: u32,
    UBLK_U_CMD_QUIESCE_DEV: u32,
    UBLK_FEATURES_LEN: u32,
    UBLK_F_SUPPORT_ZERO_COPY: u32,
    UBLK_F_URING_CMD_COMP_IN_TASK: u32,
    UBLK_F_NEED_GET_DATA: u32,
    UBLK_F_USER_RECOVERY: u32,
    UBLK_F_USER_RECOVERY_REISSUE: u32,
    UBLK_F_UNPRIVILEGED_DEV: u32,
    UBLK_F_CMD_IOCTL_ENCODE: u32,
    UBLK_F_USER_COPY: u32,
    UBLK_F_ZONED: u32,
    UBLK_F_USER_RECOVERY_FAIL_IO: u32,
    UBLK_F_UPDATE_SIZE: u32,
    UBLK_F_AUTO_BUF_REG: u32,
    UBLK_F_QUIESCE: u32,
    UBLK_F_PER_IO_DAEMON: u32,
    UBLK_F_BUF_REG_OFF_DAEMON: u32,
    UBLK_S_DEV_DEAD: u32,
    UBLK_S_DEV_LIVE: u32,
    UBLK_S_DEV_QUIESCED: u32,
    UBLK_S_DEV_FAIL_IO: u32,
}

fn field_size<S, F>(_field: fn(&S) -> &F) -> usize {
    size_of::<F>()
}

/// Names each struct and field once, with the field's type. The sizes,
/// alignments and offsets in the records come from the compiler.
macro_rules! layouts {
    ($($s:ident { $($f:ident: $ty:ty,)* })*) => {
        fn layout_records() -> Vec<String> {
            let mut records = Vec::new();
            $(
                let name = stringify!($s);
                records.push(format!("size {name} {}", size_of::<$s>()));
                records.push(format!("align {name} {}", align_of::<$s>()));
                $(
                    let field = stringify!($f);
                    records.push(format!("offset {name}.{field} {}", offset_of!($s, $f)));
                    records.push(format!("fsize {name}.{field} {}", field_size(|s: &$s| &s.$f)));
                )*
            )*
            records
        }

        #[test]
        fn field_types() {
            $($(let _: fn(&$s) -> &$ty = |s| &s.$f;)*)*
            assert_eq!([$($(stringify!($f)),*),*].len(), 22);
        }

        #[test]
        fn derives() {
            fn default_of<T: Default + Copy + Clone + Debug>() -> T {
                T::default()
            }
            let mut fields = 0;
            $(
                let value = default_of::<$s>();
                $(
                    // No struct derives `PartialEq`, so compare the `Debug` text
                    // with that of the field type's own default, which is zero.
                    let (field, zero) = (format!("{:?}", value.$f), format!("{:?}", <$ty>::default()));
                    assert_eq!(field, zero, "{}.{}", stringify!($s), stringify!($f));
                    fields += 1;
                )*
            )*
            assert_eq!(fields, 22);
        }
    };
}

layouts! {
    ublksrv_ctrl_cmd {
        dev_id: u32,
        queue_id: u16,
        len: u16,
        addr: u64,
        data: [u64; 1],
        dev_path_len: u16,
        pad: u16,
        reserved: u32,
    }
    ublksrv_ctrl_dev_info {
        nr_hw_queues: u16,
        queue_depth: u16,
        state: u16,
        pad0: u16,
        max_io_buf_bytes: u32,
        dev_id: u32,
        ublksrv_pid: i32,
        pad1: u32,
        flags: u64,
        ublksrv_flags: u64,
        owner_uid: u32,
        owner_gid: u32,
        reserved1: u64,
        reserved2: u64,
    }
}

fn only_in<'a>(a: &[&'a str], b: &[&str]) -> Vec<&'a str> {
    a.iter().filter(|r| !b.contains(r)).copied().collect()
}

#[test]
fn records_match_expected_file() {
    let mut records = constant_records();
    records.extend(layout_records());
    records.sort();
    let actual: Vec<&str> = records.iter().map(String::as_str).collect();
    let expected: Vec<&str> = EXPECTED.lines().filter(|l| !l.starts_with('#')).collect();
    let (missing, extra) = (only_in(&expected, &actual), only_in(&actual, &expected));
    assert!(
        missing.is_empty() && extra.is_empty(),
        "only in the expected file: {missing:#?}\nonly in the crate: {extra:#?}"
    );
    assert_eq!(actual, expected, "same records, other order or count");
    assert_eq!(actual.len(), 94);
}

/// `records_match_expected_file` sees only the names it lists, so this counts
/// the definitions in the source and checks their shape. Comment lines may
/// name a union; the code may not have one.
#[test]
fn source_shape() {
    let lines: Vec<&str> = SOURCE.lines().map(str::trim_start).collect();
    let count = |prefix| lines.iter().filter(|l| l.starts_with(prefix)).count();
    assert_eq!(count("pub const "), 46);
    assert_eq!(count("pub struct "), 2);
    for pair in lines.windows(2) {
        if pair[1].starts_with("pub struct ") {
            assert_eq!(pair[0], "#[repr(C)]", "before `{}`", pair[1]);
        }
    }
    let code: Vec<_> = lines.iter().filter(|l| !l.starts_with("//")).collect();
    for word in ["union", "unsafe", "extern"] {
        assert!(!code.iter().any(|l| l.contains(word)), "code has `{word}`");
    }
}
