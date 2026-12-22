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
            assert_eq!([$(stringify!($name)),*].len(), 106);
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
    UBLK_IO_FETCH_REQ: u32,
    UBLK_IO_COMMIT_AND_FETCH_REQ: u32,
    UBLK_IO_NEED_GET_DATA: u32,
    UBLK_U_IO_FETCH_REQ: u32,
    UBLK_U_IO_COMMIT_AND_FETCH_REQ: u32,
    UBLK_U_IO_NEED_GET_DATA: u32,
    UBLK_U_IO_REGISTER_IO_BUF: u32,
    UBLK_U_IO_UNREGISTER_IO_BUF: u32,
    UBLK_IO_RES_OK: i32,
    UBLK_IO_RES_NEED_GET_DATA: i32,
    UBLK_IO_RES_ABORT: i32,
    UBLKSRV_CMD_BUF_OFFSET: u32,
    UBLKSRV_IO_BUF_OFFSET: u32,
    UBLK_MAX_QUEUE_DEPTH: u32,
    UBLK_IO_BUF_OFF: u32,
    UBLK_IO_BUF_BITS: u32,
    UBLK_IO_BUF_BITS_MASK: u64,
    UBLK_TAG_OFF: u32,
    UBLK_TAG_BITS: u32,
    UBLK_TAG_BITS_MASK: u64,
    UBLK_QID_OFF: u32,
    UBLK_QID_BITS: u32,
    UBLK_QID_BITS_MASK: u64,
    UBLK_MAX_NR_QUEUES: u32,
    UBLKSRV_IO_BUF_TOTAL_BITS: u32,
    UBLKSRV_IO_BUF_TOTAL_SIZE: u64,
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
    UBLK_IO_OP_READ: u32,
    UBLK_IO_OP_WRITE: u32,
    UBLK_IO_OP_FLUSH: u32,
    UBLK_IO_OP_DISCARD: u32,
    UBLK_IO_OP_WRITE_SAME: u32,
    UBLK_IO_OP_WRITE_ZEROES: u32,
    UBLK_IO_OP_ZONE_OPEN: u32,
    UBLK_IO_OP_ZONE_CLOSE: u32,
    UBLK_IO_OP_ZONE_FINISH: u32,
    UBLK_IO_OP_ZONE_APPEND: u32,
    UBLK_IO_OP_ZONE_RESET_ALL: u32,
    UBLK_IO_OP_ZONE_RESET: u32,
    UBLK_IO_OP_REPORT_ZONES: u32,
    UBLK_IO_F_FAILFAST_DEV: u32,
    UBLK_IO_F_FAILFAST_TRANSPORT: u32,
    UBLK_IO_F_FAILFAST_DRIVER: u32,
    UBLK_IO_F_META: u32,
    UBLK_IO_F_FUA: u32,
    UBLK_IO_F_NOUNMAP: u32,
    UBLK_IO_F_SWAP: u32,
    UBLK_IO_F_NEED_REG_BUF: u32,
    UBLK_AUTO_BUF_REG_FALLBACK: u32,
    UBLK_AUTO_BUF_REG_F_MASK: u32,
    UBLK_ATTR_READ_ONLY: u32,
    UBLK_ATTR_ROTATIONAL: u32,
    UBLK_ATTR_VOLATILE_CACHE: u32,
    UBLK_ATTR_FUA: u32,
    UBLK_MIN_SEGMENT_SIZE: u32,
    UBLK_PARAM_TYPE_BASIC: u32,
    UBLK_PARAM_TYPE_DISCARD: u32,
    UBLK_PARAM_TYPE_DEVT: u32,
    UBLK_PARAM_TYPE_ZONED: u32,
    UBLK_PARAM_TYPE_DMA_ALIGN: u32,
    UBLK_PARAM_TYPE_SEGMENT: u32,
}

fn field_size<S, F>(_field: fn(&S) -> &F) -> usize {
    size_of::<F>()
}

/// Names each struct and field once, with the field's type. The sizes,
/// alignments and offsets in the records come from the compiler. `a | b`
/// is a field `a` that the header also names `b`, in an anonymous union:
/// the records of `b` are those of the one Rust field.
macro_rules! layouts {
    ($($s:ident { $($f:ident $(| $alias:ident)?: $ty:ty,)* })*) => {
        fn layout_records() -> Vec<String> {
            let mut records = Vec::new();
            $(
                let name = stringify!($s);
                records.push(format!("size {name} {}", size_of::<$s>()));
                records.push(format!("align {name} {}", align_of::<$s>()));
                $(
                    for field in [stringify!($f) $(, stringify!($alias))?] {
                        records.push(format!("offset {name}.{field} {}", offset_of!($s, $f)));
                        records.push(format!("fsize {name}.{field} {}", field_size(|s: &$s| &s.$f)));
                    }
                )*
            )*
            records
        }

        #[test]
        fn field_types() {
            $($(let _: fn(&$s) -> &$ty = |s| &s.$f;)*)*
            assert_eq!([$($(stringify!($f)),*),*].len(), 71);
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
            assert_eq!(fields, 71);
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
    ublksrv_io_desc {
        op_flags: u32,
        nr_sectors | nr_zones: u32,
        start_sector: u64,
        addr: u64,
    }
    ublk_auto_buf_reg {
        index: u16,
        flags: u8,
        reserved0: u8,
        reserved1: u32,
    }
    ublksrv_io_cmd {
        q_id: u16,
        tag: u16,
        result: i32,
        addr | zone_append_lba: u64,
    }
    ublk_param_basic {
        attrs: u32,
        logical_bs_shift: u8,
        physical_bs_shift: u8,
        io_opt_shift: u8,
        io_min_shift: u8,
        max_sectors: u32,
        chunk_sectors: u32,
        dev_sectors: u64,
        virt_boundary_mask: u64,
    }
    ublk_param_discard {
        discard_alignment: u32,
        discard_granularity: u32,
        max_discard_sectors: u32,
        max_write_zeroes_sectors: u32,
        max_discard_segments: u16,
        reserved0: u16,
    }
    ublk_param_devt {
        char_major: u32,
        char_minor: u32,
        disk_major: u32,
        disk_minor: u32,
    }
    ublk_param_zoned {
        max_open_zones: u32,
        max_active_zones: u32,
        max_zone_append_sectors: u32,
        reserved: [u8; 20],
    }
    ublk_param_dma_align {
        alignment: u32,
        pad: [u8; 4],
    }
    ublk_param_segment {
        seg_boundary_mask: u64,
        max_segment_size: u32,
        max_segments: u16,
        pad: [u8; 2],
    }
    ublk_params {
        len: u32,
        types: u32,
        basic: ublk_param_basic,
        discard: ublk_param_discard,
        devt: ublk_param_devt,
        zoned: ublk_param_zoned,
        dma: ublk_param_dma_align,
        seg: ublk_param_segment,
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
    assert_eq!(actual.len(), 276);
}

#[test]
fn auto_buf_reg_packs_fields() {
    let fixed: [(u16, u8, u8, u32); 8] = [
        (0, 0, 0, 0),
        (u16::MAX, 0, 0, 0),
        (0, u8::MAX, 0, 0),
        (0, 0, u8::MAX, 0),
        (0, 0, 0, u32::MAX),
        (u16::MAX, u8::MAX, u8::MAX, u32::MAX),
        (0x1234, 0xab, 0xcd, 0xdead_beef),
        (0x00ff, 0x12, 0x34, 0x5678_9abc),
    ];
    let mut state: u64 = 20_261_219;
    let splitmix64 = std::iter::repeat_with(|| {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = (state ^ (state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let [i0, i1, flags, reserved0, r0, r1, r2, r3] = (z ^ (z >> 31)).to_le_bytes();
        let reserved1 = u32::from_le_bytes([r0, r1, r2, r3]);
        (u16::from_le_bytes([i0, i1]), flags, reserved0, reserved1)
    });
    for (index, flags, reserved0, reserved1) in fixed.into_iter().chain(splitmix64.take(10_000)) {
        // The reference packs another way: the fields' bytes, little-endian.
        let [i0, i1] = index.to_le_bytes();
        let [r0, r1, r2, r3] = reserved1.to_le_bytes();
        let reference = u64::from_le_bytes([i0, i1, flags, reserved0, r0, r1, r2, r3]);
        let buf = ublk_auto_buf_reg {
            index,
            flags,
            reserved0,
            reserved1,
        };
        assert_eq!(ublk_auto_buf_reg_to_sqe_addr(&buf), reference, "{buf:?}");
    }
}

/// `records_match_expected_file` sees only the names it lists, so this counts
/// the definitions in the source and checks their shape. Comment lines may
/// name a union; the code may not have one.
#[test]
fn source_shape() {
    let lines: Vec<&str> = SOURCE.lines().map(str::trim_start).collect();
    let count = |prefix| lines.iter().filter(|l| l.starts_with(prefix)).count();
    assert_eq!(count("pub const "), 106);
    assert_eq!(count("pub struct "), 12);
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

/// Does not build if a mask is too narrow for its place in the 64-bit offset.
#[test]
fn masks_at_their_offsets_fill_the_data_offset() {
    let buf = UBLK_IO_BUF_BITS_MASK << UBLK_IO_BUF_OFF;
    let tag = UBLK_TAG_BITS_MASK << UBLK_TAG_OFF;
    let qid = UBLK_QID_BITS_MASK << UBLK_QID_OFF;
    assert_eq!(buf | tag | qid, UBLKSRV_IO_BUF_TOTAL_SIZE - 1);
}

#[test]
fn result_codes_compare_with_a_signed_value() {
    let codes = [UBLK_IO_RES_OK, UBLK_IO_RES_NEED_GET_DATA, UBLK_IO_RES_ABORT];
    assert_eq!(codes.map(|code| code == -19_i32), [false, false, true]);
}
