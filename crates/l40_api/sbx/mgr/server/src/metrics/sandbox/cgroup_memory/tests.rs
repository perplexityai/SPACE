use pplx_space_cgroup_v2::memory::CgroupMemoryLimit;
use pplx_space_node_runtime_core::cgroup::sandbox_memory_headroom_mib;

use super::{CgroupLimitBucket, MIB};

#[test]
fn buckets_scaled_headroom_and_legacy_ceilings_by_recovered_guest_size() {
    for (guest_mib, expected) in [
        (1024, CgroupLimitBucket::UpTo1Gib),
        (2048, CgroupLimitBucket::UpTo2Gib),
        (4096, CgroupLimitBucket::UpTo4Gib),
        (8192, CgroupLimitBucket::UpTo8Gib),
        (16384, CgroupLimitBucket::UpTo16Gib),
        (32768, CgroupLimitBucket::Over16Gib),
        (65536, CgroupLimitBucket::Over16Gib),
    ] {
        let ceiling_mib = guest_mib + sandbox_memory_headroom_mib(guest_mib);
        assert_eq!(
            CgroupLimitBucket::from_memory_max(CgroupMemoryLimit::Limited(ceiling_mib * MIB)),
            expected,
            "scaled ceiling {ceiling_mib} MiB for {guest_mib} MiB guest"
        );
    }

    // Legacy fixed-128 MiB ceilings from nodes not yet on the raised config.
    for (legacy_ceiling_mib, expected) in [
        (8320, CgroupLimitBucket::UpTo8Gib),
        (16512, CgroupLimitBucket::UpTo16Gib),
    ] {
        assert_eq!(
            CgroupLimitBucket::from_memory_max(CgroupMemoryLimit::Limited(
                legacy_ceiling_mib * MIB
            )),
            expected,
            "legacy ceiling {legacy_ceiling_mib} MiB"
        );
    }

    // Tiny limits below fixed headroom fall back to the smallest bucket.
    assert_eq!(
        CgroupLimitBucket::from_memory_max(CgroupMemoryLimit::Limited(0)),
        CgroupLimitBucket::UpTo1Gib
    );
    assert_eq!(
        CgroupLimitBucket::from_memory_max(CgroupMemoryLimit::Limited(64 * MIB)),
        CgroupLimitBucket::UpTo1Gib
    );
    assert_eq!(
        CgroupLimitBucket::from_memory_max(CgroupMemoryLimit::Unlimited),
        CgroupLimitBucket::Unlimited
    );
    assert_eq!(
        CgroupLimitBucket::from_memory_max(CgroupMemoryLimit::Unknown),
        CgroupLimitBucket::Unknown
    );
}
