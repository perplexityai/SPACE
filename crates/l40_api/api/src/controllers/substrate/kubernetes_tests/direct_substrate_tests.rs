//! The network-slot headroom read on Direct, which has none.

use crate::controllers::substrate::kubernetes::test_fixtures::slot_headroom::lazy_pool;
use crate::controllers::substrate::{NetworkSlotHeadroom, NetworkSlotHeadroomUnknown, Substrate};

#[tokio::test(flavor = "current_thread")]
async fn direct_has_no_slot_headroom_to_read() {
    let direct = Substrate::from_direct(
        crate::controllers::substrate::direct::DirectSubstrate::new(lazy_pool()),
    );
    assert_eq!(
        direct.network_slot_headroom(),
        NetworkSlotHeadroom::Unknown(NetworkSlotHeadroomUnknown::Unsupported),
    );
}
