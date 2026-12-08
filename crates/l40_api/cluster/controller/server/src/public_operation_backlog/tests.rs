use std::time::Duration;

use pplx_space_public_api::OperationKind;
use pplx_space_public_operation_engine::public_operations::{
    ApiProduct, BacklogState, PublicOperationBacklogGroup,
};

use super::census;
use crate::metrics::operations::Backlog;

fn group(
    api_product: Option<ApiProduct>,
    kind: Option<OperationKind>,
    state: BacklogState,
    operations: u64,
    oldest_age_secs: u64,
) -> PublicOperationBacklogGroup {
    PublicOperationBacklogGroup {
        api_product,
        kind,
        state,
        operations,
        oldest_age: Duration::from_secs(oldest_age_secs),
    }
}

/// Each known pair gets its own groups and zeros otherwise; the total sums
/// every group, one of a kind this build does not know included, and takes
/// the oldest queued age over all of them, never a running group's.
#[test]
fn the_census_fills_every_known_pair_and_totals_every_group() {
    let create = Some(OperationKind::CreateSandbox);
    let native = Some(ApiProduct::Native);
    let census = census(&[
        group(native, create, BacklogState::Queued, 3, 10),
        group(native, create, BacklogState::Running, 2, 500),
        group(Some(ApiProduct::Admin), create, BacklogState::Queued, 1, 40),
        group(native, None, BacklogState::Queued, 5, 100),
    ]);

    assert_eq!(
        census.by_kind.len(),
        ApiProduct::ALL.len() * OperationKind::ALL.len()
    );
    for (product, kind, backlog) in &census.by_kind {
        let expected = match (product, kind) {
            (ApiProduct::Native, OperationKind::CreateSandbox) => Backlog {
                queued: 3,
                running: 2,
                oldest_queued_age: Some(Duration::from_secs(10)),
            },
            (ApiProduct::Admin, OperationKind::CreateSandbox) => Backlog {
                queued: 1,
                running: 0,
                oldest_queued_age: Some(Duration::from_secs(40)),
            },
            _ => Backlog::default(),
        };
        assert_eq!(*backlog, expected, "{product}/{kind}");
    }
    assert_eq!(
        census.total,
        Backlog {
            queued: 9,
            running: 2,
            oldest_queued_age: Some(Duration::from_secs(100)),
        }
    );
}
