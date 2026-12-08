use super::*;
use std::sync::Mutex;

const TARGET_ID: &str = "i-0123456789abcdef0";

struct StubClient {
    dns_result: Mutex<Result<Vec<MatchedInstance>, String>>,
    ids_result: Mutex<Result<Vec<MatchedInstance>, String>>,
    ids_calls: Mutex<Vec<Vec<String>>>,
}

impl StubClient {
    fn ok(matches: Vec<MatchedInstance>) -> Arc<Self> {
        Arc::new(Self {
            dns_result: Mutex::new(Ok(matches.clone())),
            ids_result: Mutex::new(Ok(matches)),
            ids_calls: Mutex::new(Vec::new()),
        })
    }

    fn err(msg: &str) -> Arc<Self> {
        Arc::new(Self {
            dns_result: Mutex::new(Err(msg.to_string())),
            ids_result: Mutex::new(Err(msg.to_string())),
            ids_calls: Mutex::new(Vec::new()),
        })
    }
}

impl DescribeInstancesClient for StubClient {
    fn describe_instances_by_private_dns(
        &self,
        _private_dns_name: String,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<MatchedInstance>, String>> + Send + '_>> {
        let result = self.dns_result.lock().unwrap().clone();
        Box::pin(async move { result })
    }

    fn describe_instances_by_ids(
        &self,
        instance_ids: Vec<String>,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<MatchedInstance>, String>> + Send + '_>> {
        self.ids_calls.lock().unwrap().push(instance_ids);
        let result = self.ids_result.lock().unwrap().clone();
        Box::pin(async move { result })
    }
}

#[tokio::test]
async fn no_matches_is_gone() {
    let lookup = Ec2InstanceLookup::new(StubClient::ok(vec![]));
    assert_eq!(
        lookup
            .lookup_by_private_dns("ip-10-0-0-1.us-west-2.compute.internal".into())
            .await
            .unwrap(),
        InstanceLookupOutcome::Gone,
    );
}

#[tokio::test]
async fn only_terminated_match_is_gone() {
    let lookup = Ec2InstanceLookup::new(StubClient::ok(vec![MatchedInstance {
        instance_id: "i-old".into(),
        state: "terminated".into(),
    }]));
    assert_eq!(
        lookup
            .lookup_by_private_dns("ip-10-0-0-1.us-west-2.compute.internal".into())
            .await
            .unwrap(),
        InstanceLookupOutcome::Gone,
    );
}

#[tokio::test]
async fn running_match_is_live() {
    let lookup = Ec2InstanceLookup::new(StubClient::ok(vec![MatchedInstance {
        instance_id: "i-live".into(),
        state: "running".into(),
    }]));
    match lookup
        .lookup_by_private_dns("ip-10-0-0-1.us-west-2.compute.internal".into())
        .await
        .unwrap()
    {
        InstanceLookupOutcome::Live { instance_id, state } => {
            assert_eq!(instance_id, "i-live");
            assert_eq!(state, "running");
        }
        other => panic!("expected Live, got {other:?}"),
    }
}

#[tokio::test]
async fn recycled_ip_returns_live_when_any_match_is_live() {
    // EC2 returns one terminated and one running with the same private
    // DNS — IP recycle scenario. Must refuse (Live).
    let lookup = Ec2InstanceLookup::new(StubClient::ok(vec![
        MatchedInstance {
            instance_id: "i-old".into(),
            state: "terminated".into(),
        },
        MatchedInstance {
            instance_id: "i-new".into(),
            state: "running".into(),
        },
    ]));
    assert!(matches!(
        lookup
            .lookup_by_private_dns("ip-10-0-0-1.us-west-2.compute.internal".into())
            .await
            .unwrap(),
        InstanceLookupOutcome::Live { .. }
    ));
}

#[tokio::test]
async fn unknown_state_fails_closed_to_live() {
    // EC2 may add states in the future. An unknown state must count
    // as live, not as gone — that's the entire fail-closed contract.
    let lookup = Ec2InstanceLookup::new(StubClient::ok(vec![MatchedInstance {
        instance_id: "i-unknown".into(),
        state: "future-mystery-state".into(),
    }]));
    match lookup
        .lookup_by_private_dns("ip-10-0-0-1.us-west-2.compute.internal".into())
        .await
        .unwrap()
    {
        InstanceLookupOutcome::Live { instance_id, state } => {
            assert_eq!(instance_id, "i-unknown");
            assert_eq!(state, "future-mystery-state");
        }
        other => panic!("expected Live for unknown state, got {other:?}"),
    }
}

#[tokio::test]
async fn backend_error_propagates() {
    let lookup = Ec2InstanceLookup::new(StubClient::err("ec2: throttled"));
    match lookup
        .lookup_by_private_dns("ip-10-0-0-1.us-west-2.compute.internal".into())
        .await
        .unwrap_err()
    {
        InstanceLookupError::Backend(msg) => assert_eq!(msg, "ec2: throttled"),
    }
}

#[tokio::test]
async fn lookup_by_instance_id_requires_explicit_single_terminated_match() {
    let mi = |id: &str, state: &str| MatchedInstance {
        instance_id: id.into(),
        state: state.into(),
    };
    let malformed = Ec2InstanceLookup::new(StubClient::ok(vec![]));
    assert_eq!(
        malformed
            .lookup_by_instance_id("bad-id".into())
            .await
            .unwrap(),
        InstanceIdVerdict::Unconfirmed,
    );

    let unlisted_client = StubClient::ok(vec![mi("i-99999999999999999", "terminated")]);
    let unlisted = Ec2InstanceLookup::new(unlisted_client.clone());
    assert_eq!(
        unlisted
            .lookup_by_instance_id(TARGET_ID.into())
            .await
            .unwrap(),
        InstanceIdVerdict::Unconfirmed,
    );
    assert_eq!(
        *unlisted_client.ids_calls.lock().unwrap(),
        vec![vec![TARGET_ID.to_string()]],
    );

    let terminated = Ec2InstanceLookup::new(StubClient::ok(vec![mi(TARGET_ID, "terminated")]));
    assert_eq!(
        terminated
            .lookup_by_instance_id(TARGET_ID.into())
            .await
            .unwrap(),
        InstanceIdVerdict::Gone,
    );

    for (matches, expected_state) in [
        (vec![mi(TARGET_ID, "running")], "running"),
        (vec![mi(TARGET_ID, "shutting-down")], "shutting-down"),
        (vec![mi(TARGET_ID, "future-state")], "future-state"),
        (
            vec![mi(TARGET_ID, "terminated"), mi(TARGET_ID, "terminated")],
            "listed 2 times",
        ),
    ] {
        let lookup = Ec2InstanceLookup::new(StubClient::ok(matches));
        assert_eq!(
            lookup
                .lookup_by_instance_id(TARGET_ID.into())
                .await
                .unwrap(),
            InstanceIdVerdict::Live {
                state: expected_state.into(),
            },
        );
    }
}
