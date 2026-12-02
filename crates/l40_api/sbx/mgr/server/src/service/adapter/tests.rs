use super::super::tests::call_through_restart_admission;
use super::*;
use crate::service::activation_support::internal_request;

fn test_service() -> SandboxManagerService {
    let connection = crate::db::test_conn();
    SandboxManagerService::for_test(connection)
}

fn expect_authorization_error<T>(result: Result<T, Status>) -> Status {
    match result {
        Ok(_) => panic!("empty request should fail authorization"),
        Err(error) => error,
    }
}

#[tokio::test]
async fn restart_drain_does_not_intercept_read_only_rpcs() {
    let service = test_service();
    service.begin_draining_for_restart();

    let errors =
        [
            expect_authorization_error(
                <SandboxManagerService as SandboxManager>::list(
                    &service,
                    Request::new(ListRequest::default()),
                )
                .await,
            ),
            expect_authorization_error(
                <SandboxManagerService as SandboxManager>::spaced_stat(
                    &service,
                    Request::new(SpacedStatRequest::default()),
                )
                .await,
            ),
            expect_authorization_error(
                <SandboxManagerService as SandboxManager>::spaced_list(
                    &service,
                    Request::new(SpacedListRequest::default()),
                )
                .await,
            ),
            expect_authorization_error(
                call_through_restart_admission(
                    &service,
                    "/space.sandbox.manager.v1.SandboxManager/SpacedRead",
                    Request::new(SpacedReadRequest::default()),
                    |service, request| async move {
                        SandboxManager::spaced_read(&service, request).await
                    },
                )
                .await,
            ),
            expect_authorization_error(
                call_through_restart_admission(
                    &service,
                    "/space.sandbox.manager.v1.SandboxManager/SpacedWatch",
                    Request::new(SpacedWatchRequest::default()),
                    |service, request| async move {
                        SandboxManager::spaced_watch(&service, request).await
                    },
                )
                .await,
            ),
            expect_authorization_error(
                <SandboxManagerService as SandboxManager>::spaced_normalize_watch_root(
                    &service,
                    Request::new(SpacedNormalizeWatchRootRequest::default()),
                )
                .await,
            ),
            expect_authorization_error(
                <SandboxManagerService as SandboxManager>::spaced_get_watcher_events(
                    &service,
                    Request::new(SpacedGetWatcherEventsRequest::default()),
                )
                .await,
            ),
            expect_authorization_error(
                <SandboxManagerService as SandboxManager>::spaced_get_modified_files(
                    &service,
                    Request::new(SpacedGetModifiedFilesRequest::default()),
                )
                .await,
            ),
            expect_authorization_error(
                <SandboxManagerService as SandboxManager>::spaced_connect_process(
                    &service,
                    Request::new(SpacedConnectProcessRequest::default()),
                )
                .await,
            ),
            expect_authorization_error(
                <SandboxManagerService as SandboxManager>::spaced_list_processes(
                    &service,
                    Request::new(SpacedListProcessesRequest::default()),
                )
                .await,
            ),
        ];

    for error in errors {
        assert_ne!(error.code(), tonic::Code::Unavailable);
    }
}

#[tokio::test]
async fn restart_drain_allows_authorized_read_only_rpcs() {
    let service = test_service();
    service.begin_draining_for_restart();

    let listed = <SandboxManagerService as SandboxManager>::list(
        &service,
        internal_request(ListRequest::default()),
    )
    .await
    .expect("authorized list should remain available during drain")
    .into_inner();
    let missing_id = SandboxId::new().to_string();
    let state = <SandboxManagerService as SandboxManager>::state(
        &service,
        internal_request(StateRequest {
            sandbox_ids: vec![missing_id.clone()],
        }),
    )
    .await
    .expect("authorized state should remain available during drain")
    .into_inner();

    assert!(listed.sandboxes.is_empty());
    assert!(state.sandboxes.is_empty());
    assert_eq!(state.missing_ids, vec![missing_id]);
}

#[tokio::test]
async fn guest_update_handlers_admit_only_local_operators() {
    use pplx_space_host_layout::identities::users;
    use pplx_space_uds_peer_auth::UdsPeerAccount;
    fn request<T>(value: T, uid: u32) -> Request<T> {
        let mut request = Request::new(value);
        request
            .extensions_mut()
            .insert(PeerIdentity::new(uid, uid, None));
        request
    }
    let mut service = test_service();
    service.peer_authorizer = UdsPeerAuthorizer::new(
        "local-operator-test",
        [
            UdsPeerAccount::with_fallback_uid(users::SPACE_NODEAPI.name, users::SPACE_NODEAPI.uid),
            UdsPeerAccount::role_with_fallback_uid(
                "local-operator-test-operator",
                LocalRole::Operator,
                16001,
            ),
            UdsPeerAccount::role_with_fallback_uid(
                "local-operator-test-observer",
                LocalRole::Observer,
                16002,
            ),
        ],
    );
    for (uid, allowed) in [
        (0, true),
        (16001, true),
        (users::SPACE_NODEAPI.uid, false),
        (16002, false),
        (16003, false),
    ] {
        let codes = [
            expect_authorization_error(
                SandboxManager::guest_update_status(
                    &service,
                    request(crate::proto::GuestUpdateStatusRequest::default(), uid),
                )
                .await,
            )
            .code(),
            expect_authorization_error(
                SandboxManager::apply_guest_update(
                    &service,
                    request(crate::proto::ApplyGuestUpdateRequest::default(), uid),
                )
                .await,
            )
            .code(),
            expect_authorization_error(
                SandboxManager::restart_guest(
                    &service,
                    request(crate::proto::RestartGuestRequest::default(), uid),
                )
                .await,
            )
            .code(),
        ];
        if allowed {
            for code in codes {
                assert!(
                    !matches!(
                        code,
                        tonic::Code::PermissionDenied | tonic::Code::Unauthenticated
                    ),
                    "uid {uid}"
                );
            }
        } else {
            assert_eq!(codes, [tonic::Code::PermissionDenied; 3], "uid {uid}");
        }
    }
}
