use super::*;

#[test]
fn only_every_input_being_true_serves_s3_volumes() {
    const INPUTS: [Option<bool>; 3] = [None, Some(false), Some(true)];
    for sandbox_manager in INPUTS {
        for node_manager in INPUTS {
            for node_api in INPUTS {
                for device_check in INPUTS {
                    let parts = VolumeParts {
                        sandbox_manager,
                        node_manager,
                        node_api,
                        device_check,
                    };
                    let every_input_true = parts
                        == VolumeParts {
                            sandbox_manager: Some(true),
                            node_manager: Some(true),
                            node_api: Some(true),
                            device_check: Some(true),
                        };
                    assert_eq!(serves_s3_volumes(parts), every_input_true, "{parts:?}");
                }
            }
        }
    }
}

/// What one fake process does when asked.
#[derive(Clone, Copy, Debug)]
enum Reply {
    Says(bool),
    Fails(tonic::Code),
    Hangs,
    /// Says yes, after this long.
    Late(Duration),
}

impl Reply {
    async fn give<T>(self, answer: impl FnOnce(bool) -> T) -> Result<Response<T>, Status> {
        match self {
            Self::Says(bit) => Ok(Response::new(answer(bit))),
            Self::Fails(code) => Err(Status::new(code, "no answer")),
            Self::Hangs => std::future::pending().await,
            Self::Late(wait) => {
                tokio::time::sleep(wait).await;
                Ok(Response::new(answer(true)))
            }
        }
    }
}

/// Every reply a process can give, with the input it must be read as.
const REPLIES: [(Reply, Option<bool>); 5] = [
    (Reply::Says(true), Some(true)),
    (Reply::Says(false), Some(false)),
    (Reply::Fails(tonic::Code::Internal), None),
    (Reply::Fails(tonic::Code::Unimplemented), None),
    (Reply::Hangs, None),
];

struct FakeCalls {
    sandbox_manager: Reply,
    node_manager: Reply,
    device_check: Option<bool>,
}

#[tonic::async_trait]
impl VolumeCalls for FakeCalls {
    async fn sandbox_manager(&self) -> Result<Response<SandboxAnswer>, Status> {
        self.sandbox_manager
            .give(|serves_s3_volumes| SandboxAnswer { serves_s3_volumes })
            .await
    }

    async fn node_manager(&self) -> Result<Response<NodeAnswer>, Status> {
        let device_check = self.device_check;
        self.node_manager
            .give(|serves_s3_volumes| NodeAnswer {
                serves_s3_volumes,
                device_check,
            })
            .await
    }
}

async fn read(calls: FakeCalls, node_api: Arc<NodeApiReport>) -> VolumeParts {
    NodeProcessVolumeParts { calls, node_api }.read().await
}

#[tokio::test(start_paused = true)]
async fn each_process_answer_is_read_on_its_own() {
    for (reply, input) in REPLIES {
        let parts = read(
            FakeCalls {
                sandbox_manager: reply,
                node_manager: Reply::Says(true),
                device_check: Some(true),
            },
            Arc::default(),
        )
        .await;
        assert_eq!(parts.sandbox_manager, input, "{reply:?}");
        assert_eq!(parts.node_manager, Some(true), "{reply:?}");

        let parts = read(
            FakeCalls {
                sandbox_manager: Reply::Says(true),
                node_manager: reply,
                device_check: Some(true),
            },
            Arc::default(),
        )
        .await;
        assert_eq!(parts.node_manager, input, "{reply:?}");
        assert_eq!(parts.sandbox_manager, Some(true), "{reply:?}");
        // The device check travels in node-manager's answer.
        assert_eq!(parts.device_check, input.map(|_| true), "{reply:?}");
    }
}

#[tokio::test]
async fn the_device_check_is_read_apart_from_node_managers_part() {
    for device_check in [Some(true), Some(false), None] {
        let parts = read(
            FakeCalls {
                sandbox_manager: Reply::Says(true),
                node_manager: Reply::Says(true),
                device_check,
            },
            Arc::default(),
        )
        .await;
        assert_eq!(parts.node_manager, Some(true));
        assert_eq!(parts.device_check, device_check);
    }
}

#[tokio::test(start_paused = true)]
async fn node_apis_report_counts_only_while_it_is_recent() {
    let report = Arc::new(NodeApiReport::default());
    let node_api = || async {
        let calls = FakeCalls {
            sandbox_manager: Reply::Says(true),
            node_manager: Reply::Says(true),
            device_check: Some(true),
        };
        read(calls, Arc::clone(&report)).await.node_api
    };
    assert_eq!(node_api().await, None);

    for bit in [true, false] {
        report.record(bit);
        tokio::time::advance(NODE_API_REPORT_LIFETIME - Duration::from_secs(1)).await;
        assert_eq!(node_api().await, Some(bit));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(node_api().await, None);
    }
}

#[tokio::test(start_paused = true)]
async fn each_process_is_waited_for_five_seconds() {
    assert_eq!(ANSWER_TIMEOUT, Duration::from_secs(5));
    for (millis, input) in [(4_999, Some(true)), (5_001, None)] {
        let late = Reply::Late(Duration::from_millis(millis));
        let calls = FakeCalls {
            sandbox_manager: late,
            node_manager: late,
            device_check: Some(true),
        };
        let parts = read(calls, Arc::default()).await;
        assert_eq!(parts.sandbox_manager, input, "{millis} ms");
        assert_eq!(parts.node_manager, input, "{millis} ms");
    }
}

#[tokio::test(start_paused = true)]
async fn node_apis_report_is_forgotten_after_sixty_seconds() {
    assert_eq!(NODE_API_REPORT_LIFETIME, Duration::from_secs(60));
    let report = NodeApiReport::default();
    report.record(true);
    tokio::time::advance(Duration::from_millis(59_999)).await;
    assert_eq!(report.current(), Some(true));
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(report.current(), None);
}
