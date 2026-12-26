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
}

impl Reply {
    async fn give<T>(self, answer: impl FnOnce(bool) -> T) -> Result<Response<T>, Status> {
        match self {
            Self::Says(bit) => Ok(Response::new(answer(bit))),
            Self::Fails(code) => Err(Status::new(code, "no answer")),
            Self::Hangs => std::future::pending().await,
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

/// Counts the events logged at ERROR.
#[derive(Clone, Default)]
struct ErrorEvents(Arc<std::sync::atomic::AtomicUsize>);

impl tracing::Subscriber for ErrorEvents {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() == tracing::Level::ERROR {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// A process built before the call existed answers UNIMPLEMENTED until it is
/// rolled forward. That is read as not known, without an error line per pass.
#[tokio::test]
async fn an_older_process_without_the_call_logs_no_error() {
    // Two live dispatchers keep a sibling test thread from caching these
    // callsites as never enabled.
    let _inert = [(); 2].map(|()| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::new()));
    let dir = tempfile::tempdir().expect("tempdir");
    let socket = dir.path().join("older.sock");
    let listener = tokio::net::UnixListener::bind(&socket).expect("bind the older process");
    let (_reporter, health) = tonic_health::server::health_reporter();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(health)
            .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener)),
    );
    let channel = pplx_space_common_grpc::connect_uds_channel_lazy(
        &socket,
        tonic::transport::Endpoint::from_static("http://[::]:50051"),
    );
    let calls = LocalVolumeCalls {
        sandbox_manager:
            pplx_space_sbx_mgr_client::proto::sandbox_manager_client::SandboxManagerClient::new(
                pplx_space_common_grpc::trace_grpc_client_transport(channel),
            ),
        node_manager: pplx_space_node_mgr_client::lazy_at(&socket),
    };
    let errors = ErrorEvents::default();
    let _guard = tracing::subscriber::set_default(errors.clone());

    for code in [
        calls.sandbox_manager().await.map(drop),
        calls.node_manager().await.map(drop),
    ] {
        assert_eq!(
            code.map_err(|status| status.code()),
            Err(tonic::Code::Unimplemented)
        );
    }
    assert_eq!(errors.0.load(std::sync::atomic::Ordering::SeqCst), 0);
    server.abort();
}

/// Every part says yes at the first read; no later read ever ends.
#[derive(Default)]
struct AnswersOnce(std::sync::atomic::AtomicUsize);

#[tonic::async_trait]
impl VolumePartSources for AnswersOnce {
    async fn read(&self) -> VolumeParts {
        if self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 {
            std::future::pending::<()>().await;
        }
        VolumeParts {
            sandbox_manager: Some(true),
            node_manager: Some(true),
            node_api: Some(true),
            device_check: Some(true),
        }
    }
}

/// The last answer stands in while a read is under way, but only for one wait
/// for a process plus one pass, so a node that hangs stops being offered.
#[tokio::test(start_paused = true)]
async fn a_hung_read_leaves_the_last_answer_only_for_a_while() {
    let interval = Duration::from_secs(60);
    let once = Arc::new(AnswersOnce::default());
    let reads = || once.0.load(std::sync::atomic::Ordering::SeqCst);
    let sources: Arc<dyn VolumePartSources> = once.clone();
    let mut answer = VolumeAnswer::default();
    assert_eq!(answer.current(interval).await, None);

    // The next pass takes a read that has ended and starts another.
    answer.start(&sources).await;
    tokio::task::yield_now().await;
    answer.start(&sources).await;
    assert_eq!(answer.current(interval).await, Some(true));
    assert_eq!(reads(), 2);

    // At most one read is under way, however many passes go by.
    answer.start(&sources).await;
    tokio::task::yield_now().await;
    assert_eq!(reads(), 2);
    tokio::time::advance(ANSWER_TIMEOUT + interval - Duration::from_millis(1)).await;
    assert_eq!(answer.current(interval).await, Some(true));
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(answer.current(interval).await, Some(false));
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
