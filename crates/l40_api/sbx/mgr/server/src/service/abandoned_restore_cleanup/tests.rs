use std::sync::{Mutex, OnceLock};

use super::*;
use crate::service::cluster_questions::ClusterQuestions;
use pplx_space_node_api_client::proto::NodeCleanupDecision;

type Answer = Box<
    dyn Fn(
            &CheckNodeCleanupDispositionRequest,
        ) -> Result<CheckNodeCleanupDispositionResponse, Status>
        + Send
        + Sync,
>;

/// A control plane that answers each question with `answer`, and keeps what
/// it was asked. `during` runs while a question is being answered, against
/// the service's database once a test has handed it over.
struct Answers {
    answer: Answer,
    during: Box<dyn Fn(&crate::db::SharedConnection) + Send + Sync>,
    db: OnceLock<crate::db::SharedConnection>,
    asked: Mutex<Vec<CheckNodeCleanupDispositionRequest>>,
}

impl Answers {
    fn new(answer: Answer) -> Arc<Self> {
        Self::during(answer, Box::new(|_| {}))
    }

    fn during(
        answer: Answer,
        during: Box<dyn Fn(&crate::db::SharedConnection) + Send + Sync>,
    ) -> Arc<Self> {
        Arc::new(Self {
            answer,
            during,
            db: OnceLock::new(),
            asked: Mutex::new(Vec::new()),
        })
    }

    /// Every question's candidates, as sandbox ids.
    fn asked(&self) -> Vec<Vec<String>> {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .map(|request| {
                request
                    .candidates
                    .iter()
                    .map(|candidate| candidate.sandbox_id.clone())
                    .collect()
            })
            .collect()
    }
}

#[async_trait::async_trait]
impl ClusterQuestions for Answers {
    async fn check_node_cleanup_disposition(
        &self,
        request: CheckNodeCleanupDispositionRequest,
    ) -> Result<CheckNodeCleanupDispositionResponse, ClusterQuestionError> {
        self.asked.lock().unwrap().push(request.clone());
        if let Some(db) = self.db.get() {
            (self.during)(db);
        }
        Ok((self.answer)(&request)?)
    }

    async fn get_artifact_backup_location(
        &self,
        _: pplx_space_node_api_client::proto::GetArtifactBackupLocationRequest,
    ) -> Result<
        pplx_space_node_api_client::proto::GetArtifactBackupLocationResponse,
        ClusterQuestionError,
    > {
        Err(Status::unimplemented("not asked by the cleanup").into())
    }
}

/// An answer that decides every candidate `disposition`.
fn all(disposition: NodeCleanupDisposition) -> Answer {
    Box::new(move |request| {
        Ok(CheckNodeCleanupDispositionResponse {
            decisions: request
                .candidates
                .iter()
                .map(|candidate| NodeCleanupDecision {
                    candidate_id: candidate.candidate_id.clone(),
                    disposition: disposition as i32,
                })
                .collect(),
        })
    })
}

/// A Kubernetes-managed node's service with the removal on, asking `answers`,
/// with a cache under `scratch`.
fn service_answered_by(
    scratch: &Path,
    conn: crate::db::Connection,
    answers: &Arc<Answers>,
) -> SandboxManagerService {
    std::fs::create_dir_all(scratch.join("cache")).unwrap();
    let mut service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_managed_by: Some(NodeManagedBy::Kubernetes),
            cluster_questions: Some(Arc::clone(answers) as Arc<dyn ClusterQuestions>),
            ..SandboxManagerServiceOptions::for_test_in(scratch)
        },
    );
    service.abandoned_restore_cleanup = true;
    assert!(
        answers.db.set(service.db.clone()).is_ok(),
        "one service per answers"
    );
    service
}

async fn pass(service: &SandboxManagerService) -> Vec<(String, AbandonedRestoreDisposition)> {
    service
        .retire_abandoned_restores(service.state_writer_lease("test").unwrap())
        .await
}

fn exists(service: &SandboxManagerService, id: &str) -> bool {
    crate::db::read::sandbox_view(&service.db_conn().unwrap(), id)
        .exists()
        .unwrap()
}

/// Only one `DROP` for a candidate the question named drops it; every other
/// answer, and no answer, keeps it, and a decision for a candidate nobody
/// named is ignored.
#[test]
fn only_a_single_drop_for_a_named_candidate_drops_it() {
    use AbandonedRestoreDisposition as D;
    use NodeCleanupDisposition as N;
    let ids: Vec<String> = (0..7).map(|n| n.to_string()).collect();
    let decision = |id: &str, disposition: i32| NodeCleanupDecision {
        candidate_id: id.to_owned(),
        disposition,
    };
    let answer = CheckNodeCleanupDispositionResponse {
        decisions: vec![
            decision("0", N::Drop as i32),
            decision("1", N::Keep as i32),
            decision("2", N::Unspecified as i32),
            decision("3", N::AlreadyUploaded as i32),
            decision("4", 99),
            // "5" has no decision.
            decision("6", N::Drop as i32),
            decision("6", N::Drop as i32),
            decision("someone else's", N::Drop as i32),
        ],
    };
    assert_eq!(
        cleanup_verdicts(&ids, Ok(answer)),
        [
            D::Drop,
            D::Keep,
            D::UnknownKeep,
            D::UnknownKeep,
            D::UnknownKeep,
            D::MissingKeep,
            D::DuplicateKeep,
        ]
    );
    for status in [
        Status::unimplemented("CheckNodeCleanupDisposition"),
        Status::unavailable("can't reach cluster-api"),
        Status::deadline_exceeded("timed out"),
    ] {
        assert_eq!(
            cleanup_verdicts(&ids, Err(status.clone())),
            vec![D::ErrorKeep; ids.len()],
            "{status:?}"
        );
    }
}

/// A pass asks about a verified abandoned remote restore and removes it only
/// on `DROP`: `KEEP`, an unspecified or `ALREADY_UPLOADED` disposition,
/// `UNIMPLEMENTED`, another error, a missing and a duplicate decision each
/// keep the row as it was.
#[tokio::test]
async fn only_the_control_planes_drop_removes_an_abandoned_restore() {
    use AbandonedRestoreDisposition as D;
    use NodeCleanupDisposition as N;
    let cases: Vec<(&str, Answer, D)> = vec![
        ("DROP", all(N::Drop), D::Drop),
        ("KEEP", all(N::Keep), D::Keep),
        ("UNSPECIFIED", all(N::Unspecified), D::UnknownKeep),
        ("ALREADY_UPLOADED", all(N::AlreadyUploaded), D::UnknownKeep),
        (
            "UNIMPLEMENTED",
            Box::new(|_| Err(Status::unimplemented("CheckNodeCleanupDisposition"))),
            D::ErrorKeep,
        ),
        (
            "an RPC error",
            Box::new(|_| Err(Status::unavailable("can't reach cluster-api"))),
            D::ErrorKeep,
        ),
        (
            "an RPC timeout",
            Box::new(|_| {
                Err(Status::deadline_exceeded(
                    "CheckNodeCleanupDisposition timed out",
                ))
            }),
            D::ErrorKeep,
        ),
        (
            "an unknown disposition",
            Box::new(|request| {
                Ok(CheckNodeCleanupDispositionResponse {
                    decisions: vec![NodeCleanupDecision {
                        candidate_id: request.candidates[0].candidate_id.clone(),
                        disposition: 99,
                    }],
                })
            }),
            D::UnknownKeep,
        ),
        (
            "a missing decision",
            Box::new(|_| Ok(CheckNodeCleanupDispositionResponse::default())),
            D::MissingKeep,
        ),
        (
            "a duplicate decision",
            Box::new(|request| {
                let id = request.candidates[0].candidate_id.clone();
                Ok(CheckNodeCleanupDispositionResponse {
                    decisions: vec![
                        NodeCleanupDecision {
                            candidate_id: id.clone(),
                            disposition: N::Drop as i32,
                        },
                        NodeCleanupDecision {
                            candidate_id: id,
                            disposition: N::Drop as i32,
                        },
                    ],
                })
            }),
            D::DuplicateKeep,
        ),
    ];
    for (case, answer, expected) in cases {
        let scratch = tempfile::tempdir().unwrap();
        let conn = crate::db::test_conn();
        let (id, snapshot) = crate::db::fixture::insert_canonical_abandoned_remote_restore(&conn);
        let answers = Answers::new(answer);
        let service = service_answered_by(scratch.path(), conn, &answers);

        assert_eq!(pass(&service).await, [(id.clone(), expected)], "{case}");
        assert_eq!(exists(&service, &id), expected != D::Drop, "{case}");
        let asked = answers.asked.lock().unwrap().clone();
        assert_eq!(asked.len(), 1, "{case}");
        let candidate = &asked[0].candidates[0];
        assert_eq!(candidate.sandbox_id, id, "{case}");
        assert_eq!(
            candidate.kind,
            Some(node_cleanup_candidate::Kind::AbandonedRemoteRestore(
                AbandonedRemoteRestoreCandidate {
                    snapshot_id: snapshot.to_string()
                }
            )),
            "{case}"
        );
    }
}

/// A row whose source names no canonical snapshot of its own is kept and
/// never asked about, whatever the control plane would answer.
#[tokio::test]
async fn an_abandoned_restore_with_an_unverified_source_is_never_asked_about() {
    let scratch = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    let legacy = crate::db::fixture::insert_abandoned_remote_restore(&conn);
    let answers = Answers::new(all(NodeCleanupDisposition::Drop));
    let service = service_answered_by(scratch.path(), conn, &answers);

    assert_eq!(
        pass(&service).await,
        [(
            legacy.clone(),
            AbandonedRestoreDisposition::UnverifiedSourceKeep
        )]
    );
    assert!(exists(&service, &legacy));
    assert!(answers.asked().is_empty());
}

/// A row that changes while the control plane answers is kept on `DROP`: a
/// retry of its restore moves its witness, and a file of its that appears
/// keeps it too.
#[tokio::test]
async fn a_row_that_changes_during_the_question_is_kept_on_drop() {
    for (case, expected) in [
        ("a retry", AbandonedRestoreDisposition::WitnessChanged),
        ("a cache root", AbandonedRestoreDisposition::RecheckKeep),
    ] {
        let scratch = tempfile::tempdir().unwrap();
        let cache = scratch.path().join("cache");
        let conn = crate::db::test_conn();
        let (id, _) = crate::db::fixture::insert_canonical_abandoned_remote_restore(&conn);
        let changed = id.clone();
        let answers = Answers::during(
            all(NodeCleanupDisposition::Drop),
            Box::new(move |db| match case {
                "a retry" => {
                    db.lock()
                        .unwrap()
                        .execute(
                            "UPDATE sandboxes SET space_api_route_execution_generation = 9
                              WHERE id = ?1",
                            crate::db::fixture::params![changed],
                        )
                        .unwrap();
                }
                _ => std::fs::create_dir_all(cache.join(&changed)).unwrap(),
            }),
        );
        let service = service_answered_by(scratch.path(), conn, &answers);

        assert_eq!(pass(&service).await, [(id.clone(), expected)], "{case}");
        assert!(exists(&service, &id), "{case}");
    }
}

/// A pass asks about at most [`ABANDONED_RESTORE_REMOVALS_PER_PASS`] rows, in
/// questions of at most [`CANDIDATES_PER_QUESTION`]; the next pass takes the
/// rest.
#[tokio::test]
async fn a_pass_asks_about_a_bounded_batch() {
    let scratch = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    let backlog = ABANDONED_RESTORE_REMOVALS_PER_PASS + 4;
    for _ in 0..backlog {
        crate::db::fixture::insert_canonical_abandoned_remote_restore(&conn);
    }
    let answers = Answers::new(all(NodeCleanupDisposition::Drop));
    let service = service_answered_by(scratch.path(), conn, &answers);

    assert_eq!(
        pass(&service).await.len(),
        ABANDONED_RESTORE_REMOVALS_PER_PASS
    );
    assert_eq!(pass(&service).await.len(), 4);
    let asked = answers.asked();
    assert!(
        asked
            .iter()
            .all(|question| question.len() <= CANDIDATES_PER_QUESTION)
    );
    assert_eq!(
        asked.iter().map(Vec::len).collect::<Vec<_>>(),
        [ABANDONED_RESTORE_REMOVALS_PER_PASS, 4]
    );
    assert!(
        crate::db::scan::abandoned_remote_restores(&service.db_conn().unwrap())
            .unwrap()
            .is_empty()
    );
}

/// Whatever the control plane would answer, nothing is asked, and nothing
/// removed, for a row the node may hold anything of: one whose staging lock
/// is held, one with staging beside the cache, one whose route names a
/// Direct-managed node, under a cache that isn't mounted, with the removal
/// off, or on a node that isn't Kubernetes-managed.
#[tokio::test]
async fn nothing_is_asked_about_a_row_the_node_may_hold_anything_of() {
    #[derive(Clone, Copy, Debug)]
    enum Case {
        StagingLockHeld,
        StagingBesideTheCache,
        DirectRoute,
        CacheUnmounted,
        Off,
        DirectNode,
    }
    for case in [
        Case::StagingLockHeld,
        Case::StagingBesideTheCache,
        Case::DirectRoute,
        Case::CacheUnmounted,
        Case::Off,
        Case::DirectNode,
    ] {
        let scratch = tempfile::tempdir().unwrap();
        let conn = crate::db::test_conn();
        let (id, _) = crate::db::fixture::insert_canonical_abandoned_remote_restore(&conn);
        if matches!(case, Case::DirectRoute) {
            conn.execute(
                "UPDATE sandboxes SET space_api_route_substrate_kind = ?2 WHERE id = ?1",
                crate::db::fixture::params![id, NodeManagedBy::Space.as_str()],
            )
            .unwrap();
        }
        let answers = Answers::new(all(NodeCleanupDisposition::Drop));
        let mut service = service_answered_by(scratch.path(), conn, &answers);
        let _staging = matches!(case, Case::StagingLockHeld)
            .then(|| service.auto_lifecycle.try_staging_guard(&id).unwrap());
        match case {
            Case::StagingBesideTheCache => {
                std::fs::create_dir(scratch.path().join(format!("cache/.{id}.restore-metadata")))
                    .unwrap();
            }
            Case::CacheUnmounted => {
                service.cache_mount_table = Some(Arc::new(|| {
                    Some(crate::service::cache_cleanup::UNMOUNTED_CACHE_TABLE.to_owned())
                }));
            }
            Case::Off => service.abandoned_restore_cleanup = false,
            Case::DirectNode => service.node_managed_by = Some(NodeManagedBy::Space),
            Case::StagingLockHeld | Case::DirectRoute => {}
        }

        assert!(pass(&service).await.is_empty(), "{case:?}");
        assert!(exists(&service, &id), "{case:?}");
        assert!(answers.asked().is_empty(), "{case:?}");
    }
}
