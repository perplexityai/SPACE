use super::*;
use pplx_space_build_mgr_store::get_build_result;

fn test_db() -> (SharedConnection, JobId) {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    crate::tests::initialize_schema(&conn);
    let db = SharedConnection::new(database::Connection::from_raw(conn));
    let job_id = crate::tests::submit_queued_build(&db, "seed");
    (db, job_id)
}

#[tokio::test(flavor = "current_thread")]
async fn stores_and_reads_build_result() {
    let (db, job_id) = test_db();
    let result = BuildJobResult {
        template_id: "seed".to_string(),
        state: BuildTerminalState::Succeeded,
        content_hash: Some("sha256:abc".to_string()),
        error: None,
    };

    store_build_result(&db, &job_id, &result).unwrap();
    let stored = {
        let conn = db.lock().unwrap();
        get_build_result(&conn, &job_id).unwrap().unwrap()
    };

    assert_eq!(stored.template_id, "seed");
    assert_eq!(stored.state, BuildTerminalState::Succeeded);
    assert_eq!(stored.content_hash.as_deref(), Some("sha256:abc"));
    assert_eq!(stored.error, None);
}
