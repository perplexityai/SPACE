use super::*;

#[tokio::test]
async fn upgrade_preserves_legacy_create_intent_without_inventing_a_worker() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.sqlite");
    let pool = SqlitePoolOptions::new()
        .connect_with(
            SqliteConnectOptions::new()
                .filename(&path)
                .create_if_missing(true),
        )
        .await
        .unwrap();
    sqlx::migrate!("../../../../db/local")
        .run_to(20261113000000, &pool)
        .await
        .unwrap();
    let id = PublicSandboxId::new();
    let old_vm = PublicSandboxId::new();
    sqlx::query(sql!("INSERT INTO local_sandboxes (sandbox_id,template,runtime,state) VALUES (?,'linux:local','libkrun','stopped')"))
        .bind(old_vm.to_string()).execute(&pool).await.unwrap();
    let op = OperationId::new();
    sqlx::query(sql!("INSERT INTO local_sandboxes (sandbox_id,template,runtime,state) VALUES (?,'host:default','seatbelt','creating')"))
        .bind(id.to_string()).execute(&pool).await.unwrap();
    sqlx::query(sql!("INSERT INTO local_operations (operation_id,sandbox_id,kind,idempotency_key,request_fingerprint,state) VALUES (?,?,'create_sandbox','legacy','legacy-request','running')"))
        .bind(op.to_string()).bind(id.to_string()).execute(&pool).await.unwrap();
    pool.close().await;
    let store = Store::open(&path).await.unwrap();
    let pending = store.pending().await.unwrap();
    assert_eq!(
        store.sandbox(id).await.unwrap().unwrap().activation_mode,
        ActivationMode::ExplicitStart
    );
    assert_eq!(pending[0].id, op);
    assert!(pending[0].autostart);
    assert!(store.execution(id).await.unwrap().is_none());
    assert!(
        store
            .network_policy(policy::Target::Sandbox(old_vm))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .set_network_policy(policy::Target::Sandbox(old_vm), Some("open"))
            .await
            .is_err()
    );
    // An old controller must reject the upgraded catalog, not serve old policy.
    let mut old = sqlx::migrate!("../../../../db/local");
    old.migrations
        .to_mut()
        .retain(|m| m.version <= 20261126083003);
    assert!(matches!(
        old.run(&store.pool).await,
        Err(sqlx::migrate::MigrateError::VersionMissing(20261126214433))
    ));
}

#[tokio::test]
async fn only_the_current_execution_can_acknowledge_the_current_policy() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.sqlite");
    let store = Store::open(&path).await.unwrap();
    let id = PublicSandboxId::new();
    let t = policy::Target::Sandbox(id);
    let op = store
        .admit(
            OperationKind::CreateSandbox,
            id,
            Some(CreateIntent {
                template: "linux:local",
                runtime: "libkrun",
                network: NetworkIntent::Override("sandbox-rule"),
                activation_mode: ActivationMode::ExplicitStart,
                autostart: true,
            }),
            &IdempotencyKey::parse_header(b"vm").unwrap(),
            "create-with-override",
        )
        .await
        .unwrap();
    store
        .reserve_execution(
            id,
            &Execution {
                generation: op.id,
                socket: "/tmp/fixture.sock".into(),
            },
        )
        .await
        .unwrap();
    let w = policy::WorkerPolicy::open(&path, id, op.id).await.unwrap();
    store
        .set_network_policy(
            policy::Target::Template("linux:local"),
            Some("template-rule"),
        )
        .await
        .unwrap();
    assert_eq!(w.desired().await.unwrap(), (1, "sandbox-rule".into()));
    assert!(w.acknowledge(1, 100).await.unwrap());
    store.set_network_policy(t, None).await.unwrap();
    store.set_network_policy(t, None).await.unwrap();
    assert_eq!(w.desired().await.unwrap(), (2, "template-rule".into()));
    assert!(!w.acknowledge(1, 100).await.unwrap());
    assert!(w.acknowledge(2, 101).await.unwrap());
    store.retire_execution(id, op.id).await.unwrap();
    store
        .reserve_execution(
            id,
            &Execution {
                generation: OperationId::new(),
                socket: "/tmp/next.sock".into(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(w.desired().await, Err(StoreError::NotFound)));
    assert!(!w.acknowledge(2, 101).await.unwrap());
    let view = store.network_policy(t).await.unwrap().unwrap();
    assert!(!view.own && view.gateway_revision.is_none() && view.gateway_pid.is_none());
}

#[tokio::test]
async fn prepare_intent_and_generation_survive_reopen_and_stale_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.sqlite");
    let store = Store::open(&path).await.unwrap();
    let id = PublicSandboxId::new();
    let key = IdempotencyKey::parse_header(b"prepared").unwrap();
    let create = store
        .admit(
            OperationKind::CreateSandbox,
            id,
            Some(CreateIntent {
                network: NetworkIntent::Offline,
                activation_mode: ActivationMode::ExplicitStart,
                template: "host:default",
                runtime: "seatbelt",
                autostart: false,
            }),
            &key,
            "prepare",
        )
        .await
        .unwrap();
    store.pool.close().await;
    let store = Store::open(&path).await.unwrap();
    let replay = store
        .replay(OperationKind::CreateSandbox, &key, "prepare")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replay.id, create.id);
    assert!(!replay.autostart);
    store
        .finish(
            &replay,
            SandboxLifecycleState::Other("created".into()),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        store.sandbox(id).await.unwrap().unwrap().state.as_str(),
        "created"
    );
    assert!(store.execution(id).await.unwrap().is_none());

    let start = store
        .admit(
            OperationKind::StartSandbox,
            id,
            None,
            &IdempotencyKey::parse_header(b"start").unwrap(),
            "start",
        )
        .await
        .unwrap();
    let execution = Execution {
        generation: start.id,
        socket: "/tmp/example.sock".into(),
    };
    store.reserve_execution(id, &execution).await.unwrap();
    store.pool.close().await;
    let store = Store::open(&path).await.unwrap();
    assert_eq!(store.pending().await.unwrap()[0].id, start.id);
    assert!(store.reserve_execution(id, &execution).await.is_err());
    assert!(
        store
            .retire_execution(id, OperationId::new())
            .await
            .is_err()
    );
    let saved = store.execution(id).await.unwrap().unwrap();
    assert_eq!(saved.generation, start.id);
    assert_eq!(saved.socket, execution.socket);
    store.retire_execution(id, start.id).await.unwrap();
    assert!(store.execution(id).await.unwrap().is_none());
}

#[tokio::test]
async fn admission_recovery_replay_and_completion_are_durable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.sqlite");
    let store = Store::open(&path).await.unwrap();
    let id = PublicSandboxId::new();
    let key = IdempotencyKey::parse_header(b"create-one").unwrap();
    let op = store
        .admit(
            OperationKind::CreateSandbox,
            id,
            Some(CreateIntent {
                network: NetworkIntent::Offline,
                activation_mode: ActivationMode::ExplicitStart,
                template: "host:default",
                runtime: "seatbelt",
                autostart: true,
            }),
            &key,
            "request-one",
        )
        .await
        .unwrap();
    assert_eq!(
        store.sandbox(id).await.unwrap().unwrap().state,
        SandboxLifecycleState::Creating
    );
    store.pool.close().await;
    let store = Store::open(&path).await.unwrap();
    assert_eq!(store.pending().await.unwrap()[0].id, op.id);
    let retry_id = PublicSandboxId::new();
    let replay = store
        .admit(
            OperationKind::CreateSandbox,
            retry_id,
            Some(CreateIntent {
                network: NetworkIntent::Offline,
                activation_mode: ActivationMode::ExplicitStart,
                template: "host:default",
                runtime: "seatbelt",
                autostart: true,
            }),
            &key,
            "request-one",
        )
        .await
        .unwrap();
    assert_eq!(replay.id, op.id);
    assert!(store.sandbox(retry_id).await.unwrap().is_none());
    assert!(matches!(
        store
            .admit(
                OperationKind::CreateSandbox,
                retry_id,
                Some(CreateIntent {
                    network: NetworkIntent::Offline,
                    activation_mode: ActivationMode::ExplicitStart,
                    template: "other",
                    runtime: "seatbelt",
                    autostart: true
                }),
                &key,
                "different"
            )
            .await,
        Err(StoreError::KeyConflict)
    ));
    store
        .finish(&op, SandboxLifecycleState::Running, None)
        .await
        .unwrap();
    assert!(store.pending().await.unwrap().is_empty());
    assert_eq!(
        store.operation(op.id).await.unwrap().unwrap().state,
        OperationState::Succeeded
    );
    assert_eq!(
        store.sandbox(id).await.unwrap().unwrap().state,
        SandboxLifecycleState::Running
    );
    let key = IdempotencyKey::parse_header(b"delete-one").unwrap();
    let op = store
        .admit(OperationKind::DeleteSandbox, id, None, &key, "delete")
        .await
        .unwrap();
    store
        .finish(&op, SandboxLifecycleState::Failed, Some("cleanup failed"))
        .await
        .unwrap();
    let failed = store.operation(op.id).await.unwrap().unwrap();
    assert_eq!(failed.state, OperationState::Failed);
    assert_eq!(failed.error.as_deref(), Some("cleanup failed"));
    assert_eq!(
        store.sandbox(id).await.unwrap().unwrap().state,
        SandboxLifecycleState::Failed
    );
    assert!(matches!(
        store
            .admit(OperationKind::StartSandbox, retry_id, None, &key, "missing")
            .await,
        Err(StoreError::NotFound)
    ));
    assert!(store.pending().await.unwrap().is_empty());
}
