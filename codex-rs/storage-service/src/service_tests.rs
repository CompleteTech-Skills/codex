use super::*;
use codex_keyring_store::KeyringStore;
use codex_keyring_store::tests::MockKeyringStore;
use codex_postgres_runtime::ConnectionSettings;
use codex_postgres_runtime::PoolLimits;
use codex_postgres_runtime::PostgresPool;
use codex_protocol::ThreadId;
use codex_protocol::protocol::SessionSource;
use codex_remote_storage::RemoteStorage;
use codex_state::SqliteConfig;
use codex_state::StateRuntime;
use codex_state::ThreadMetadataBuilder;
use codex_storage_authority::HostCredentialResolver;
use codex_storage_authority::RemotePostgresProfile;
use codex_utils_absolute_path::test_support::PathExt;
use pretty_assertions::assert_eq;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

const KEYRING_SERVICE: &str = "codex-postgres-storage";

fn receipt(state: &Path) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(state.join("receipt.json")).expect("receipt"))
        .expect("receipt json")
}

fn password(state: &Path, role: &str) -> String {
    std::fs::read_to_string(state.join(format!("secrets/{role}.password")))
        .expect("password")
        .trim()
        .to_string()
}

fn profile(state: &Path, with_migrator: bool) -> RemotePostgresProfile {
    let mut value = serde_json::json!({
        "endpoint": "localhost",
        "port": receipt(state)["port"],
        "database": "codex",
        "namespace": "codex_storage",
        "credential": {"source": "keyring", "id": "service-runtime"},
        "tls": {"verification": "verify_full", "ca_certificate": state.join("secrets/ca.crt")},
        "connect_timeout_seconds": 5,
        "pool_acquire_timeout_seconds": 20,
        "max_connections": 4
    });
    if with_migrator {
        value["migrator_credential"] =
            serde_json::json!({"source": "keyring", "id": "service-migrator"});
    }
    serde_json::from_value(value).expect("profile")
}

fn keyring(state: &Path, runtime_password: Option<&str>) -> Arc<MockKeyringStore> {
    let keyring = MockKeyringStore::default();
    keyring
        .save(
            KEYRING_SERVICE,
            "service-runtime",
            runtime_password.unwrap_or(&password(state, "runtime")),
        )
        .expect("runtime credential");
    keyring
        .save(
            KEYRING_SERVICE,
            "service-migrator",
            &password(state, "migrator"),
        )
        .expect("migrator credential");
    Arc::new(keyring)
}

async fn reset_target(state: &Path) {
    let pool = PostgresPool::connect(ConnectionSettings {
        host: "localhost".to_string(),
        port: receipt(state)["port"].as_u64().expect("port") as u16,
        database: "codex".to_string(),
        username: "codex_migrator".to_string(),
        password: password(state, "migrator").into(),
        ca_certificate: state.join("secrets/ca.crt"),
        limits: PoolLimits {
            connect_timeout: Duration::from_secs(5),
            acquire_timeout: Duration::from_secs(20),
            max_connections: 2,
        },
    })
    .await
    .expect("reset pool");
    codex_postgres_runtime::bootstrap_codex_storage(&pool)
        .await
        .expect("bootstrap disposable service fixture");
    let mut connection = pool.acquire().await.expect("connection");
    let mut transaction = sqlx::Acquire::begin(&mut *connection)
        .await
        .expect("fixture reset transaction");
    sqlx::query("SET LOCAL ROLE codex_owner")
        .execute(&mut *transaction)
        .await
        .expect("fixture owner role");
    sqlx::query("SET LOCAL search_path TO codex_storage, pg_catalog")
        .execute(&mut *transaction)
        .await
        .expect("fixture namespace");
    for statement in [
        "UPDATE storage_activation SET state = 'open', run_id = NULL, generation = 0, dataset_id = NULL",
        "DELETE FROM storage_migration_runs",
        "DELETE FROM threads",
        "DELETE FROM projects",
        "DELETE FROM logs",
        "DELETE FROM agent_board_posts",
        "DELETE FROM memory_stage1_outputs",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&mut *transaction)
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
    transaction.commit().await.expect("commit fixture reset");
    drop(connection);
    pool.close().await.expect("close fixture reset pool");
}

async fn populated_home() -> tempfile::TempDir {
    let home = tempfile::tempdir().expect("home");
    let sqlite = SqliteConfig::new_for_testing(home.path().abs());
    let runtime = StateRuntime::init(sqlite, "service-provider".to_string())
        .await
        .expect("runtime");
    let mut builder = ThreadMetadataBuilder::new(
        ThreadId::new(),
        home.path().join("rollout.jsonl"),
        chrono::Utc::now(),
        SessionSource::Cli,
    );
    builder.model_provider = Some("service-provider".to_string());
    runtime
        .upsert_thread(&builder.build("service-provider"))
        .await
        .expect("thread");
    runtime.close().await;
    home
}

fn service(
    home: &Path,
    state: &Path,
    candidate: Option<RemotePostgresProfile>,
    keyring: Arc<MockKeyringStore>,
) -> StorageService {
    let _ = state;
    StorageService::new(StorageServiceInputs {
        codex_home: home.to_path_buf(),
        sqlite: SqliteConfig::new_for_testing(home.abs()),
        candidate,
        default_model_provider_id: "service-provider".to_string(),
        host_label: "test-host".to_string(),
        keyring,
    })
}

#[tokio::test]
async fn stale_return_recovery_cannot_cancel_an_export_that_reached_ready() {
    let home = tempfile::tempdir().expect("home");
    let service = service(
        home.path(),
        home.path(),
        None,
        Arc::new(MockKeyringStore::default()),
    );
    let mut ready = OperationRecord {
        operation_id: Uuid::new_v4(),
        action: PlanAction::Return,
        plan_digest: "digest".into(),
        state: OperationState::Verifying,
        run_id: Some(Uuid::new_v4()),
        return_source: Some(
            serde_json::from_value(serde_json::json!({
                "dataset_id": Uuid::new_v4(),
                "generation": 2,
                "destination": "localhost:5432/codex/codex_storage"
            }))
            .expect("owned source"),
        ),
        created_at_ms: 1,
        updated_at_ms: 2,
        blocker: None,
        copied: Vec::new(),
    };
    service.journal.create(&ready).expect("journal");
    let stale = ready.clone();
    service
        .save(&mut ready, OperationState::Ready)
        .expect("verified");
    assert_eq!(
        service.cancel_return(stale).await,
        Err(StorageError(BlockerCode::OperationConflict))
    );
    assert_eq!(
        service.operation(ready.operation_id).expect("unchanged"),
        ready
    );
}

#[tokio::test]
async fn real_postgres_storage_service() {
    let Ok(state) = std::env::var("CODEX_TEST_POSTGRES_STORAGE_SERVICE_STATE") else {
        return;
    };
    let state = Path::new(&state);
    // One exclusive fixture, reset between the original and lost-cleanup boundaries.
    run_real_postgres_storage_service(state, false).await;
    run_real_postgres_storage_service(state, true).await;
}

async fn run_real_postgres_storage_service(state: &Path, leftover_owned_plan: bool) {
    reset_target(state).await;
    let home = populated_home().await;

    // Without a saved profile nothing can be tested or planned, and the home is plainly local.
    let bare = service(home.path(), state, None, keyring(state, None));
    let status = bare.status(true).await;
    assert_eq!(status.active_backend, BackendName::LocalSqlite);
    assert_eq!(status.authority, AuthorityLabel::Unmanaged);
    assert!(!status.candidate_configured);
    assert_eq!(
        bare.check_connection().await.blocker,
        Some(BlockerCode::NoCandidateProfile)
    );
    let plan = bare.plan(PlanAction::Migrate).await.expect("plan");
    assert!(plan.blockers.contains(&BlockerCode::NoCandidateProfile));
    assert!(!plan.is_startable());

    // The profile is tested with the runtime login; a wrong password stops at the connection.
    let service = service(
        home.path(),
        state,
        Some(profile(state, true)),
        keyring(state, None),
    );
    service
        .initialize_schema()
        .await
        .expect("initialize schema");
    let report = service.check_connection().await;
    assert_eq!(report.stage, CheckStage::Ready);
    assert_eq!(report.blocker, None);
    assert_eq!(report.empty, Some(true));
    assert_eq!(report.dataset_state.as_deref(), Some("open"));
    let wrong = self::service(
        home.path(),
        state,
        Some(profile(state, true)),
        keyring(state, Some("not-the-password")),
    );
    let rejected = wrong.check_connection().await;
    assert_eq!(rejected.stage, CheckStage::Connect);
    assert_eq!(rejected.blocker, Some(BlockerCode::ConnectionFailed));
    let without_owner = self::service(
        home.path(),
        state,
        Some(profile(state, false)),
        keyring(state, None),
    );
    assert_eq!(
        without_owner.initialize_schema().await,
        Err(StorageError(BlockerCode::MigratorCredentialMissing))
    );

    // A plan lists what moves and is startable; a return makes no sense yet.
    let plan = service.plan(PlanAction::Migrate).await.expect("plan");
    assert!(plan.is_startable(), "{:?}", plan.blockers);
    assert_eq!(
        plan.estimate.as_ref().map(|estimate| estimate.threads),
        Some(1)
    );
    assert_eq!(plan.host, "test-host");
    assert_eq!(plan.destination.matches('/').count(), 2);
    assert!(
        service
            .plan(PlanAction::Return)
            .await
            .expect("return plan")
            .blockers
            .contains(&BlockerCode::NotRemote)
    );

    // Nothing starts without the operator's promise, or against a plan that is not the current one.
    let operation = Uuid::new_v4();
    assert_eq!(
        service
            .start_migration(
                operation,
                plan.plan_id,
                Confirmation {
                    writers_stopped: false
                }
            )
            .await,
        Err(StorageError(BlockerCode::NotConfirmed))
    );
    assert_eq!(
        service
            .start_migration(
                operation,
                Uuid::new_v4(),
                Confirmation {
                    writers_stopped: true
                }
            )
            .await,
        Err(StorageError(BlockerCode::StalePlan))
    );
    assert_eq!(service.operations(), Vec::new());

    // The copy is verified and waits; a repeated request returns the same record.
    let confirmed = Confirmation {
        writers_stopped: true,
    };
    let ready = service
        .start_migration(operation, plan.plan_id, confirmed)
        .await
        .expect("start");
    assert_eq!(ready.state, OperationState::Ready);
    assert!(ready.run_id.is_some());
    assert!(
        ready
            .copied
            .iter()
            .any(|(domain, rows)| domain == "threads" && *rows == 1)
    );
    assert_eq!(
        service
            .start_migration(operation, plan.plan_id, confirmed)
            .await
            .expect("repeat"),
        ready
    );
    assert_eq!(service.operations(), vec![ready.clone()]);
    assert_eq!(
        service.status(false).await.active_backend,
        BackendName::LocalSqlite
    );

    // Activation makes it authoritative, once, and the dataset is no longer a target.
    let active = service.activate(operation).await.expect("activate");
    assert_eq!(active.state, OperationState::Active);
    assert_eq!(service.activate(operation).await.expect("again"), active);
    // The local files stay in place, and a record of them was kept before the switch.
    let manifest =
        codex_storage_migration::source_manifest_path(home.path(), active.run_id.expect("run id"));
    let recorded: codex_storage_migration::SourceManifest =
        serde_json::from_slice(&std::fs::read(manifest).expect("manifest")).expect("json");
    assert!(
        recorded
            .files
            .iter()
            .any(|file| file.name.ends_with(".sqlite") && file.bytes > 0)
    );
    let status = service.status(true).await;
    assert_eq!(status.active_backend, BackendName::RemotePostgres);
    assert_eq!(status.authority, AuthorityLabel::Remote);
    assert_eq!(status.local_generation, Some(2));
    assert!(status.remote_ever_activated);
    assert_eq!(status.blockers, Vec::new());
    let dataset_of_first_host = status.dataset_id;
    let remote = status.remote.expect("remote summary");
    assert_eq!(remote.dataset_matches, Some(true));
    assert_eq!(remote.generation, Some(2));
    assert!(
        service
            .plan(PlanAction::Migrate)
            .await
            .expect("plan after")
            .blockers
            .contains(&BlockerCode::AlreadyRemote)
    );
    assert_eq!(
        service.cancel(operation).await,
        Err(StorageError(BlockerCode::AlreadyRemote))
    );
    assert_eq!(
        service.recover().await.expect("recover").outcome,
        RecoveryKind::Idle
    );
    assert_eq!(
        service.operation(Uuid::new_v4()),
        Err(StorageError(BlockerCode::OperationNotFound))
    );

    // A second host joins the dataset without copying anything or touching its own history.
    let second_home = populated_home().await;
    let second = self::service(
        second_home.path(),
        state,
        Some(profile(state, true)),
        keyring(state, None),
    );
    let attach_plan = second.plan(PlanAction::Attach).await.expect("attach plan");
    assert!(attach_plan.is_startable(), "{:?}", attach_plan.blockers);
    assert_eq!(attach_plan.estimate, None);
    let dataset = attach_plan
        .connection
        .dataset_id
        .expect("the dataset to join");
    assert_eq!(Some(dataset), dataset_of_first_host);
    let local_history_before =
        std::fs::read(SqliteConfig::new_for_testing(second_home.path().abs()).state_db_path())
            .expect("second host history");
    let attach_operation = Uuid::new_v4();
    assert_eq!(
        second
            .attach_dataset(
                attach_operation,
                attach_plan.plan_id,
                Uuid::new_v4(),
                confirmed
            )
            .await,
        Err(StorageError(BlockerCode::DatasetMismatch))
    );
    assert_eq!(
        second
            .attach_dataset(
                attach_operation,
                attach_plan.plan_id,
                dataset,
                Confirmation {
                    writers_stopped: false
                }
            )
            .await,
        Err(StorageError(BlockerCode::NotConfirmed))
    );
    let attached = second
        .attach_dataset(attach_operation, attach_plan.plan_id, dataset, confirmed)
        .await
        .expect("attach");
    assert_eq!(attached.state, OperationState::Active);
    assert_eq!(
        second
            .attach_dataset(attach_operation, attach_plan.plan_id, dataset, confirmed)
            .await
            .expect("repeat"),
        attached
    );
    let joined = second.status(true).await;
    assert_eq!(joined.active_backend, BackendName::RemotePostgres);
    assert_eq!(joined.local_generation, Some(2));
    assert_eq!(joined.remote.expect("remote").dataset_matches, Some(true));
    assert_eq!(
        std::fs::read(SqliteConfig::new_for_testing(second_home.path().abs()).state_db_path())
            .expect("second host history after"),
        local_history_before
    );
    // A host that already belongs to a dataset cannot join another.
    assert!(
        service
            .plan(PlanAction::Attach)
            .await
            .expect("plan")
            .blockers
            .contains(&BlockerCode::HomeAlreadyManaged)
    );

    // Both hosts write to the one dataset and see each other's work.
    let credentials = keyring(state, None);
    let resolver = HostCredentialResolver::new(credentials.as_ref());
    let first_handle = RemoteStorage::connect(&profile(state, true), &resolver)
        .await
        .expect("first host handle");
    let second_handle = RemoteStorage::connect(&profile(state, true), &resolver)
        .await
        .expect("second host handle");
    let mut written = Vec::new();
    for (index, handle) in [&first_handle, &second_handle].into_iter().enumerate() {
        let mut builder = ThreadMetadataBuilder::new(
            ThreadId::new(),
            home.path().join(format!("shared-{index}.jsonl")),
            chrono::Utc::now(),
            SessionSource::Cli,
        );
        builder.model_provider = Some("service-provider".to_string());
        let thread = builder.build("service-provider");
        handle
            .thread_catalog()
            .upsert_thread(&thread)
            .await
            .expect("shared write");
        written.push(thread.id);
    }
    for handle in [&first_handle, &second_handle] {
        for id in &written {
            assert!(
                handle
                    .thread_catalog()
                    .get_thread(*id)
                    .await
                    .expect("shared read")
                    .is_some()
            );
        }
    }
    first_handle.close().await;
    second_handle.close().await;

    // Writes made while PostgreSQL is authoritative come back with the return.
    let remote = RemoteStorage::connect(
        &profile(state, true),
        &HostCredentialResolver::new(keyring(state, None).as_ref()),
    )
    .await
    .expect("remote handle");
    let mut remote_only = ThreadMetadataBuilder::new(
        ThreadId::new(),
        home.path().join("remote-only.jsonl"),
        chrono::Utc::now(),
        SessionSource::Cli,
    );
    remote_only.model_provider = Some("service-provider".to_string());
    let remote_only = remote_only.build("service-provider");
    remote
        .thread_catalog()
        .upsert_thread(&remote_only)
        .await
        .expect("remote-only thread");
    remote.close().await;

    let plan = service.plan(PlanAction::Return).await.expect("return plan");
    // A domain failure happens after the remote fence but before an install plan exists.
    // Explicit cancellation must use the durable pre-fence ownership identity.
    let interrupted_id = Uuid::new_v4();
    let (mut interrupted, created) = service
        .prepare_return(interrupted_id, plan.plan_id, confirmed)
        .await
        .expect("prepare durable owner");
    assert!(created);
    let owned_run = interrupted.run_id.expect("identity before remote fence");
    assert_eq!(
        service
            .operation(interrupted_id)
            .expect("durable journal")
            .run_id,
        Some(owned_run)
    );
    let owned_source = interrupted.return_source.as_ref().expect("owned source");
    let source_identity = codex_storage_migration::ActivationTarget {
        dataset_id: owned_source.dataset_id,
        generation: owned_source.generation,
    };
    let staged_home = service.staged_home(interrupted_id);
    std::fs::create_dir_all(&staged_home).expect("staging");
    let target = codex_storage_migration::SqliteTarget::create(
        SqliteConfig::new_for_testing(staged_home.abs()),
        home.path().to_path_buf(),
        "service-provider",
    )
    .await
    .expect("staged target");
    let remote = service.connect().await.expect("remote");
    let exporter = codex_storage_migration::Migrator::new(
        codex_storage_migration::SqliteSource::new(target.staging().clone())
            .relocated_from(home.path().to_path_buf()),
        remote.pool().clone(),
    )
    .with_batch_size(1)
    .with_batch_limit(1);
    service
        .save(&mut interrupted, OperationState::Copying)
        .expect("copying");
    assert!(matches!(
        exporter
            .export_owned(&target, owned_run, source_identity)
            .await,
        Err(codex_storage_migration::MigrationError::Interrupted)
    ));
    assert_eq!(
        exporter.activation_state().await.expect("fenced").run_id,
        Some(owned_run)
    );
    target.close().await;
    remote.close().await;
    service
        .save(&mut interrupted, OperationState::Failed)
        .expect("failure receipt");
    assert!(
        codex_storage_migration::read_plan(home.path())
            .expect("no install plan")
            .is_none()
    );
    let cancelled = service
        .cancel(interrupted_id)
        .await
        .expect("cancel pre-install owned export");
    assert_eq!(cancelled.operation_id, interrupted_id);
    assert_eq!(cancelled.state, OperationState::Cancelled);
    assert_eq!(
        service
            .status(true)
            .await
            .remote
            .expect("reopened")
            .state
            .as_deref(),
        Some("open")
    );
    assert_eq!(
        service
            .start_return(interrupted_id, plan.plan_id, confirmed)
            .await
            .expect("terminal retry cannot reuse abandoned staging")
            .state,
        OperationState::Cancelled
    );
    let plan = service
        .plan(PlanAction::Return)
        .await
        .expect("fresh return plan");
    // Leave an earlier failed request in the journal. It never acquired the fence
    // and must not prevent either rollback or later completed-return recovery.
    let stale_id = Uuid::new_v4();
    let (stale, _) = service
        .prepare_return(stale_id, plan.plan_id, confirmed)
        .await
        .expect("prepare earlier return");
    assert_eq!(
        wrong.run_return(stale).await,
        Err(StorageError(BlockerCode::ConnectionFailed))
    );
    let stale = service.operation(stale_id).expect("failed before export");
    assert_eq!(stale.state, OperationState::Failed);
    // A domain failure happens after the remote fence but before an install plan exists.
    // Recovery must use the pre-fence journal identity, not silently report Idle.
    let interrupted_id = Uuid::new_v4();
    let (mut interrupted, created) = service
        .prepare_return(interrupted_id, plan.plan_id, confirmed)
        .await
        .expect("prepare durable owner");
    assert!(created);
    let owned_run = interrupted.run_id.expect("identity before remote fence");
    assert_eq!(
        service
            .operation(interrupted_id)
            .expect("durable journal")
            .run_id,
        Some(owned_run)
    );
    let owned_source = interrupted.return_source.as_ref().expect("owned source");
    let source_identity = codex_storage_migration::ActivationTarget {
        dataset_id: owned_source.dataset_id,
        generation: owned_source.generation,
    };
    let staged_home = service.staged_home(interrupted_id);
    std::fs::create_dir_all(&staged_home).expect("staging");
    let target = codex_storage_migration::SqliteTarget::create(
        SqliteConfig::new_for_testing(staged_home.abs()),
        home.path().to_path_buf(),
        "service-provider",
    )
    .await
    .expect("staged target");
    let remote = service.connect().await.expect("remote");
    let exporter = codex_storage_migration::Migrator::new(
        codex_storage_migration::SqliteSource::new(target.staging().clone())
            .relocated_from(home.path().to_path_buf()),
        remote.pool().clone(),
    )
    .with_batch_size(1)
    .with_batch_limit(1);
    service
        .save(&mut interrupted, OperationState::Copying)
        .expect("copying");
    assert!(matches!(
        exporter
            .export_owned(&target, owned_run, source_identity)
            .await,
        Err(codex_storage_migration::MigrationError::Interrupted)
    ));
    assert_eq!(
        exporter.activation_state().await.expect("fenced").run_id,
        Some(owned_run)
    );
    target.close().await;
    remote.close().await;
    service
        .save(&mut interrupted, OperationState::Failed)
        .expect("failure receipt");
    assert!(
        codex_storage_migration::read_plan(home.path())
            .expect("no install plan")
            .is_none()
    );
    let recovered = service.recover().await.expect("recover pre-install export");
    assert_eq!(recovered.outcome, RecoveryKind::RolledBack);
    assert_eq!(recovered.operations.len(), 1);
    assert_eq!(recovered.operations[0].operation_id, interrupted_id);
    assert_eq!(recovered.operations[0].state, OperationState::Cancelled);
    assert_eq!(service.operation(stale_id).expect("earlier failure"), stale);
    assert_eq!(
        service
            .status(true)
            .await
            .remote
            .expect("reopened")
            .state
            .as_deref(),
        Some("open")
    );
    assert_eq!(
        service
            .start_return(interrupted_id, plan.plan_id, confirmed)
            .await
            .expect("terminal retry cannot reuse abandoned staging")
            .state,
        OperationState::Cancelled
    );
    let plan = service
        .plan(PlanAction::Return)
        .await
        .expect("fresh return plan");
    assert!(plan.is_startable(), "{:?}", plan.blockers);
    let returning = Uuid::new_v4();
    assert_eq!(
        service
            .start_return(
                returning,
                plan.plan_id,
                Confirmation {
                    writers_stopped: false
                }
            )
            .await,
        Err(StorageError(BlockerCode::NotConfirmed))
    );
    assert_eq!(
        service
            .start_return(returning, Uuid::new_v4(), confirmed)
            .await,
        Err(StorageError(BlockerCode::StalePlan))
    );
    let ready = service
        .start_return(returning, plan.plan_id, confirmed)
        .await
        .expect("export");
    assert_eq!(ready.state, OperationState::Ready);
    assert!(
        ready
            .copied
            .iter()
            .any(|(domain, rows)| domain == "threads" && *rows == 4)
    );
    // While the export waits, the dataset is closed to writers but the home is still remote.
    let waiting = service.status(true).await;
    assert_eq!(waiting.active_backend, BackendName::RemotePostgres);
    assert_eq!(
        waiting.remote.expect("remote summary").state.as_deref(),
        Some("migrating")
    );

    // Process loss after preparation but before retirement must reopen and cancel, rather
    // than try to activate the now-abandoned staging under the same run.
    let mut before_retire = ready.clone();
    service
        .save(&mut before_retire, OperationState::Committing)
        .expect("committing");
    let remote = service.connect().await.expect("remote before retirement");
    let staged_home = service.staged_home(returning);
    codex_storage_migration::ReturnCutover::new(
        home.path().to_path_buf(),
        staged_home.clone(),
        codex_storage_migration::Migrator::new(
            codex_storage_migration::SqliteSource::new(SqliteConfig::new_for_testing(
                staged_home.abs(),
            ))
            .relocated_from(home.path().to_path_buf()),
            remote.pool().clone(),
        ),
    )
    .prepare(ready.run_id.expect("owned export"))
    .expect("prepare before retirement");
    remote.close().await;
    let cancelled = service
        .activate(returning)
        .await
        .expect("roll back prepared return");
    assert_eq!(cancelled.state, OperationState::Cancelled);
    assert_eq!(
        service
            .status(true)
            .await
            .remote
            .expect("remote")
            .state
            .as_deref(),
        Some("open")
    );
    // Cancellation must settle an owned plan whose intent was removed before cleanup.
    let cancel_plan = service.plan(PlanAction::Return).await.expect("cancel plan");
    let cancel_id = Uuid::new_v4();
    let cancel_ready = service
        .start_return(cancel_id, cancel_plan.plan_id, confirmed)
        .await
        .expect("export for cancellation");
    let staged_home = service.staged_home(cancel_id);
    let remote = service.connect().await.expect("prepare cancellation");
    let cutover = codex_storage_migration::ReturnCutover::new(
        home.path().to_path_buf(),
        staged_home.clone(),
        codex_storage_migration::Migrator::new(
            codex_storage_migration::SqliteSource::new(SqliteConfig::new_for_testing(
                staged_home.abs(),
            ))
            .relocated_from(home.path().to_path_buf()),
            remote.pool().clone(),
        ),
    );
    let intent = cutover
        .prepare(cancel_ready.run_id.expect("cancel owner"))
        .expect("prepare");
    codex_storage_authority::abandon_cutover(home.path(), &intent).expect("intent removed");
    remote.close().await;
    assert!(
        codex_storage_migration::read_plan(home.path())
            .expect("retained plan")
            .is_some()
    );
    assert_eq!(
        service
            .cancel(cancel_id)
            .await
            .expect("cancel plan-only return")
            .state,
        OperationState::Cancelled
    );
    assert!(
        codex_storage_migration::read_plan(home.path())
            .expect("plan cleared")
            .is_none()
    );
    assert_eq!(
        service
            .status(true)
            .await
            .remote
            .expect("remote reopened")
            .state
            .as_deref(),
        Some("open")
    );
    assert_eq!(
        service
            .recover()
            .await
            .expect("no stranded cancelled plan")
            .outcome,
        RecoveryKind::Idle
    );

    let plan = service.plan(PlanAction::Return).await.expect("plan again");
    let second_return = Uuid::new_v4();
    let mut ready = service
        .start_return(second_return, plan.plan_id, confirmed)
        .await
        .expect("second export");
    assert_eq!(ready.state, OperationState::Ready);
    service
        .save(&mut ready, OperationState::Committing)
        .expect("committing before intent");
    if leftover_owned_plan {
        // Crash after actual authority publication, before finish discards the owned plan.
        let remote = service.connect().await.expect("remote before publication");
        let staged_home = service.staged_home(second_return);
        let returning = codex_storage_migration::ReturnCutover::new(
            home.path().to_path_buf(),
            staged_home.clone(),
            codex_storage_migration::Migrator::new(
                codex_storage_migration::SqliteSource::new(SqliteConfig::new_for_testing(
                    staged_home.abs(),
                ))
                .relocated_from(home.path().to_path_buf()),
                remote.pool().clone(),
            ),
        );
        let owned_run = ready.run_id.expect("owned export run");
        let intent = returning.prepare(owned_run).expect("genuine owned plan");
        returning
            .publish(&intent)
            .await
            .expect("retire exact SQL run");
        returning.install().expect("install exported files");
        codex_storage_authority::complete_cutover(home.path(), &intent)
            .expect("publish local authority without discarding plan");
        let actual_plan = codex_storage_migration::read_plan(home.path())
            .expect("actual leftover plan")
            .expect("plan survives authority publication");
        assert_eq!(actual_plan.run_id, owned_run);
        assert_eq!(actual_plan.staged_home, staged_home);
        let published = service.status(true).await;
        assert_eq!(published.authority, AuthorityLabel::Local);
        assert_eq!(
            published.remote.expect("retired SQL").state.as_deref(),
            Some("retired")
        );
        remote.close().await;

        // Wrong durable operation identity must never adopt or discard this genuine plan.
        let mut wrong_owner = ready.clone();
        wrong_owner.run_id = Some(Uuid::new_v4());
        let receipt = home
            .path()
            .join("storage-operations")
            .join(format!("{second_return}.json"));
        let original = std::fs::read(&receipt).expect("read exact owner receipt");
        #[cfg(unix)]
        {
            // The Unix journal refuses to replace the export owner through a normal update.
            assert!(
                service
                    .save(&mut wrong_owner.clone(), OperationState::Committing)
                    .is_err()
            );
            assert_eq!(
                std::fs::read(&receipt).expect("unchanged receipt"),
                original
            );
        }
        // Simulate external damage so recovery sees a valid record for the wrong run.
        std::fs::write(
            &receipt,
            serde_json::to_vec(&wrong_owner).expect("encode wrong owner"),
        )
        .expect("inject wrong owner receipt");
        assert_eq!(
            service.operation(second_return).expect("wrong owner"),
            wrong_owner
        );
        assert!(service.recover().await.is_err());
        let preserved_plan = codex_storage_migration::read_plan(home.path())
            .expect("plan preserved after refusal")
            .expect("wrong owner cannot discard");
        assert_eq!(preserved_plan.run_id, actual_plan.run_id);
        assert_eq!(preserved_plan.staged_home, actual_plan.staged_home);
        std::fs::write(&receipt, original).expect("restore exact owner receipt");
        service
            .save(&mut ready, OperationState::Committing)
            .expect("save the restored owner");
        assert_eq!(
            service.operation(second_return).expect("exact owner"),
            ready
        );
    } else {
        // Preserve the original process-loss-before-preparation regression.
        assert!(
            codex_storage_migration::read_plan(home.path())
                .expect("no plan yet")
                .is_none()
        );
    }
    let recovery = service
        .recover()
        .await
        .expect("recover exact committing owner");
    assert_eq!(recovery.outcome, RecoveryKind::RolledForward);
    assert!(
        codex_storage_migration::read_plan(home.path())
            .expect("owned plan cleanup")
            .is_none()
    );
    let done = service
        .operation(second_return)
        .expect("returned operation");
    assert_eq!(done.state, OperationState::Active);
    assert_eq!(service.activate(second_return).await.expect("again"), done);
    // The physical handoff succeeded but its final journal acknowledgement was lost.
    let mut lost_ack = done.clone();
    lost_ack.blocker = Some(BlockerCode::CutoverInProgress);
    service
        .save(&mut lost_ack, OperationState::Committing)
        .expect("simulate lost Active ack");
    assert!(
        codex_storage_migration::read_plan(home.path())
            .expect("completed plan discarded")
            .is_none()
    );
    assert_eq!(
        service
            .recover()
            .await
            .expect("reconcile exact retired owner")
            .outcome,
        RecoveryKind::RolledForward
    );
    let reconciled = service.operation(second_return).expect("reconciled");
    assert_eq!(reconciled.state, OperationState::Active);
    assert_eq!(reconciled.blocker, None);
    lost_ack.blocker = Some(BlockerCode::StagingFailed);
    service
        .save(&mut lost_ack, OperationState::Failed)
        .expect("completed cleanup failure receipt");
    assert_eq!(
        service
            .recover()
            .await
            .expect("exact completed failure evidence")
            .outcome,
        RecoveryKind::RolledForward
    );
    let completed = service
        .operation(second_return)
        .expect("failure reconciled");
    assert_eq!(completed.state, OperationState::Active);
    assert_eq!(completed.blocker, None);
    assert_eq!(
        service.operation(stale_id).expect("unrelated failure"),
        stale
    );

    // The home is local again, the dataset is retired, and the local files hold everything.
    let status = service.status(true).await;
    assert_eq!(status.active_backend, BackendName::LocalSqlite);
    assert_eq!(status.authority, AuthorityLabel::Local);
    assert_eq!(status.local_generation, Some(3));
    assert!(status.remote_ever_activated);
    assert_eq!(
        status.remote.expect("remote").state.as_deref(),
        Some("retired")
    );
    let runtime = StateRuntime::init(
        SqliteConfig::new_for_testing(home.path().abs()),
        "service-provider".to_string(),
    )
    .await
    .expect("returned runtime");
    assert!(
        runtime
            .get_thread(remote_only.id)
            .await
            .expect("remote-only thread")
            .is_some()
    );
    runtime.close().await;
    assert!(
        service
            .plan(PlanAction::Migrate)
            .await
            .expect("plan after return")
            .blockers
            .contains(&BlockerCode::DatasetRetired)
    );
    assert_eq!(
        service.recover().await.expect("recover").outcome,
        RecoveryKind::Idle
    );
    // The host that joined is told plainly, not left writing a history nobody reads.
    let stranded = second.status(true).await;
    assert!(stranded.blockers.contains(&BlockerCode::DatasetRetired));
    reset_target(state).await;
}

fn dataset_report() -> ConnectionReport {
    ConnectionReport {
        stage: CheckStage::Dataset,
        blocker: None,
        schema_format: Some(codex_postgres_runtime::client_schema_format()),
        dataset_state: Some("open".to_string()),
        dataset_id: None,
        generation: Some(0),
        empty: None,
    }
}

#[test]
fn target_inspection_failure_is_redacted_and_never_ready() {
    let mut report = dataset_report();
    super::service::finish_target_inspection(
        &mut report,
        Err(codex_storage_migration::MigrationError::Target(
            "driver secret=password-canary endpoint=private-host".to_string(),
        )),
    );
    assert_eq!(report.stage, CheckStage::Dataset);
    assert_eq!(report.blocker, Some(BlockerCode::ConnectionFailed));
    assert_eq!(report.empty, None);
    let public = serde_json::to_string(&report).expect("public report");
    assert!(!public.contains("password-canary"));
    assert!(!public.contains("private-host"));
    assert!(!format!("{report:?}").contains("password-canary"));
    let plan = StoragePlan::build(
        PlanAction::Migrate,
        "test-host",
        None,
        crate::plan::PlanInputs {
            authority: Ok(codex_storage_authority::AuthorityState::Unmanaged),
            connection: report,
            estimate: None,
            sqlite_home_matches: true,
        },
    );
    assert!(!plan.is_startable());
    assert_eq!(plan.blockers, vec![BlockerCode::ConnectionFailed]);
}

#[test]
fn successful_target_inspection_preserves_empty_and_occupied_facts() {
    for empty in [true, false] {
        let mut report = dataset_report();
        super::service::finish_target_inspection(&mut report, Ok(empty));
        assert_eq!(report.stage, CheckStage::Ready);
        assert_eq!(report.blocker, None);
        assert_eq!(report.empty, Some(empty));
    }
}

#[test]
fn unknown_target_emptiness_still_blocks_migration() {
    let plan = StoragePlan::build(
        PlanAction::Migrate,
        "test-host",
        None,
        crate::plan::PlanInputs {
            authority: Ok(codex_storage_authority::AuthorityState::Unmanaged),
            connection: dataset_report(),
            estimate: None,
            sqlite_home_matches: true,
        },
    );
    assert!(!plan.is_startable());
    assert_eq!(plan.blockers, vec![BlockerCode::TargetNotEmpty]);
}

fn test_profile(home: &Path) -> RemotePostgresProfile {
    serde_json::from_value(serde_json::json!({
        "endpoint": "localhost",
        "port": 5432,
        "database": "codex",
        "namespace": "codex_storage",
        "credential": {"source": "keyring", "id": "service-runtime"},
        "tls": {"verification": "verify_full", "ca_certificate": home.join("ca.crt")},
        "connect_timeout_seconds": 5,
        "pool_acquire_timeout_seconds": 20,
        "max_connections": 4
    }))
    .expect("profile")
}

fn owned_planned_return(operation_id: Uuid, dataset_id: Uuid) -> OperationRecord {
    OperationRecord {
        operation_id,
        action: PlanAction::Return,
        plan_digest: "digest".to_string(),
        state: OperationState::Planned,
        run_id: Some(Uuid::new_v4()),
        return_source: Some(crate::ReturnSource {
            dataset_id,
            generation: 2,
            destination: "localhost:5432/codex/codex_storage".to_string(),
            failed_before_export: false,
        }),
        created_at_ms: 1,
        updated_at_ms: 2,
        blocker: None,
        copied: Vec::new(),
    }
}

#[tokio::test]
async fn run_return_returns_existing_record_when_cross_process_lock_is_held() {
    let home = tempfile::tempdir().expect("home");
    let service = service(
        home.path(),
        home.path(),
        Some(test_profile(home.path())),
        Arc::new(MockKeyringStore::default()),
    );
    let record = owned_planned_return(Uuid::new_v4(), Uuid::new_v4());
    service.journal.create(&record).expect("create");
    let other_journal = crate::journal::Journal::new(home.path());
    let lock = other_journal
        .claim_return(record.operation_id)
        .expect("hold cross-process return lock");
    let mut copying = record.clone();
    copying.state = OperationState::Copying;
    other_journal.update(&copying).expect("advance state");

    let returned = service
        .run_return(record)
        .await
        .expect("locked retry returns durable record");
    assert_eq!(returned.state, OperationState::Copying);
    drop(lock);
}

#[tokio::test]
async fn run_return_persists_failure_when_ownership_validation_fails() {
    let home = tempfile::tempdir().expect("home");
    let service = service(
        home.path(),
        home.path(),
        Some(test_profile(home.path())),
        Arc::new(MockKeyringStore::default()),
    );
    let record = owned_planned_return(Uuid::new_v4(), Uuid::new_v4());
    service.journal.create(&record).expect("create");

    let error = service
        .run_return(record.clone())
        .await
        .expect_err("authority mismatch fails validation");
    assert_eq!(error, StorageError(BlockerCode::DatasetMismatch));
    let stored = service
        .operation(record.operation_id)
        .expect("failure persisted");
    assert_eq!(stored.state, OperationState::Failed);
    assert_eq!(stored.blocker, Some(BlockerCode::DatasetMismatch));
}

#[tokio::test]
async fn cancel_allows_planned_return_after_source_drift_but_refuses_legacy_unowned() {
    let home = tempfile::tempdir().expect("home");
    let service = service(
        home.path(),
        home.path(),
        None,
        Arc::new(MockKeyringStore::default()),
    );
    let planned = owned_planned_return(Uuid::new_v4(), Uuid::new_v4());
    service.journal.create(&planned).expect("create planned");
    let cancelled = service
        .cancel(planned.operation_id)
        .await
        .expect("cancel planned return without remote or matching source");
    assert_eq!(cancelled.state, OperationState::Cancelled);
    assert_eq!(cancelled.blocker, None);

    let mut legacy = owned_planned_return(Uuid::new_v4(), Uuid::new_v4());
    legacy.return_source = None;
    service.journal.create(&legacy).expect("create legacy");
    let error = service
        .cancel(legacy.operation_id)
        .await
        .expect_err("legacy unowned return remains refused");
    assert_eq!(error, StorageError(BlockerCode::OperationConflict));
}

#[tokio::test]
async fn return_setup_failure_can_be_cancelled_after_restart_and_profile_drift() {
    let home = tempfile::tempdir().expect("home");
    let dataset = Uuid::new_v4();
    codex_storage_authority::attach_remote_dataset(home.path(), dataset, 2).expect("authority");
    let original = service(
        home.path(),
        home.path(),
        Some(test_profile(home.path())),
        Arc::new(MockKeyringStore::default()),
    );
    let record = owned_planned_return(Uuid::new_v4(), dataset);
    original.journal.create(&record).expect("create");
    // An empty mock keyring fails connection setup before a socket or export is opened.
    for _ in 0..2 {
        assert_eq!(
            original.run_return(record.clone()).await,
            Err(StorageError(BlockerCode::CredentialUnavailable))
        );
        let failed = original.operation(record.operation_id).expect("failed");
        assert_eq!(failed.state, OperationState::Failed);
        assert!(failed.return_unstarted());
    }
    let restarted = service(
        home.path(),
        home.path(),
        None,
        Arc::new(MockKeyringStore::default()),
    );
    let cancelled = restarted.cancel(record.operation_id).await.expect("cancel");
    assert_eq!(cancelled.state, OperationState::Cancelled);
    assert_eq!(cancelled.blocker, None);
    assert_eq!(cancelled.run_id, record.run_id);
}

#[tokio::test]
async fn return_setup_failure_cannot_discard_a_matching_cutover() {
    let home = tempfile::tempdir().expect("home");
    let dataset = Uuid::new_v4();
    codex_storage_authority::attach_remote_dataset(home.path(), dataset, 2).expect("authority");
    let service = service(
        home.path(),
        home.path(),
        None,
        Arc::new(MockKeyringStore::default()),
    );
    let mut record = owned_planned_return(Uuid::new_v4(), dataset);
    service.journal.create(&record).expect("create");
    service.fail(&mut record, BlockerCode::ConnectionFailed);
    let intent = codex_storage_authority::begin_cutover(
        home.path(),
        record.run_id.expect("owned run"),
        codex_storage_authority::ActiveBackend::Local,
    )
    .expect("intent");
    assert_eq!(
        service.cancel(record.operation_id).await,
        Err(StorageError(BlockerCode::NoCandidateProfile))
    );
    assert_eq!(
        service.operation(record.operation_id).expect("read"),
        record
    );
    assert_eq!(
        codex_storage_authority::read_cutover(home.path()).expect("read intent"),
        Some(intent)
    );
}

#[tokio::test]
async fn return_retry_clears_the_blocker_and_preserves_possible_fences() {
    let home = tempfile::tempdir().expect("home");
    let service = service(
        home.path(),
        home.path(),
        None,
        Arc::new(MockKeyringStore::default()),
    );
    let mut record = owned_planned_return(Uuid::new_v4(), Uuid::new_v4());
    service.journal.create(&record).expect("create");
    service.fail(&mut record, BlockerCode::ConnectionFailed);
    assert!(record.return_unstarted());
    service
        .save(&mut record, OperationState::Copying)
        .expect("retry");
    let copying = service.operation(record.operation_id).expect("read retry");
    assert_eq!(copying.blocker, None);
    assert!(!copying.return_unstarted());
    service.fail(&mut record, BlockerCode::ConnectionFailed);
    // A later retry can fail during setup even though an earlier export held the fence.
    assert_eq!(
        service.run_return(record.clone()).await,
        Err(StorageError(BlockerCode::NoCandidateProfile))
    );
    assert_eq!(
        service.cancel(record.operation_id).await,
        Err(StorageError(BlockerCode::NoCandidateProfile))
    );
    let failed = service
        .operation(record.operation_id)
        .expect("read retry failure");
    assert_eq!(failed.state, OperationState::Failed);
    assert!(!failed.return_unstarted());
}

#[test]
fn legacy_failed_return_requires_remote_proof() {
    let mut record = owned_planned_return(Uuid::new_v4(), Uuid::new_v4());
    record.transition_to(OperationState::Failed);
    let mut legacy = serde_json::to_value(record).expect("serialize");
    legacy["return_source"]
        .as_object_mut()
        .expect("return source")
        .remove("failed_before_export");
    let record: OperationRecord = serde_json::from_value(legacy).expect("read old journal");
    assert!(!record.return_unstarted());
}
