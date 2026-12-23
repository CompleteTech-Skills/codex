//! Failure injection for handing authority back to local files.

use super::tests::metadata;
use super::tests::reset_target;
use super::*;
use crate::Cutover;
use crate::CutoverError;
use crate::InstallPlan;
use crate::RecoveryOutcome;
use crate::ReturnCutover;
use crate::install;
use crate::verify_backup;
use chrono::Utc;
use codex_postgres_queue_store::PostgresQueueStore;
use codex_postgres_thread_catalog::PostgresThreadCatalog;
use codex_protocol::protocol::SessionSource;
use codex_state::SqliteConfig;
use codex_state::StateRuntime;
use codex_state::ThreadMetadata;
use codex_storage_authority::ActiveBackend;
use codex_storage_authority::adopt_quiesced_home;
use codex_storage_authority::load_authority;
use codex_storage_authority::read_cutover;
use codex_thread_store::QueueStore;
use codex_utils_absolute_path::test_support::PathExt;
use std::path::Path;
use std::path::PathBuf;
use uuid::Uuid;

const CONTROL_FILES: [&str; 4] = [
    "storage-identity.json",
    "storage-activation.json",
    "storage-cutover.json",
    "storage-install.json",
];

/// Put the home and the store in the state a finished forward cutover leaves them in.
async fn remote_authority(pool: &Arc<PostgresPool>, source: &SqliteSource, home: &Path) {
    reset_target(pool).await;
    for file in CONTROL_FILES {
        let _ = std::fs::remove_file(home.join(file));
    }
    adopt_quiesced_home(home).expect("adopt");
    let migrator = Migrator::new(source.clone(), pool.clone());
    let summary = migrator.import().await.expect("import");
    migrator.verify(summary.run_id).await.expect("verify");
    Cutover::new(
        home.to_path_buf(),
        Migrator::new(source.clone(), pool.clone()),
    )
    .execute(summary.run_id)
    .await
    .expect("forward cutover");
}

/// Export the dataset into a staged home inside the live home, verified unless asked not to.
async fn staged_return(
    pool: &Arc<PostgresPool>,
    home: &Path,
    name: &str,
    verify: bool,
) -> (ReturnCutover, Uuid, PathBuf) {
    let staged_home = home.join("storage-staging").join(name);
    std::fs::create_dir_all(&staged_home).expect("staging directory");
    let target = SqliteTarget::create(
        SqliteConfig::new_for_testing(staged_home.abs()),
        home.to_path_buf(),
        "migration-provider",
    )
    .await
    .expect("staged databases");
    let staged_source =
        SqliteSource::new(target.staging().clone()).relocated_from(home.to_path_buf());
    let exporter = Migrator::new(staged_source.clone(), pool.clone());
    let summary = exporter.export(&target).await.expect("export");
    if verify {
        exporter
            .verify(summary.run_id)
            .await
            .expect("verify the export");
    }
    target.close().await;
    (
        ReturnCutover::new(
            home.to_path_buf(),
            staged_home.clone(),
            Migrator::new(staged_source, pool.clone()),
        ),
        summary.run_id,
        staged_home,
    )
}

fn backend(home: &Path) -> ActiveBackend {
    load_authority(home)
        .expect("settled authority")
        .marker
        .active_backend
}

async fn dataset_state(pool: &Arc<PostgresPool>, source: &SqliteSource) -> ActivationState {
    Migrator::new(source.clone(), pool.clone())
        .activation_state()
        .await
        .expect("activation state")
}

#[test]
fn only_an_open_matching_generation_can_have_a_different_rollback_holder() {
    let original = Uuid::new_v4();
    let newer = Uuid::new_v4();
    let source = ActivationTarget {
        dataset_id: Uuid::new_v4(),
        generation: 2,
    };
    let mut remote = ActivationState {
        migrating: true,
        retired: false,
        run_id: Some(original),
        dataset_id: Some(source.dataset_id),
        generation: source.generation,
    };
    assert_eq!(remote.rollback_holder(original, source), Some(original));
    remote.run_id = Some(newer);
    assert_eq!(remote.rollback_holder(original, source), None);
    remote.migrating = false;
    assert_eq!(remote.rollback_holder(original, source), Some(newer));
    remote.retired = true;
    assert_eq!(remote.rollback_holder(original, source), None);
    remote.retired = false;
    remote.generation += 1;
    assert_eq!(remote.rollback_holder(original, source), None);
    remote.generation = source.generation;
    remote.dataset_id = Some(Uuid::new_v4());
    assert_eq!(remote.rollback_holder(original, source), None);
    remote.dataset_id = Some(source.dataset_id);
    remote.run_id = None;
    assert_eq!(remote.rollback_holder(original, source), None);
}

async fn abandoned_return_survives_another_export(
    pool: &Arc<PostgresPool>,
    source: &SqliteSource,
    home: &Path,
    plan_only: bool,
) {
    remote_authority(pool, source, home).await;
    let stage_name = if plan_only {
        "lost-plan-cleanup"
    } else {
        "lost-cleanup"
    };
    let (returning, run_id, stage) = staged_return(pool, home, stage_name, true).await;
    let intent = returning.prepare(run_id).expect("prepare original");
    let plan = install::read_plan(home).expect("saved plan").expect("plan");
    let expected = ActivationTarget {
        dataset_id: intent.dataset_id,
        generation: i64::try_from(intent.from_generation).expect("generation"),
    };
    let original = Migrator::new(
        SqliteSource::new(SqliteConfig::new_for_testing(stage.abs())),
        pool.clone(),
    );
    assert!(matches!(
        original
            .abandon_export_after(run_id, expected, false, || {
                Err(MigrationError::Staging("lost local cleanup".into()))
            })
            .await,
        Err(MigrationError::Staging(_))
    ));

    if plan_only {
        codex_storage_authority::abandon_cutover(home, &intent).expect("intent cleanup succeeded");
    }
    let other_stage = tempfile::tempdir().expect("another host");
    let other = Migrator::new(
        SqliteSource::new(SqliteConfig::new_for_testing(other_stage.path().abs())),
        pool.clone(),
    );
    let fingerprint = other.source.fingerprint().await.expect("other fingerprint");
    let (newer, _) = other
        .begin(&fingerprint, "export", Some(Uuid::new_v4()), Some(expected))
        .await
        .expect("other host can claim the reopened dataset");
    assert!(matches!(
        returning.recover().await,
        Err(CutoverError::Conflict)
    ));
    assert!(dataset_state(pool, source).await.migrating);
    other
        .abandon_export_owned(newer, expected)
        .await
        .expect("other host cancels");
    let reopened = dataset_state(pool, source).await;
    assert_eq!(reopened.run_id, Some(newer));
    assert!(!reopened.migrating && !reopened.retired);
    assert!(matches!(
        other
            .cleanup_superseded_export(run_id, newer, expected, other_stage.path(), || {
                panic!("wrong fingerprint must never trigger local cleanup")
            })
            .await,
        Err(MigrationError::TargetBusy)
    ));
    assert_eq!(
        read_cutover(home).expect("original intent"),
        (!plan_only).then_some(intent)
    );
    assert_eq!(install::read_plan(home).expect("original plan"), Some(plan));
    assert!(matches!(
        returning.recover().await,
        Ok(RecoveryOutcome::RolledBack)
    ));
    assert_eq!(read_cutover(home).expect("intent released"), None);
    assert_eq!(install::read_plan(home).expect("plan released"), None);
    assert_eq!(backend(home), ActiveBackend::Remote);
    assert_eq!(dataset_state(pool, source).await, reopened);
}

async fn completed_finish_is_repeatable(
    pool: &Arc<PostgresPool>,
    source: &SqliteSource,
    home: &Path,
) {
    remote_authority(pool, source, home).await;
    let (returning, run_id, staged_home) = staged_return(pool, home, "repeat-finish", true).await;
    let intent = returning.prepare(run_id).expect("prepare return");
    let plan = install::read_plan(home)
        .expect("read plan")
        .expect("install plan exists");
    let plan_bytes = std::fs::read(home.join("storage-install.json")).expect("plan bytes");
    returning
        .publish(&intent)
        .await
        .expect("retire exact export");
    returning.install().expect("install exact plan");
    let manifest_path = plan.backup_dir.join("manifest.json");
    let manifest_bytes = std::fs::read(&manifest_path).expect("installed backup manifest");
    let backup_unit = plan
        .units
        .iter()
        .find(|unit| unit.live_sha256.is_some())
        .expect("plan has a file backup");
    let backup_file = plan.backup_dir.join(&backup_unit.name);
    let backup_file_bytes = std::fs::read(&backup_file).expect("file backup bytes");
    let live_unit = plan
        .units
        .iter()
        .find(|unit| !unit.is_dir && unit.staged_sha256.is_some())
        .expect("plan has a staged file");
    let live_file = home.join(&live_unit.name);
    let live_file_bytes = std::fs::read(&live_file).expect("installed live file bytes");
    let identity_before_finish =
        std::fs::read(home.join("storage-identity.json")).expect("identity before finish");
    let activation_before_finish =
        std::fs::read(home.join("storage-activation.json")).expect("activation before finish");
    let cutover_before_finish =
        std::fs::read(home.join("storage-cutover.json")).expect("cutover before finish");

    std::fs::remove_file(&manifest_path).expect("remove manifest before finish");
    assert!(returning.finish(&intent).is_err());
    assert!(!manifest_path.exists());
    assert_eq!(
        read_cutover(home).expect("intent after missing manifest"),
        Some(intent.clone())
    );
    assert_eq!(
        install::read_plan(home).expect("plan after missing manifest"),
        Some(plan.clone())
    );
    assert_eq!(
        std::fs::read(home.join("storage-identity.json")).expect("identity after missing manifest"),
        identity_before_finish
    );
    assert_eq!(
        std::fs::read(home.join("storage-activation.json"))
            .expect("activation after missing manifest"),
        activation_before_finish
    );
    assert_eq!(
        std::fs::read(home.join("storage-cutover.json")).expect("cutover after missing manifest"),
        cutover_before_finish
    );
    assert_eq!(
        std::fs::read(home.join("storage-install.json")).expect("plan after missing manifest"),
        plan_bytes
    );
    assert_eq!(
        std::fs::read(&live_file).expect("live after missing manifest"),
        live_file_bytes
    );
    assert_eq!(
        std::fs::read(&backup_file).expect("backup after missing manifest"),
        backup_file_bytes
    );
    std::fs::write(&manifest_path, &manifest_bytes).expect("restore manifest before finish");

    let mut corrupt_backup_bytes = backup_file_bytes.clone();
    corrupt_backup_bytes.push(b'!');
    std::fs::write(&backup_file, &corrupt_backup_bytes).expect("corrupt backup before finish");
    assert!(returning.finish(&intent).is_err());
    assert_eq!(
        read_cutover(home).expect("intent after corrupt backup"),
        Some(intent.clone())
    );
    assert_eq!(
        install::read_plan(home).expect("plan after corrupt backup"),
        Some(plan.clone())
    );
    assert_eq!(
        std::fs::read(home.join("storage-identity.json")).expect("identity after corrupt backup"),
        identity_before_finish
    );
    assert_eq!(
        std::fs::read(home.join("storage-activation.json"))
            .expect("activation after corrupt backup"),
        activation_before_finish
    );
    assert_eq!(
        std::fs::read(home.join("storage-cutover.json")).expect("cutover after corrupt backup"),
        cutover_before_finish
    );
    assert_eq!(
        std::fs::read(home.join("storage-install.json")).expect("plan after corrupt backup"),
        plan_bytes
    );
    assert_eq!(
        std::fs::read(&manifest_path).expect("manifest after corrupt backup"),
        manifest_bytes
    );
    assert_eq!(
        std::fs::read(&live_file).expect("live after corrupt backup"),
        live_file_bytes
    );
    assert_eq!(
        std::fs::read(&backup_file).expect("corrupt backup remains"),
        corrupt_backup_bytes
    );
    std::fs::write(&backup_file, &backup_file_bytes).expect("restore backup before finish");

    let first = returning.finish(&intent).expect("first finish");
    assert_eq!(read_cutover(home).expect("intent"), None);
    assert_eq!(install::read_plan(home).expect("plan"), None);
    assert!(verify_backup(&plan).expect("backup before replay"));
    let identity_before =
        std::fs::read(home.join("storage-identity.json")).expect("identity before repeated finish");
    let activation_after_finish =
        std::fs::read(home.join("storage-activation.json")).expect("activation after finish");
    let assert_replay_refused_without_mutation =
        |candidate: &ReturnCutover, expected_manifest: &[u8], expected_backup: &[u8]| {
            assert!(candidate.finish(&intent).is_err());
            assert_eq!(
                read_cutover(home).expect("intent after refused replay"),
                None
            );
            assert_eq!(
                install::read_plan(home).expect("plan after refused replay"),
                None
            );
            assert_eq!(
                std::fs::read(home.join("storage-identity.json"))
                    .expect("identity after refused replay"),
                identity_before
            );
            assert_eq!(
                std::fs::read(home.join("storage-activation.json"))
                    .expect("activation after refused replay"),
                activation_after_finish
            );
            assert_eq!(
                std::fs::read(&manifest_path).expect("manifest after refused replay"),
                expected_manifest
            );
            assert_eq!(
                std::fs::read(&live_file).expect("live after refused replay"),
                live_file_bytes
            );
            assert_eq!(
                std::fs::read(&backup_file).expect("backup after refused replay"),
                expected_backup
            );
        };
    assert_eq!(
        returning
            .finish(&intent)
            .expect("completed finish must remain safely repeatable"),
        first
    );
    assert_eq!(
        std::fs::read(home.join("storage-identity.json")).expect("identity after replay"),
        identity_before
    );

    let mut foreign = intent.clone();
    foreign.run_id = Uuid::new_v4();
    assert!(returning.finish(&foreign).is_err());
    let mut wrong_dataset = intent.clone();
    wrong_dataset.dataset_id = Uuid::new_v4();
    assert!(returning.finish(&wrong_dataset).is_err());
    let mut wrong_generation = intent.clone();
    wrong_generation.from_generation += 1;
    wrong_generation.to_generation += 1;
    assert!(returning.finish(&wrong_generation).is_err());

    std::fs::remove_file(&manifest_path).expect("simulate missing completion evidence");
    assert!(returning.finish(&intent).is_err());
    assert!(!manifest_path.exists());
    assert_eq!(
        read_cutover(home).expect("intent after missing replay manifest"),
        None
    );
    assert_eq!(
        install::read_plan(home).expect("plan after missing replay manifest"),
        None
    );
    assert_eq!(
        std::fs::read(home.join("storage-identity.json"))
            .expect("identity after missing replay manifest"),
        identity_before
    );
    assert_eq!(
        std::fs::read(home.join("storage-activation.json"))
            .expect("activation after missing replay manifest"),
        activation_after_finish
    );
    assert_eq!(
        std::fs::read(&live_file).expect("live after missing replay manifest"),
        live_file_bytes
    );
    assert_eq!(
        std::fs::read(&backup_file).expect("backup after missing replay manifest"),
        backup_file_bytes
    );
    std::fs::write(&manifest_path, &manifest_bytes).expect("restore completion evidence");

    let wrong_staged_return = ReturnCutover::new(
        home.to_path_buf(),
        staged_home.join("wrong-staged-home"),
        Migrator::new(source.clone(), pool.clone()),
    );
    assert_replay_refused_without_mutation(
        &wrong_staged_return,
        &manifest_bytes,
        &backup_file_bytes,
    );

    let mut wrong_staged_manifest = plan.clone();
    wrong_staged_manifest.staged_home = staged_home.join("wrong-staged-home");
    let wrong_staged_bytes =
        serde_json::to_vec(&wrong_staged_manifest).expect("wrong staged manifest");
    std::fs::write(&manifest_path, &wrong_staged_bytes).expect("write wrong staged manifest");
    assert_replay_refused_without_mutation(&returning, &wrong_staged_bytes, &backup_file_bytes);
    std::fs::write(&manifest_path, &manifest_bytes).expect("restore staged manifest");

    let mut wrong_backup_manifest = plan.clone();
    wrong_backup_manifest.backup_dir = home.join("wrong-backup");
    let wrong_backup_bytes =
        serde_json::to_vec(&wrong_backup_manifest).expect("wrong backup manifest");
    std::fs::write(&manifest_path, &wrong_backup_bytes).expect("write wrong backup manifest");
    assert_replay_refused_without_mutation(&returning, &wrong_backup_bytes, &backup_file_bytes);
    std::fs::write(&manifest_path, &manifest_bytes).expect("restore backup manifest");

    let mut unsafe_unit_manifest = plan.clone();
    unsafe_unit_manifest.units[0].name = "../escape".to_string();
    let unsafe_unit_bytes =
        serde_json::to_vec(&unsafe_unit_manifest).expect("unsafe unit manifest");
    std::fs::write(&manifest_path, &unsafe_unit_bytes).expect("write unsafe unit manifest");
    assert_replay_refused_without_mutation(&returning, &unsafe_unit_bytes, &backup_file_bytes);
    std::fs::write(&manifest_path, &manifest_bytes).expect("restore unit manifest");

    let mut duplicate_unit_manifest = plan.clone();
    let first_unit = duplicate_unit_manifest.units[0].clone();
    duplicate_unit_manifest.units.push(first_unit);
    let duplicate_unit_bytes =
        serde_json::to_vec(&duplicate_unit_manifest).expect("duplicate unit manifest");
    std::fs::write(&manifest_path, &duplicate_unit_bytes).expect("write duplicate unit manifest");
    assert_replay_refused_without_mutation(&returning, &duplicate_unit_bytes, &backup_file_bytes);
    std::fs::write(&manifest_path, &manifest_bytes).expect("restore duplicate unit manifest");

    let mut corrupt_replay_backup = backup_file_bytes.clone();
    corrupt_replay_backup.push(b'!');
    std::fs::write(&backup_file, &corrupt_replay_backup).expect("corrupt backup before replay");
    assert_replay_refused_without_mutation(&returning, &manifest_bytes, &corrupt_replay_backup);
    std::fs::write(&backup_file, &backup_file_bytes).expect("restore backup before replay");

    let control_path = home.join("storage-install.json");
    let mut foreign_plan = plan.clone();
    foreign_plan.run_id = Uuid::new_v4();
    foreign_plan.backup_dir = plan
        .backup_dir
        .parent()
        .expect("backup root")
        .join(format!("{}-before-return", foreign_plan.run_id));
    let foreign_bytes = serde_json::to_vec(&foreign_plan).expect("foreign plan bytes");
    std::fs::write(&control_path, &foreign_bytes).expect("write foreign plan");
    assert!(returning.finish(&intent).is_err());
    assert_eq!(
        std::fs::read(&control_path).expect("foreign plan remains"),
        foreign_bytes
    );
    std::fs::write(&control_path, &plan_bytes).expect("restore exact plan");
    assert_eq!(
        returning
            .finish(&intent)
            .expect("replay matching-plan cleanup"),
        first
    );
    assert_eq!(install::read_plan(home).expect("plan"), None);
    assert_eq!(
        std::fs::read(&manifest_path).expect("retained manifest"),
        manifest_bytes
    );
    assert!(verify_backup(&plan).expect("retained backup"));
    assert!(staged_home.exists());
}

pub(super) async fn return_phase(
    pool: &Arc<PostgresPool>,
    source: &SqliteSource,
    home: &Path,
    threads: &[ThreadMetadata],
) {
    // Writes made while PostgreSQL was authoritative must come back with the return.
    remote_authority(pool, source, home).await;
    let remote_only = metadata(700, Utc::now(), SessionSource::Cli);
    PostgresThreadCatalog::new(pool.clone())
        .upsert_thread(&remote_only)
        .await
        .expect("remote-only thread");
    let queued = PostgresQueueStore::new(pool.clone())
        .enqueue(threads[0].id, "{\"text\":\"remote only\"}".to_string())
        .await
        .expect("remote-only queued message");
    let state_db_name = SqliteConfig::new_for_testing(home.abs())
        .state_db_path()
        .file_name()
        .expect("state database name")
        .to_string_lossy()
        .into_owned();

    let (returning, run_id, _staged_home) = staged_return(pool, home, "happy", true).await;
    let moved = returning.execute(run_id).await.expect("return");
    assert_eq!(moved.marker.active_backend, ActiveBackend::Local);
    assert_eq!(moved.identity.generation, 3);
    assert!(moved.marker.remote_ever_activated);
    assert_eq!(read_cutover(home).expect("intent"), None);
    assert_eq!(install::read_plan(home).expect("plan"), None);
    let state = dataset_state(pool, source).await;
    assert!(state.retired);
    assert_eq!(state.generation, 3);

    // The ordinary runtime opens the installed home and has the remote-only data.
    let runtime = StateRuntime::init(
        SqliteConfig::new_for_testing(home.abs()),
        "migration-provider".to_string(),
    )
    .await
    .expect("installed runtime");
    assert!(
        runtime
            .get_thread(remote_only.id)
            .await
            .expect("remote-only thread")
            .is_some()
    );
    let page = runtime
        .thread_queue()
        .list_page(threads[0].id, 0, 10)
        .await
        .expect("queue page");
    assert!(page.iter().any(|item| item.id == queued.id));
    runtime.close().await;

    // What the return replaced is kept, with a manifest that proves it.
    let backup = home
        .join("storage-backups")
        .join(format!("{run_id}-before-return"));
    let plan: InstallPlan =
        serde_json::from_slice(&std::fs::read(backup.join("manifest.json")).expect("manifest"))
            .expect("manifest json");
    assert!(verify_backup(&plan).expect("backup readback"));
    assert!(backup.join(&state_db_name).exists());

    // A retired dataset refuses every writer, and a return cannot run twice.
    let refused = PostgresQueueStore::new(pool.clone())
        .enqueue(threads[0].id, "{}".to_string())
        .await
        .expect_err("retired dataset");
    assert!(
        refused.to_string().contains("no longer accepts writes"),
        "{refused}"
    );
    assert!(matches!(
        returning.recover().await,
        Ok(RecoveryOutcome::Idle)
    ));

    // Crash after the intent: nothing was published, so recovery undoes it and reopens the
    // dataset exactly as it was.
    remote_authority(pool, source, home).await;
    let (returning, run_id, _) = staged_return(pool, home, "after-intent", true).await;
    returning.prepare(run_id).expect("prepare");
    assert!(matches!(
        returning.recover().await,
        Ok(RecoveryOutcome::RolledBack)
    ));
    assert_eq!(backend(home), ActiveBackend::Remote);
    assert_eq!(install::read_plan(home).expect("plan"), None);
    let reopened = dataset_state(pool, source).await;
    assert!(!reopened.migrating && !reopened.retired);
    PostgresQueueStore::new(pool.clone())
        .enqueue(threads[0].id, "{}".to_string())
        .await
        .expect("remote writes resume after the rollback");

    // Rollback lost its intent before plan cleanup failed. The remaining plan must
    // still reopen exactly its owned export instead of falsely reporting idle.
    remote_authority(pool, source, home).await;
    let (returning, run_id, _) = staged_return(pool, home, "rollback-plan-only", true).await;
    let intent = returning.prepare(run_id).expect("prepare");
    codex_storage_authority::abandon_cutover(home, &intent).expect("intent cleanup succeeded");
    assert!(install::read_plan(home).expect("retained plan").is_some());
    assert!(dataset_state(pool, source).await.migrating);
    assert!(matches!(
        returning.recover().await,
        Ok(RecoveryOutcome::RolledBack)
    ));
    assert!(install::read_plan(home).expect("settled plan").is_none());
    assert_eq!(backend(home), ActiveBackend::Remote);
    let reopened = dataset_state(pool, source).await;
    assert!(!reopened.migrating && !reopened.retired);
    PostgresQueueStore::new(pool.clone())
        .enqueue(threads[0].id, "{}".to_string())
        .await
        .expect("remote writes after plan-only rollback");

    // Lose the process at the cleanup boundary. SQL must already be committed and the plan
    // must still direct the next recovery to roll back, even for a verified export.
    remote_authority(pool, source, home).await;
    let (returning, run_id, staged_home) =
        staged_return(pool, home, "rollback-plan-interrupted", true).await;
    let intent = returning.prepare(run_id).expect("prepare");
    codex_storage_authority::abandon_cutover(home, &intent).expect("intent removed");
    let plan = install::read_plan(home).expect("read plan").expect("plan");
    let staged_source = SqliteSource::new(SqliteConfig::new_for_testing(staged_home.abs()))
        .relocated_from(home.to_path_buf());
    let exporter = Migrator::new(staged_source, pool.clone());
    let target = ActivationTarget {
        dataset_id: intent.dataset_id,
        generation: i64::try_from(intent.from_generation).expect("generation"),
    };
    assert!(matches!(
        exporter
            .abandon_export_after(run_id, target, false, || Err(MigrationError::Interrupted))
            .await,
        Err(MigrationError::Interrupted)
    ));
    assert_eq!(install::read_plan(home).expect("plan intact"), Some(plan));
    let reopened = dataset_state(pool, source).await;
    assert_eq!(reopened.run_id, Some(run_id));
    assert!(!reopened.migrating && !reopened.retired);
    assert!(matches!(
        returning.recover().await,
        Ok(RecoveryOutcome::RolledBack)
    ));
    assert!(install::read_plan(home).expect("recovered").is_none());
    assert_eq!(backend(home), ActiveBackend::Remote);
    assert_eq!(dataset_state(pool, source).await, reopened);

    // Local authority was published, but the completed return's plan remains.
    remote_authority(pool, source, home).await;
    let (returning, run_id, _) = staged_return(pool, home, "completed-plan-only", true).await;
    let intent = returning.prepare(run_id).expect("prepare");
    returning.publish(&intent).await.expect("retire");
    returning.install().expect("install");
    codex_storage_authority::complete_cutover(home, &intent).expect("authority published");
    assert!(install::read_plan(home).expect("cleanup pending").is_some());
    assert!(matches!(
        returning.recover().await,
        Ok(RecoveryOutcome::RolledForward { generation: 3 })
    ));
    assert!(install::read_plan(home).expect("cleaned plan").is_none());
    assert_eq!(backend(home), ActiveBackend::Local);
    assert!(dataset_state(pool, source).await.retired);
    assert!(matches!(
        returning.recover().await,
        Ok(RecoveryOutcome::Idle)
    ));

    // Lost acknowledgement: the dataset was retired but nothing local moved. Recovery installs
    // the staged files and flips the records.
    remote_authority(pool, source, home).await;
    let (returning, run_id, _) = staged_return(pool, home, "after-retire", true).await;
    let intent = returning.prepare(run_id).expect("prepare");
    returning.publish(&intent).await.expect("retire");
    assert!(matches!(
        load_authority(home),
        Err(codex_storage_authority::AuthorityError::Blocked(
            "cutover in progress"
        ))
    ));
    assert!(matches!(
        returning.recover().await,
        Ok(RecoveryOutcome::RolledForward { generation: 3 })
    ));
    assert_eq!(backend(home), ActiveBackend::Local);

    // Crash in the middle of the swap: the old database is already in the backup and the new one
    // is not in place yet.
    remote_authority(pool, source, home).await;
    let (returning, run_id, _) = staged_return(pool, home, "mid-swap", true).await;
    let intent = returning.prepare(run_id).expect("prepare");
    returning.publish(&intent).await.expect("retire");
    let plan = install::read_plan(home)
        .expect("plan")
        .expect("plan exists");
    let state_unit = plan
        .units
        .iter()
        .find(|unit| unit.name.ends_with(".sqlite") && !unit.backup_only)
        .expect("a database unit");
    std::fs::create_dir_all(&plan.backup_dir).expect("backup directory");
    std::fs::rename(
        home.join(&state_unit.name),
        plan.backup_dir.join(&state_unit.name),
    )
    .expect("half of the swap");
    assert!(matches!(
        returning.recover().await,
        Ok(RecoveryOutcome::RolledForward { generation: 3 })
    ));
    assert!(home.join(&state_unit.name).exists());
    assert!(plan.backup_dir.join(&state_unit.name).exists());

    // Another client moved the dataset to a generation this intent does not own.
    remote_authority(pool, source, home).await;
    let (returning, run_id, _) = staged_return(pool, home, "conflict", true).await;
    let intent = returning.prepare(run_id).expect("prepare");
    {
        let mut connection = pool.acquire().await.expect("connection");
        sqlx::query("UPDATE storage_activation SET state = 'open', generation = 9")
            .execute(&mut *connection)
            .await
            .expect("foreign generation");
    }
    assert!(matches!(
        returning.recover().await,
        Err(CutoverError::Conflict)
    ));
    assert_eq!(read_cutover(home).expect("intent"), Some(intent));

    // Cancelling before the dataset is retired keeps it authoritative and reopens it.
    remote_authority(pool, source, home).await;
    let (returning, run_id, _) = staged_return(pool, home, "cancelled", true).await;
    returning.prepare(run_id).expect("prepare");
    assert!(matches!(
        returning.abort().await,
        Ok(RecoveryOutcome::RolledBack)
    ));
    assert_eq!(backend(home), ActiveBackend::Remote);
    assert!(!dataset_state(pool, source).await.migrating);

    // An export that was never verified cannot retire the dataset, and the refusal undoes the
    // intent.
    remote_authority(pool, source, home).await;
    let (returning, run_id, _) = staged_return(pool, home, "unverified", false).await;
    let refused = returning.execute(run_id).await;
    assert!(
        matches!(
            refused,
            Err(CutoverError::Destination(MigrationError::NotVerified))
        ),
        "{refused:?}"
    );
    assert_eq!(read_cutover(home).expect("intent"), None);
    assert_eq!(backend(home), ActiveBackend::Remote);
    for plan_only in [false, true] {
        abandoned_return_survives_another_export(pool, source, home, plan_only).await;
    }
    completed_finish_is_repeatable(pool, source, home).await;
    reset_target(pool).await;
}
