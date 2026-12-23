use super::*;
use codex_keyring_store::tests::MockKeyringStore;
use codex_state::SqliteConfig;
use codex_utils_absolute_path::test_support::PathExt;
use std::sync::Arc;
use std::sync::Mutex;
fn record(state: OperationState) -> OperationRecord {
    OperationRecord {
        operation_id: Uuid::from_u128(99),
        action: PlanAction::Return,
        plan_digest: "owned".into(),
        state,
        run_id: Some(Uuid::from_u128(100)),
        return_source: Some(ReturnSource {
            dataset_id: Uuid::from_u128(101),
            generation: 2,
            destination: "fixture".into(),
            failed_before_export: false,
        }),
        created_at_ms: 1,
        updated_at_ms: 2,
        blocker: None,
        copied: vec![],
    }
}
type Fixture = (
    Journal,
    Arc<Mutex<SyncProbe>>,
    Arc<Mutex<Vec<OperationRecord>>>,
);
fn fixture(home: &std::path::Path) -> Fixture {
    let probe = Arc::new(Mutex::new(SyncProbe::default()));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let mut journal = Journal::new(home).observed_by(Arc::new(move |value| {
        sink.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(value.clone())
    }));
    journal.sync_probe = Some(Arc::clone(&probe));
    (journal, probe, seen)
}
#[test]
fn ancestor_failure_no_record_or_observer_and_retry_reflushes_existing_directories() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("fresh/nested/home");
    let (journal, probe, seen) = fixture(&home);
    probe.lock().unwrap().fail = Some("ancestor-parent");
    let planned = record(OperationState::Planned);
    assert!(journal.create(&planned).is_err());
    assert!(journal.directory.is_dir());
    assert!(!journal.path(planned.operation_id).exists());
    assert!(seen.lock().unwrap().is_empty());
    probe.lock().unwrap().events.clear();
    journal.create(&planned).unwrap();
    let events = probe.lock().unwrap().events.clone();
    let expected: Vec<_> = std::path::absolute(&journal.directory)
        .unwrap()
        .ancestors()
        .skip(1)
        .map(|p| ("ancestor-parent", p.to_path_buf()))
        .collect();
    assert_eq!(&events[..expected.len()], expected.as_slice());
    assert_eq!(events[expected.len()].0, "record-file");
    assert_eq!(events[expected.len() + 1].0, "journal-parent");
    assert_eq!(*seen.lock().unwrap(), vec![planned.clone()]);
    assert_eq!(
        Journal::new(&home).read(planned.operation_id).unwrap(),
        Some(planned)
    );
}
#[test]
fn create_file_and_parent_failures_never_announce_success() {
    for phase in ["record-file", "journal-parent"] {
        let home = tempfile::tempdir().unwrap();
        let (journal, probe, seen) = fixture(home.path());
        probe.lock().unwrap().fail = Some(phase);
        let planned = record(OperationState::Planned);
        assert!(journal.create(&planned).is_err());
        assert!(seen.lock().unwrap().is_empty());
        // A visible complete record is evidence, not a durable success acknowledgment.
        assert_eq!(
            journal.read(planned.operation_id).unwrap(),
            Some(planned.clone())
        );
        assert!(journal.create(&planned).is_err());
        journal.update(&planned).unwrap();
        assert_eq!(*seen.lock().unwrap(), vec![planned]);
    }
}
#[test]
fn update_failure_preserves_old_before_rename_and_visible_new_after_rename_without_ack() {
    for phase in ["update-file", "journal-parent"] {
        let home = tempfile::tempdir().unwrap();
        let (journal, probe, seen) = fixture(home.path());
        let planned = record(OperationState::Planned);
        let ready = record(OperationState::Ready);
        journal.create(&planned).unwrap();
        seen.lock().unwrap().clear();
        probe.lock().unwrap().fail = Some(phase);
        assert!(journal.update(&ready).is_err());
        assert!(seen.lock().unwrap().is_empty());
        let expected = if phase == "update-file" {
            &planned
        } else {
            &ready
        };
        assert_eq!(
            journal.read(ready.operation_id).unwrap().as_ref(),
            Some(expected)
        );
        assert_eq!(
            journal
                .path(ready.operation_id)
                .with_extension("json.tmp")
                .exists(),
            phase == "update-file"
        );
        journal.update(&ready).unwrap();
        assert_eq!(*seen.lock().unwrap(), vec![ready.clone()]);
        assert_eq!(Journal::new(home.path()).list(), vec![ready.clone()]);
        assert_eq!(
            Journal::new(home.path())
                .list_checked()
                .expect("fresh recovered"),
            vec![ready]
        );
    }
}

#[tokio::test]
async fn terminal_service_retries_require_parent_sync_after_restart() {
    for state in [OperationState::Active, OperationState::Cancelled] {
        let home = tempfile::tempdir().unwrap();
        let expected = record(state);
        let id = expected.operation_id;
        {
            let (writer, probe, _) = fixture(home.path());
            writer.create(&record(OperationState::Committing)).unwrap();
            probe.lock().unwrap().fail = Some("journal-parent");
            assert!(writer.update(&expected).is_err());
            assert_eq!(writer.read(id).unwrap(), Some(expected.clone()));
        }

        let mut service = crate::StorageService::new(crate::StorageServiceInputs {
            codex_home: home.path().to_path_buf(),
            sqlite: SqliteConfig::new_for_testing(home.path().abs()),
            candidate: None,
            default_model_provider_id: "test".into(),
            host_label: "test".into(),
            keyring: Arc::new(MockKeyringStore::default()),
        });
        let (journal, probe, seen) = fixture(home.path());
        service.journal = journal;
        probe.lock().unwrap().fail = Some("journal-parent");
        for result in [
            Err(crate::StorageError(BlockerCode::Internal)),
            Ok(expected),
        ] {
            let actual = if state == OperationState::Active {
                service.activate(id).await
            } else {
                service.cancel(id).await
            };
            assert_eq!(actual, result);
        }
        assert_eq!(
            probe.lock().unwrap().events,
            vec![("journal-parent", home.path().join(DIRECTORY)); 2]
        );
        assert!(seen.lock().unwrap().is_empty());
    }
}
