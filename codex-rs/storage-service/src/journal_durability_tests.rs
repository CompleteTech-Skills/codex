use super::*;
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
            std::fs::read_dir(&journal.directory)
                .unwrap()
                .any(|entry| entry
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|value| value == "tmp")),
            phase == "update-file"
        );
        journal.update(&ready).unwrap();
        assert_eq!(*seen.lock().unwrap(), vec![ready.clone()]);
        assert_eq!(
            Journal::new(home.path()).list_checked().unwrap(),
            vec![ready]
        );
    }
}

#[test]
fn retry_reclaims_the_abandoned_update_at_the_entry_limit() {
    let home = tempfile::tempdir().unwrap();
    let (journal, probe, seen) = fixture(home.path());
    let planned = record(OperationState::Planned);
    let ready = record(OperationState::Ready);
    journal.create(&planned).unwrap();
    for index in 1..RECORD_COUNT_LIMIT {
        std::fs::File::create(journal.directory.join(format!("{index}.lock"))).unwrap();
    }
    for _ in 0..2 {
        probe.lock().unwrap().fail = Some("update-file");
        assert!(journal.update(&ready).is_err());
        assert_eq!(
            std::fs::read_dir(&journal.directory).unwrap().count(),
            RECORD_COUNT_LIMIT + 1
        );
    }
    assert_eq!(*seen.lock().unwrap(), vec![planned]);
    let fresh = Journal::new(home.path());
    fresh.update(&ready).unwrap();
    assert_eq!(fresh.list_checked().unwrap(), vec![ready]);
}

#[test]
fn retry_preserves_untrusted_or_busy_temporary_entries() {
    let home = tempfile::tempdir().unwrap();
    let journal = Journal::new(home.path());
    let planned = record(OperationState::Planned);
    let ready = record(OperationState::Ready);
    journal.create(&planned).unwrap();
    let temporary = || {
        journal.directory.join(format!(
            "{}.{}.json.tmp",
            planned.operation_id,
            Uuid::new_v4()
        ))
    };
    let foreign = temporary();
    let mut other = ready.clone();
    other.run_id = Some(Uuid::new_v4());
    let foreign_bytes = serde_json::to_vec(&other).unwrap();
    std::fs::write(&foreign, &foreign_bytes).unwrap();
    let busy = temporary();
    let bytes = serde_json::to_vec(&ready).unwrap();
    std::fs::write(&busy, &bytes).unwrap();
    let held = std::fs::File::open(&busy).unwrap();
    held.try_lock().unwrap();
    let malformed = temporary();
    std::fs::write(&malformed, b"{").unwrap();
    let link = temporary();
    std::os::unix::fs::symlink(&busy, &link).unwrap();
    journal.update(&ready).unwrap();
    assert_eq!(std::fs::read(&busy).unwrap(), bytes);
    assert_eq!(std::fs::read(foreign).unwrap(), foreign_bytes);
    assert_eq!(std::fs::read(malformed).unwrap(), b"{");
    assert_eq!(std::fs::read_link(link).unwrap(), busy);
}

#[test]
fn both_record_inodes_exclude_other_writers_until_acknowledgment() {
    let home = tempfile::tempdir().unwrap();
    let journal = Journal::new(home.path());
    let planned = record(OperationState::Planned);
    let ready = record(OperationState::Ready);
    journal.create(&planned).unwrap();
    let old = std::fs::File::open(journal.path(planned.operation_id)).unwrap();
    old.try_lock().unwrap();
    assert!(journal.update(&ready).is_err());
    assert_eq!(journal.read(planned.operation_id).unwrap(), Some(planned));
    assert_eq!(std::fs::read_dir(&journal.directory).unwrap().count(), 1);
    drop(old);

    // A fresh handle opened by the observer sees the replacement after rename.
    let competitor = Journal::new(home.path());
    let updating = journal.observed_by(Arc::new(move |_| {
        assert!(
            competitor
                .update(&record(OperationState::Cancelled))
                .is_err()
        );
    }));
    updating.update(&ready).unwrap();
    assert_eq!(updating.read(ready.operation_id).unwrap(), Some(ready));
    updating.update(&record(OperationState::Active)).unwrap();
}

#[test]
fn replacement_rejects_a_different_export_owner_for_the_same_operation_id() {
    let home = tempfile::tempdir().unwrap();
    let journal = Journal::new(home.path());
    let planned = record(OperationState::Planned);
    journal.create(&planned).unwrap();
    let mut other = record(OperationState::Ready);
    other.run_id = Some(Uuid::new_v4());
    assert!(journal.update(&other).is_err());
    assert_eq!(journal.list_checked().unwrap(), vec![planned]);
}

#[test]
fn forward_migration_can_bind_its_initial_run_once() {
    let home = tempfile::tempdir().unwrap();
    let journal = Journal::new(home.path());
    let mut migrating = record(OperationState::Copying);
    migrating.action = PlanAction::Migrate;
    migrating.return_source = None;
    migrating.run_id = None;
    journal.create(&migrating).unwrap();
    migrating.state = OperationState::Verifying;
    migrating.run_id = Some(Uuid::new_v4());
    journal.update(&migrating).unwrap();
    let mut stale = migrating.clone();
    stale.run_id = None;
    assert!(journal.update(&stale).is_err());
    assert_eq!(journal.list_checked().unwrap(), vec![migrating]);
}
