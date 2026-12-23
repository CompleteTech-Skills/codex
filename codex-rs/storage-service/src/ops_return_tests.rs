use super::*;
use pretty_assertions::assert_eq;

fn request(run_id: Uuid, state: OperationState) -> OperationRecord {
    OperationRecord {
        operation_id: Uuid::new_v4(),
        action: PlanAction::Return,
        plan_digest: "digest".into(),
        state,
        run_id: Some(run_id),
        return_source: None,
        created_at_ms: 1,
        updated_at_ms: 2,
        blocker: None,
        copied: Vec::new(),
    }
}

#[test]
fn only_the_current_run_can_own_planless_recovery() {
    let held = Uuid::new_v4();
    let stale = request(Uuid::new_v4(), OperationState::Failed);
    for state in [
        OperationState::Copying,
        OperationState::Verifying,
        OperationState::Failed,
        OperationState::Committing,
    ] {
        let current = request(held, state);
        assert_eq!(
            recovery_owner(vec![stale.clone(), current.clone()], Some(held), None),
            Ok(Some(current))
        );
    }
    assert_eq!(
        recovery_owner(vec![stale.clone()], Some(held), None),
        Ok(None)
    );
    assert_eq!(recovery_owner(vec![stale], None, None), Ok(None));
    assert_eq!(
        recovery_owner(vec![request(held, OperationState::Ready)], Some(held), None),
        Ok(None)
    );
}

#[test]
fn ambiguous_or_missing_ownership_cannot_trigger_recovery() {
    let held = Uuid::new_v4();
    let first = request(held, OperationState::Failed);
    let second = request(held, OperationState::Committing);
    let conflict = Err(StorageError(BlockerCode::OperationConflict));
    assert_eq!(
        recovery_owner(vec![first, second.clone()], Some(held), None),
        conflict
    );
    assert_eq!(
        recovery_owner(vec![second.clone()], Some(held), Some(Uuid::new_v4())),
        conflict
    );
    assert_eq!(recovery_owner(vec![second], None, None), conflict);
    assert_eq!(recovery_owner(Vec::new(), Some(held), Some(held)), conflict);
}

#[test]
fn completed_return_distinguishes_read_failure_from_owner_mismatch() {
    let source = ActivationTarget {
        dataset_id: Uuid::new_v4(),
        generation: 2,
    };
    let local = LocalIdentity {
        format_version: 1,
        dataset_id: source.dataset_id,
        instance_id: Uuid::new_v4(),
        home_id: Uuid::new_v4(),
        generation: 3,
    };
    let run_id = Uuid::new_v4();
    let retired = ActivationState {
        migrating: false,
        retired: true,
        run_id: Some(run_id),
        dataset_id: Some(source.dataset_id),
        generation: 3,
    };
    assert_eq!(
        check_completed_return(
            Err(MigrationError::Target("read".into())),
            run_id,
            source,
            &local
        ),
        Err(StorageError(BlockerCode::ConnectionFailed))
    );
    assert_eq!(
        check_completed_return(Ok(retired.clone()), Uuid::new_v4(), source, &local),
        Err(StorageError(BlockerCode::OperationConflict))
    );
    assert_eq!(
        check_completed_return(Ok(retired), run_id, source, &local),
        Ok(())
    );
}
