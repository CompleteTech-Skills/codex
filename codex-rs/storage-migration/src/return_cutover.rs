//! Handing authority back from PostgreSQL to local files.
//!
//! The dataset is exported into a staged home while it is closed to writers, verified, and then
//! swapped in: the intent is recorded, PostgreSQL is retired, the staged files replace the live
//! ones with everything they replace kept in a backup, and the authority records flip last.
//! [`ReturnCutover::recover`] settles an interruption from the evidence on both sides. Nothing
//! is deleted, and the retired dataset stays in PostgreSQL.

use crate::ActivationTarget;
use crate::CutoverError;
use crate::MigrationError;
use crate::Migrator;
use crate::RecoveryOutcome;
use crate::install;
use codex_storage_authority::ActiveBackend;
use codex_storage_authority::CutoverIntent;
use codex_storage_authority::LocalAuthority;
use codex_storage_authority::abandon_cutover;
use codex_storage_authority::begin_cutover;
use codex_storage_authority::complete_cutover;
use codex_storage_authority::load_authority;
use codex_storage_authority::read_cutover;
use std::path::PathBuf;
use uuid::Uuid;

fn io_error(error: std::io::Error) -> CutoverError {
    CutoverError::Authority(error.to_string())
}

fn authority(error: codex_storage_authority::AuthorityError) -> CutoverError {
    CutoverError::Authority(error.to_string())
}

/// SQL recovery can span multiple transactions. Recheck the local evidence immediately
/// before removal. Loading authority also refuses a newly recorded cutover intent.
fn discard_unchanged_plan(
    home: &std::path::Path,
    expected_authority: &LocalAuthority,
    expected_plan: &install::InstallPlan,
) -> Result<(), MigrationError> {
    let current = codex_storage_authority::load_authority(home)
        .map_err(|error| MigrationError::Staging(error.to_string()))?;
    let plan =
        install::read_plan(home).map_err(|error| MigrationError::Staging(error.to_string()))?;
    if &current != expected_authority || plan.as_ref() != Some(expected_plan) {
        return Err(MigrationError::TargetBusy);
    }
    install::discard_plan(home).map_err(|error| MigrationError::Staging(error.to_string()))
}

/// The return of one home from one retired dataset.
pub struct ReturnCutover {
    home: PathBuf,
    staged_home: PathBuf,
    migrator: Migrator,
}

impl ReturnCutover {
    /// `migrator` must be the export migrator whose source is the staged home.
    pub fn new(home: PathBuf, staged_home: PathBuf, migrator: Migrator) -> Self {
        Self {
            home,
            staged_home,
            migrator,
        }
    }

    fn matching_plan(&self, run_id: Uuid) -> Result<install::InstallPlan, CutoverError> {
        let plan = install::read_plan(&self.home)
            .map_err(io_error)?
            .ok_or_else(|| CutoverError::Authority("the install plan is missing".to_string()))?;
        install::validate_plan_identity(&self.home, &self.staged_home, run_id, &plan)
            .map_err(|_| CutoverError::Conflict)?;
        Ok(plan)
    }

    fn ensure_current_intent(
        &self,
        expected: Option<&CutoverIntent>,
    ) -> Result<(), MigrationError> {
        let current =
            read_cutover(&self.home).map_err(|error| MigrationError::Staging(error.to_string()))?;
        if current.as_ref() != expected {
            return Err(MigrationError::TargetBusy);
        }
        Ok(())
    }

    fn ensure_current_plan(
        &self,
        expected: Option<&install::InstallPlan>,
    ) -> Result<(), MigrationError> {
        let current = install::read_plan(&self.home)
            .map_err(|error| MigrationError::Staging(error.to_string()))?;
        if current.as_ref() != expected {
            return Err(MigrationError::TargetBusy);
        }
        if let Some(plan) = current.as_ref() {
            install::validate_plan_identity(&self.home, &self.staged_home, plan.run_id, plan)
                .map_err(|error| MigrationError::Staging(error.to_string()))?;
        }
        Ok(())
    }

    fn install_plan(&self, plan: &install::InstallPlan) -> Result<(), CutoverError> {
        install::validate_plan_identity(&self.home, &self.staged_home, plan.run_id, plan)
            .map_err(|_| CutoverError::Conflict)?;
        install::install(&self.home, plan).map_err(io_error)
    }

    /// Record the intent and the swap plan. Nothing else changes yet.
    pub fn prepare(&self, run_id: Uuid) -> Result<CutoverIntent, CutoverError> {
        self.migrator.check_return_fence(run_id)?;
        install::validate_staged_sqlite_sidecars(&self.staged_home).map_err(io_error)?;
        let intent = begin_cutover(&self.home, run_id, ActiveBackend::Local).map_err(authority)?;
        if let Err(error) = install::plan_install(&self.home, &self.staged_home, run_id) {
            self.migrator.check_return_fence(run_id)?;
            abandon_cutover(&self.home, &intent).map_err(authority)?;
            return Err(io_error(error));
        }
        Ok(intent)
    }

    /// Close the dataset to every writer for good. Safe to repeat.
    pub async fn publish(&self, intent: &CutoverIntent) -> Result<(), CutoverError> {
        let generation = i64::try_from(intent.to_generation).map_err(|_| CutoverError::Conflict)?;
        self.migrator
            .retire(
                intent.run_id,
                ActivationTarget {
                    dataset_id: intent.dataset_id,
                    generation,
                },
            )
            .await?;
        Ok(())
    }

    /// Replace the live files with the staged ones, keeping what they replace. Safe to repeat.
    pub fn install(&self) -> Result<(), CutoverError> {
        self.migrator.check_return_owner()?;
        let intent = read_cutover(&self.home).map_err(authority)?;
        let Some(intent) = intent else {
            return Err(CutoverError::Conflict);
        };
        if intent.target != ActiveBackend::Local {
            return Err(CutoverError::Conflict);
        }
        let plan = self.matching_plan(intent.run_id)?;
        self.migrator.check_return_fence(plan.run_id)?;
        self.install_plan(&plan)?;
        self.migrator.check_return_fence(plan.run_id)?;
        Ok(())
    }

    /// Flip the authority records to local, then forget the plan. Safe to repeat.
    pub fn finish(&self, intent: &CutoverIntent) -> Result<LocalAuthority, CutoverError> {
        self.migrator.check_return_fence(intent.run_id)?;
        if intent.target != ActiveBackend::Local {
            return Err(CutoverError::Conflict);
        }
        let current = read_cutover(&self.home).map_err(authority)?;
        if current.is_none() {
            let current_plan = install::read_plan(&self.home).map_err(io_error)?;
            let moved = load_authority(&self.home).map_err(authority)?;
            if moved.marker.active_backend != ActiveBackend::Local
                || moved.identity.dataset_id != intent.dataset_id
                || moved.identity.generation != intent.to_generation
                || moved.identity.format_version != intent.format_version
                || intent.from_generation.checked_add(1) != Some(intent.to_generation)
            {
                return Err(CutoverError::Conflict);
            }
            let plan = install::read_backup_plan(&self.home, intent.run_id).map_err(io_error)?;
            install::validate_plan_identity(&self.home, &self.staged_home, intent.run_id, &plan)
                .map_err(|_| CutoverError::Conflict)?;
            if current_plan
                .as_ref()
                .is_some_and(|current| current != &plan)
            {
                return Err(CutoverError::Conflict);
            }
            if !install::verify_backup(&plan).map_err(io_error)? {
                return Err(CutoverError::Conflict);
            }
            self.ensure_current_intent(None)?;
            self.ensure_current_plan(current_plan.as_ref())?;
            self.migrator.check_return_fence(intent.run_id)?;
            if current_plan.is_some() {
                install::discard_plan(&self.home).map_err(io_error)?;
            }
            return Ok(moved);
        }
        if current.as_ref() != Some(intent) {
            return Err(CutoverError::Conflict);
        }
        let plan = self.matching_plan(intent.run_id)?;
        let backup_plan = install::read_backup_plan(&self.home, intent.run_id).map_err(io_error)?;
        install::validate_plan_identity(&self.home, &self.staged_home, intent.run_id, &backup_plan)
            .map_err(|_| CutoverError::Conflict)?;
        if backup_plan != plan || !install::verify_backup(&backup_plan).map_err(io_error)? {
            return Err(CutoverError::Conflict);
        }
        self.migrator.check_return_fence(intent.run_id)?;
        let moved = complete_cutover(&self.home, intent).map_err(authority)?;
        self.ensure_current_plan(Some(&plan))?;
        self.migrator.check_return_fence(intent.run_id)?;
        install::discard_plan(&self.home).map_err(io_error)?;
        Ok(moved)
    }

    /// Run the whole protocol for a verified export.
    pub async fn execute(&self, run_id: Uuid) -> Result<LocalAuthority, CutoverError> {
        let intent = self.prepare(run_id)?;
        match self.publish(&intent).await {
            Ok(()) => {}
            Err(CutoverError::Destination(
                refusal @ (MigrationError::NotVerified
                | MigrationError::TargetBusy
                | MigrationError::GenerationNotAdvancing),
            )) => {
                self.migrator.check_return_fence(intent.run_id)?;
                abandon_cutover(&self.home, &intent).map_err(authority)?;
                self.migrator.check_return_fence(intent.run_id)?;
                install::discard_plan(&self.home).map_err(io_error)?;
                return Err(CutoverError::Destination(refusal));
            }
            Err(_) => return Err(CutoverError::Uncertain),
        }
        self.install()?;
        self.finish(&intent)
    }

    /// Settle an interrupted return from the evidence on both sides.
    pub async fn recover(&self) -> Result<RecoveryOutcome, CutoverError> {
        self.migrator.check_return_owner()?;
        let Some(intent) = read_cutover(&self.home).map_err(authority)? else {
            let Some(plan) = install::read_plan(&self.home).map_err(io_error)? else {
                return Ok(RecoveryOutcome::Idle);
            };
            install::validate_plan_identity(&self.home, &self.staged_home, plan.run_id, &plan)
                .map_err(|_| CutoverError::Conflict)?;
            let local = codex_storage_authority::authority_state(&self.home).map_err(authority)?;
            let remote = self.migrator.activation_state().await?;
            match local {
                codex_storage_authority::AuthorityState::Local(local) => {
                    let generation = i64::try_from(local.identity.generation)
                        .map_err(|_| CutoverError::Conflict)?;
                    if !remote.retired
                        || remote.run_id != Some(plan.run_id)
                        || remote.dataset_id != Some(local.identity.dataset_id)
                        || remote.generation != generation
                    {
                        return Err(CutoverError::Conflict);
                    }
                    self.migrator.check_return_fence(plan.run_id)?;
                    discard_unchanged_plan(&self.home, &local, &plan)?;
                    return Ok(RecoveryOutcome::RolledForward {
                        generation: local.identity.generation,
                    });
                }
                codex_storage_authority::AuthorityState::Remote(local) => {
                    let generation = i64::try_from(local.identity.generation)
                        .map_err(|_| CutoverError::Conflict)?;
                    // The plan is the last evidence of cancellation. Only clear it after
                    // the exact export is durably abandoned and rechecked under lock.
                    return self
                        .rollback_export(
                            &remote,
                            plan.run_id,
                            ActivationTarget {
                                dataset_id: local.identity.dataset_id,
                                generation,
                            },
                            || {
                                self.migrator.check_return_fence(plan.run_id)?;
                                discard_unchanged_plan(&self.home, &local, &plan)
                            },
                        )
                        .await;
                }
                _ => return Err(CutoverError::Conflict),
            }
        };
        if intent.target != ActiveBackend::Local {
            return Err(CutoverError::Conflict);
        }
        let remote = self.migrator.activation_state().await?;
        let to_generation =
            i64::try_from(intent.to_generation).map_err(|_| CutoverError::Conflict)?;
        if remote.retired
            && remote.run_id == Some(intent.run_id)
            && remote.generation == to_generation
            && remote.dataset_id == Some(intent.dataset_id)
        {
            self.install()?;
            let moved = self.finish(&intent)?;
            return Ok(RecoveryOutcome::RolledForward {
                generation: moved.identity.generation,
            });
        }
        let from_generation =
            i64::try_from(intent.from_generation).map_err(|_| CutoverError::Conflict)?;
        if intent.from_generation.checked_add(1) != Some(intent.to_generation) {
            return Err(CutoverError::Conflict);
        }
        let source = ActivationTarget {
            dataset_id: intent.dataset_id,
            generation: from_generation,
        };
        let plan = install::read_plan(&self.home).map_err(io_error)?;
        if let Some(plan) = &plan {
            install::validate_plan_identity(&self.home, &self.staged_home, intent.run_id, plan)
                .map_err(|_| CutoverError::Conflict)?;
        }
        let cleanup = || {
            self.ensure_current_intent(Some(&intent))?;
            self.ensure_current_plan(plan.as_ref())?;
            self.migrator.check_return_fence(intent.run_id)?;
            abandon_cutover(&self.home, &intent)
                .map_err(|error| MigrationError::Staging(error.to_string()))?;
            if plan.is_some() {
                self.ensure_current_intent(None)?;
                self.ensure_current_plan(plan.as_ref())?;
                self.migrator.check_return_fence(intent.run_id)?;
                install::discard_plan(&self.home)
                    .map_err(|error| MigrationError::Staging(error.to_string()))?;
            }
            Ok(())
        };
        self.rollback_export(&remote, intent.run_id, source, cleanup)
            .await
    }

    // The intent may have been removed before a crash left the plan behind.
    // Either set of local markers requires the same remote proof.
    async fn rollback_export(
        &self,
        remote: &crate::ActivationState,
        run_id: Uuid,
        source: ActivationTarget,
        cleanup: impl FnOnce() -> Result<(), MigrationError>,
    ) -> Result<RecoveryOutcome, CutoverError> {
        let held = remote
            .rollback_holder(run_id, source)
            .ok_or(CutoverError::Conflict)?;
        if held == run_id {
            self.migrator
                .abandon_export_after(run_id, source, false, cleanup)
                .await?;
        } else {
            // A newer run is never ours to abandon, even on the same generation.
            self.migrator
                .cleanup_superseded_export(run_id, held, source, &self.staged_home, cleanup)
                .await?;
        }
        Ok(RecoveryOutcome::RolledBack)
    }

    /// Cancel before the dataset was retired. Afterwards the return can only finish.
    pub async fn abort(&self) -> Result<RecoveryOutcome, CutoverError> {
        match self.recover().await? {
            RecoveryOutcome::RolledForward { .. } => Err(CutoverError::AlreadyActivated),
            outcome @ (RecoveryOutcome::RolledBack | RecoveryOutcome::Idle) => Ok(outcome),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_only_cleanup_requires_unchanged_local_evidence() {
        let directory = tempfile::tempdir().expect("home");
        let home = directory.path();
        let local = codex_storage_authority::attach_remote_dataset(home, Uuid::new_v4(), 2)
            .expect("remote authority");
        let staging = home.join("staging");
        std::fs::create_dir(&staging).expect("staging");
        let plan = install::plan_install(home, &staging, Uuid::new_v4()).expect("plan");
        let intent = begin_cutover(home, Uuid::new_v4(), ActiveBackend::Local).expect("new intent");
        assert!(discard_unchanged_plan(home, &local, &plan).is_err());
        assert_eq!(read_cutover(home).expect("intent"), Some(intent.clone()));
        abandon_cutover(home, &intent).expect("settle intent");

        let mut stale_authority = local.clone();
        stale_authority.identity.generation += 1;
        let mut stale_plan = plan.clone();
        stale_plan.run_id = Uuid::new_v4();
        assert!(matches!(
            discard_unchanged_plan(home, &stale_authority, &plan),
            Err(MigrationError::TargetBusy)
        ));
        assert!(matches!(
            discard_unchanged_plan(home, &local, &stale_plan),
            Err(MigrationError::TargetBusy)
        ));
        assert_eq!(
            install::read_plan(home).expect("preserved"),
            Some(plan.clone())
        );
        discard_unchanged_plan(home, &local, &plan).expect("exact markers");
        assert!(install::read_plan(home).expect("removed").is_none());
    }
}
