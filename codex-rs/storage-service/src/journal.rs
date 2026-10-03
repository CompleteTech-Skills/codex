//! Durable operation records, so a restart or a reconnecting client can find an operation again
//! and a repeated request never starts a second copy of it.

use crate::BlockerCode;
use crate::PlanAction;
use serde::Deserialize;
use serde::Serialize;
use std::io;
use std::io::Write;
use std::path::PathBuf;
use uuid::Uuid;

const DIRECTORY: &str = "storage-operations";

/// Where an operation is in its life.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationState {
    Planned,
    Copying,
    Verifying,
    /// The copy is verified and waiting for the explicit step that makes it authoritative.
    Ready,
    Committing,
    Active,
    Failed,
    Cancelled,
}

impl OperationState {
    /// Whether the operation can still change without a new request.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Active | Self::Failed | Self::Cancelled)
    }
}

/// One operation as it is stored and reported.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct OperationRecord {
    pub operation_id: Uuid,
    pub action: PlanAction,
    /// The plan the operator confirmed; a changed world makes it stale.
    pub plan_digest: String,
    pub state: OperationState,
    /// The migration run in the destination, once one exists.
    pub run_id: Option<Uuid>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub blocker: Option<BlockerCode>,
    /// Rows copied so far, by domain name.
    pub copied: Vec<(String, u64)>,
}

/// The operation records of one home.
pub(crate) struct Journal {
    directory: PathBuf,
    observer: Option<Observer>,
    #[cfg(all(test, unix))]
    sync_probe: Option<std::sync::Arc<std::sync::Mutex<SyncProbe>>>,
}

/// Called with every record the journal durably writes.
pub type Observer = std::sync::Arc<dyn Fn(&OperationRecord) + Send + Sync>;

impl Journal {
    pub(crate) fn new(codex_home: &std::path::Path) -> Self {
        Self {
            directory: codex_home.join(DIRECTORY),
            observer: None,
            #[cfg(all(test, unix))]
            sync_probe: None,
        }
    }

    pub(crate) fn observed_by(mut self, observer: Observer) -> Self {
        self.observer = Some(observer);
        self
    }

    fn notify(&self, record: &OperationRecord) {
        if let Some(observer) = &self.observer {
            observer(record);
        }
    }

    fn path(&self, operation_id: Uuid) -> PathBuf {
        self.directory.join(format!("{operation_id}.json"))
    }

    /// Record a new operation; fails if the id is already taken.
    pub(crate) fn create(&self, record: &OperationRecord) -> io::Result<()> {
        #[cfg(unix)]
        self.create_durable_directory()?;
        #[cfg(not(unix))]
        std::fs::create_dir_all(&self.directory)?;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.path(record.operation_id))?;
        serde_json::to_writer(&mut file, record).map_err(io::Error::other)?;
        file.write_all(b"\n")?;
        #[cfg(unix)]
        self.sync(&file, &self.path(record.operation_id), "record-file")?;
        #[cfg(not(unix))]
        file.sync_all()?;
        #[cfg(unix)]
        self.sync(
            &std::fs::File::open(&self.directory)?,
            &self.directory,
            "journal-parent",
        )?;
        self.notify(record);
        Ok(())
    }

    /// Replace a record atomically.
    pub(crate) fn update(&self, record: &OperationRecord) -> io::Result<()> {
        let path = self.path(record.operation_id);
        let temporary = path.with_extension("json.tmp");
        let mut file = std::fs::File::create(&temporary)?;
        serde_json::to_writer(&mut file, record).map_err(io::Error::other)?;
        file.write_all(b"\n")?;
        #[cfg(unix)]
        self.sync(&file, &temporary, "update-file")?;
        #[cfg(not(unix))]
        file.sync_all()?;
        std::fs::rename(temporary, path)?;
        #[cfg(unix)]
        self.sync(
            &std::fs::File::open(&self.directory)?,
            &self.directory,
            "journal-parent",
        )?;
        self.notify(record);
        Ok(())
    }

    pub(crate) fn read(&self, operation_id: Uuid) -> io::Result<Option<OperationRecord>> {
        match std::fs::read(self.path(operation_id)) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "operation record")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Every readable record, oldest first. Unreadable files are skipped, not trusted.
    pub(crate) fn list(&self) -> Vec<OperationRecord> {
        let Ok(entries) = std::fs::read_dir(&self.directory) else {
            return Vec::new();
        };
        let mut records: Vec<OperationRecord> = entries
            .flatten()
            .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "json"))
            .filter_map(|entry| std::fs::read(entry.path()).ok())
            .filter_map(|bytes| serde_json::from_slice(&bytes).ok())
            .collect();
        records.sort_by_key(|record| (record.created_at_ms, record.operation_id));
        records
    }
}

#[cfg(unix)]
impl Journal {
    fn sync(
        &self,
        file: &std::fs::File,
        path: &std::path::Path,
        phase: &'static str,
    ) -> io::Result<()> {
        #[cfg(test)]
        self.crash_boundary(phase, /*after*/ false)?;
        #[cfg(test)]
        if let Some(probe) = &self.sync_probe {
            let mut probe = probe
                .lock()
                .map_err(|_| io::Error::other("sync probe poisoned"))?;
            probe.events.push((phase, path.to_path_buf()));
            if probe.fail == Some(phase) {
                probe.fail = None;
                return Err(io::Error::other("injected sync refusal"));
            }
        }
        #[cfg(not(test))]
        let _ = (path, phase);
        file.sync_all()?;
        #[cfg(test)]
        self.crash_boundary(phase, /*after*/ true)?;
        Ok(())
    }
    #[cfg(test)]
    fn crash_boundary(&self, phase: &'static str, after: bool) -> io::Result<()> {
        if let Some(probe) = &self.sync_probe {
            let probe = probe
                .lock()
                .map_err(|_| io::Error::other("sync probe poisoned"))?;
            if let Some((expected, expected_after, witness)) = &probe.crash
                && *expected == phase
                && *expected_after == after
            {
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(witness)?;
                write!(file, "{phase}:{after}")?;
                file.sync_all()?;
                // Process-crash control: no stack unwinding or observer notification.
                std::process::exit(87);
            }
        }
        Ok(())
    }
    fn create_durable_directory(&self) -> io::Result<()> {
        let absolute = std::path::absolute(&self.directory)?;
        std::fs::create_dir_all(&absolute)?;
        for parent in absolute.ancestors().skip(1) {
            self.sync(&std::fs::File::open(parent)?, parent, "ancestor-parent")?;
        }
        Ok(())
    }
}
#[cfg(all(test, unix))]
#[derive(Default)]
struct SyncProbe {
    fail: Option<&'static str>,
    events: Vec<(&'static str, PathBuf)>,
    crash: Option<(&'static str, bool, PathBuf)>,
}

#[cfg(test)]
#[path = "journal_tests.rs"]
mod tests;

#[cfg(all(test, unix))]
#[path = "journal_durability_tests.rs"]
mod durability_tests;

#[cfg(all(test, unix))]
#[path = "journal_crash_tests.rs"]
mod crash_tests;
