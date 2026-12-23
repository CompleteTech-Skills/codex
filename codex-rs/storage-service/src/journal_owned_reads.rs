use super::*;
use std::ffi::OsStr;
use std::io::Read;
use std::os::unix::fs::MetadataExt;
impl Journal {
    pub(super) fn read_owned_record(
        &self,
        lease: &namespace::Namespace,
        name: &OsStr,
        expected: Uuid,
        mut file: std::fs::File,
        limit: usize,
    ) -> io::Result<(OperationRecord, usize)> {
        let before = file.metadata()?;
        namespace::Namespace::validate_file(&file)?;
        if before.len() > limit as u64 {
            return Err(invalid_record("operation record byte limit"));
        }
        let mut bytes = Vec::new();
        (&mut file).take(limit as u64 + 1).read_to_end(&mut bytes)?;
        let after = file.metadata()?;
        lease.verify_file(name, &file)?;
        if bytes.len() > limit
            || bytes.len() as u64 != before.len()
            || before.len() != after.len()
            || before.modified()? != after.modified()?
            || before.dev() != after.dev()
            || before.ino() != after.ino()
        {
            return Err(invalid_record("operation record changed or byte limit"));
        }
        let record: OperationRecord =
            serde_json::from_slice(&bytes).map_err(|_| invalid_record("operation record"))?;
        if record.operation_id != expected {
            return Err(invalid_record("operation record identity"));
        }
        self.admit_read(&record)?;
        Ok((record, bytes.len()))
    }
    pub(super) fn read_owned(&self, operation_id: Uuid) -> io::Result<Option<OperationRecord>> {
        self.validate_claim(operation_id)?;
        let lease = match self.owned_namespace(false) {
            Ok(lease) => lease,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let name = format!("{operation_id}.json");
        let file = match lease.open_regular(OsStr::new(&name), libc::O_RDONLY) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                lease.revalidate()?;
                if self.active_claim(operation_id)?.is_some() {
                    return Err(invalid_record("claimed record disappeared"));
                }
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        self.read_owned_record(
            &lease,
            OsStr::new(&name),
            operation_id,
            file,
            RECORD_BYTE_LIMIT,
        )
        .map(|(record, _)| Some(record))
    }
    fn read_listed_record(
        &self,
        lease: &namespace::Namespace,
        name: &OsStr,
        remaining: &mut usize,
    ) -> io::Result<OperationRecord> {
        let id = std::path::Path::new(name)
            .file_stem()
            .and_then(|part| part.to_str())
            .and_then(|part| Uuid::parse_str(part).ok())
            .ok_or_else(|| invalid_record("operation record filename"))?;
        if name.to_str() != Some(format!("{id}.json").as_str()) {
            return Err(invalid_record("operation record filename"));
        }
        let file = lease.open_regular(name, libc::O_RDONLY)?;
        // Charge even a failed decode against the display scan's byte budget.
        let size = usize::try_from(file.metadata()?.len())
            .map_err(|_| invalid_record("operation record byte limit"))?;
        if size > RECORD_BYTE_LIMIT || size > *remaining {
            return Err(invalid_record("operation record byte limit"));
        }
        *remaining -= size;
        self.read_owned_record(lease, name, id, file, size)
            .map(|(record, _)| record)
    }
    pub(super) fn list_owned(&self, mode: ListingMode) -> io::Result<Vec<OperationRecord>> {
        self.validate_claims()?;
        let lease = match self.owned_namespace(false) {
            Ok(lease) => lease,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        let mut records = Vec::new();
        let mut owners = std::collections::HashSet::new();
        let mut remaining = JOURNAL_BYTE_LIMIT;
        for name in lease.entries(RECORD_COUNT_LIMIT, mode)? {
            let path = std::path::Path::new(&name);
            if !path
                .extension()
                .and_then(|part| part.to_str())
                .is_some_and(|part| part.eq_ignore_ascii_case("json"))
            {
                continue;
            }
            match self.read_listed_record(&lease, &name, &mut remaining) {
                Ok(record) if owners.insert(record.operation_id) => records.push(record),
                _ if mode == ListingMode::Display => {}
                Ok(_) => return Err(invalid_record("duplicate operation owner")),
                Err(error) => return Err(error),
            }
        }
        lease.revalidate()?;
        self.validate_claims()?;
        records.sort_by_key(|record| (record.created_at_ms, record.operation_id));
        Ok(records)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn record() -> OperationRecord {
        OperationRecord {
            operation_id: Uuid::new_v4(),
            action: PlanAction::Return,
            plan_digest: "owned".into(),
            state: OperationState::Planned,
            run_id: None,
            return_source: None,
            created_at_ms: 1,
            updated_at_ms: 1,
            blocker: None,
            copied: Vec::new(),
        }
    }
    #[test]
    fn malformed_entries_consume_the_display_read_budget() {
        let home = tempfile::tempdir().unwrap();
        let journal = Journal::new(home.path());
        let lease = journal.owned_namespace(true).unwrap();
        let name = format!("{}.json", Uuid::new_v4());
        std::fs::write(journal.directory.join(&name), b"{").unwrap();
        let mut remaining = 1;
        assert!(
            journal
                .read_listed_record(&lease, OsStr::new(&name), &mut remaining)
                .is_err()
        );
        assert_eq!(remaining, 0);
    }
    #[test]
    fn display_keeps_ordered_valid_owners_and_skips_redirects_and_aliases() {
        let home = tempfile::tempdir().unwrap();
        let journal = Journal::new(home.path());
        let mut later = record();
        later.created_at_ms = 2;
        let earlier = record();
        journal.create(&later).unwrap();
        journal.create(&earlier).unwrap();
        let foreign = record();
        let path = home.path().join("foreign");
        std::fs::write(&path, serde_json::to_vec(&foreign).unwrap()).unwrap();
        std::os::unix::fs::symlink(&path, journal.path(foreign.operation_id)).unwrap();
        std::fs::copy(
            &path,
            journal
                .directory
                .join(format!("{}.json", foreign.operation_id.simple())),
        )
        .unwrap();
        assert!(journal.list_checked().is_err());
        assert_eq!(journal.list(), vec![earlier, later]);
        let lease = journal.owned_namespace(false).unwrap();
        assert_eq!(lease.entries(2, ListingMode::Display).unwrap().len(), 2);
        assert_eq!(
            lease.entries(2, ListingMode::Recovery).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
    #[test]
    fn repeated_cached_listing_then_new_updated_owner_never_reports_false_idle() {
        let home = tempfile::tempdir().unwrap();
        let journal = Journal::new(home.path());
        let first = record();
        journal.create(&first).unwrap();
        for _ in 0..2 {
            assert_eq!(journal.list_checked().unwrap(), vec![first.clone()]);
        }
        let mut second = record();
        second.operation_id = Uuid::from_u128(first.operation_id.as_u128() ^ 1);
        journal.create(&second).unwrap();
        second.state = OperationState::Ready;
        second.updated_at_ms += 1;
        journal.update(&second).unwrap();
        let mut expected = vec![first, second];
        expected.sort_by_key(|value| (value.created_at_ms, value.operation_id));
        assert_eq!(journal.list_checked().unwrap(), expected);
        assert_eq!(journal.list_checked().unwrap(), expected);
    }
    #[test]
    fn cached_namespace_disappearance_is_refusal_not_idle_or_absence() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let journal = Journal::new(&home);
        let value = record();
        journal.create(&value).unwrap();
        assert_eq!(
            journal.read(value.operation_id).unwrap(),
            Some(value.clone())
        );
        assert_eq!(journal.list_checked().unwrap(), vec![value.clone()]);
        std::fs::rename(&home, root.path().join("retained-original")).unwrap();
        assert!(journal.read(value.operation_id).is_err());
        assert!(journal.list_checked().is_err());
        assert!(journal.list().is_empty()); // Display only; never an idle authority receipt.
        assert_eq!(Journal::new(&home).read(value.operation_id).unwrap(), None);
    }
    #[test]
    fn claimed_read_refuses_a_different_owner_after_initial_validation() {
        let home = tempfile::tempdir().unwrap();
        let journal = Journal::new(home.path());
        let mut value = record();
        value.run_id = Some(Uuid::new_v4());
        journal.create(&value).unwrap();
        let claim = journal.claim_return(value.operation_id).unwrap();
        let lease = journal.owned_namespace(false).unwrap();
        let path = journal.path(value.operation_id);
        let name = path.file_name().unwrap();
        claim.revalidate().unwrap();
        let held = lease.open_regular(name, libc::O_RDONLY).unwrap();
        // Change the tuple in place, keeping the original file identity intact.
        value.run_id = Some(Uuid::new_v4());
        std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
        let error = journal
            .read_owned_record(&lease, name, value.operation_id, held, RECORD_BYTE_LIMIT)
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }
    #[test]
    fn retained_descriptor_replacement_cannot_adopt_foreign_record() {
        let home = tempfile::tempdir().unwrap();
        let journal = Journal::new(home.path());
        let value = record();
        journal.create(&value).unwrap();
        let lease = journal.owned_namespace(false).unwrap();
        let name = format!("{}.json", value.operation_id);
        let held = lease
            .open_regular(OsStr::new(&name), libc::O_RDONLY)
            .unwrap();
        std::fs::rename(
            journal.path(value.operation_id),
            home.path().join("original.json"),
        )
        .unwrap();
        std::fs::write(
            journal.path(value.operation_id),
            serde_json::to_vec(&value).unwrap(),
        )
        .unwrap();
        assert!(
            journal
                .read_owned_record(
                    &lease,
                    OsStr::new(&name),
                    value.operation_id,
                    held,
                    RECORD_BYTE_LIMIT
                )
                .is_err()
        );
        assert!(home.path().join("original.json").exists());
    }
}
