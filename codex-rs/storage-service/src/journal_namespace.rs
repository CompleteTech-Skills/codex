//! Unix descriptor-relative journal namespace. Caller must fence cooperative writers.
use std::ffi::CString;
use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::os::fd::FromRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Component;
use std::path::Path;

pub(super) struct Namespace {
    chain: Vec<File>,
    names: Vec<CString>,
}
fn name(value: &OsStr) -> io::Result<CString> {
    let bytes = value.as_bytes();
    if bytes.is_empty() || bytes == b"." || bytes == b".." || bytes.contains(&b'/') {
        return Err(io::Error::other("journal component is not relative"));
    }
    CString::new(bytes).map_err(|_| io::Error::other("journal component contains NUL"))
}
fn from_fd(fd: libc::c_int) -> io::Result<File> {
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: successful native open returned a new, uniquely owned descriptor.
    Ok(unsafe { File::from_raw_fd(fd) })
}
fn directory(parent: &File, component: &CString) -> io::Result<File> {
    // SAFETY: live retained parent descriptor and bounded NUL-terminated component.
    from_fd(unsafe {
        libc::openat(
            parent.as_raw_fd(),
            component.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    })
}
fn same(left: &File, right: &File) -> io::Result<bool> {
    let a = left.metadata()?;
    let b = right.metadata()?;
    Ok(a.dev() == b.dev() && a.ino() == b.ino())
}
fn current_uid() -> libc::uid_t {
    // SAFETY: geteuid has no arguments and returns the current effective principal.
    unsafe { libc::geteuid() }
}
fn owned_directory(file: &File, sticky_ancestor: bool) -> io::Result<()> {
    let metadata = file.metadata()?;
    // SAFETY: geteuid has no arguments and returns the current effective principal.
    let uid = current_uid();
    if !metadata.is_dir()
        || (metadata.uid() != uid && metadata.uid() != 0)
        || (!sticky_ancestor && metadata.uid() != uid)
    {
        return Err(io::Error::other("journal ancestor owner/type refused"));
    }
    if metadata.mode() & 0o022 != 0 && !(sticky_ancestor && metadata.mode() & 0o1000 != 0) {
        return Err(io::Error::other(
            "journal ancestor permits foreign mutation",
        ));
    }
    Ok(())
}
impl Namespace {
    pub(super) fn acquire(path: &Path, create: bool) -> io::Result<Self> {
        if path.as_os_str().as_bytes().len() > 65536 {
            return Err(io::Error::other("journal namespace byte limit"));
        }
        let absolute = std::path::absolute(path)?;
        if absolute.as_os_str().as_bytes().len() > 65536 {
            return Err(io::Error::other("journal namespace byte limit"));
        }
        let names = absolute
            .components()
            .filter_map(|part| match part {
                Component::RootDir => None,
                Component::Normal(value) => Some(name(value)),
                _ => Some(Err(io::Error::other("journal path traversal refused"))),
            })
            .collect::<io::Result<Vec<_>>>()?;
        if names.is_empty() || names.len() > 128 || absolute.as_os_str().as_bytes().len() > 65536 {
            return Err(io::Error::other("journal namespace depth/byte limit"));
        }
        let root = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open("/")?;
        owned_directory(&root, true)?;
        let mut chain = vec![root];
        for (index, component) in names.iter().enumerate() {
            let parent = chain
                .last()
                .ok_or_else(|| io::Error::other("journal parent missing"))?;
            let child = match directory(parent, component) {
                Ok(child) => child,
                Err(error) if create && error.kind() == io::ErrorKind::NotFound => {
                    // SAFETY: retained directory and valid relative component; restrictive new mode.
                    if unsafe { libc::mkdirat(parent.as_raw_fd(), component.as_ptr(), 0o700) } != 0
                    {
                        let error = io::Error::last_os_error();
                        if error.kind() != io::ErrorKind::AlreadyExists {
                            return Err(error);
                        }
                    }
                    directory(parent, component)?
                }
                Err(error) => return Err(error),
            };
            owned_directory(&child, index + 1 < names.len())?;
            if parent.metadata()?.mode() & 0o022 != 0 && child.metadata()?.uid() != current_uid() {
                return Err(io::Error::other("sticky ancestor child owner refused"));
            }
            chain.push(child);
        }
        let lease = Self { chain, names };
        lease.revalidate()?;
        Ok(lease)
    }
    pub(super) fn revalidate(&self) -> io::Result<()> {
        for (index, component) in self.names.iter().enumerate() {
            let actual = directory(&self.chain[index], component)?;
            if !same(&actual, &self.chain[index + 1])? {
                return Err(io::Error::other("journal retained ancestor replaced"));
            }
            owned_directory(&actual, index + 1 < self.names.len())?;
        }
        Ok(())
    }
    pub(super) fn leaf(&self) -> io::Result<&File> {
        self.chain
            .last()
            .ok_or_else(|| io::Error::other("journal leaf missing"))
    }
    pub(super) fn ancestors(&self) -> impl Iterator<Item = &File> {
        self.chain.iter().rev().skip(1)
    }
    pub(super) fn open_regular(&self, basename: &OsStr, flags: libc::c_int) -> io::Result<File> {
        // openat applies O_TRUNC before we can inspect the inode. Only a newly
        // created, exclusive file may be opened for writing.
        const CREATE: libc::c_int = libc::O_CREAT | libc::O_EXCL;
        if ![
            libc::O_RDONLY,
            libc::O_WRONLY | CREATE,
            libc::O_RDWR | CREATE,
        ]
        .contains(&flags)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "journal opens require read-only or exclusive creation",
            ));
        }
        self.revalidate()?;
        let component = name(basename)?;
        // SAFETY: retained leaf and exact relative basename; successful fd captured immediately.
        let file = from_fd(unsafe {
            libc::openat(
                self.leaf()?.as_raw_fd(),
                component.as_ptr(),
                flags | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
                0o600,
            )
        })?;
        Self::validate_file(&file)?;
        self.verify_file(basename, &file)?;
        Ok(file)
    }
    pub(super) fn validate_file(file: &File) -> io::Result<()> {
        let metadata = file.metadata()?;
        if !metadata.is_file()
            || metadata.nlink() != 1
            || metadata.uid() != current_uid()
            || metadata.mode() & 0o022 != 0
        {
            return Err(io::Error::other(
                "journal original file owner/type/alias refused",
            ));
        }
        Ok(())
    }
    pub(super) fn verify_file(&self, basename: &OsStr, original: &File) -> io::Result<()> {
        self.revalidate()?;
        let component = name(basename)?;
        // SAFETY: no-follow relative read of the retained named entry; no FIFO blocking.
        let actual = from_fd(unsafe {
            libc::openat(
                self.leaf()?.as_raw_fd(),
                component.as_ptr(),
                libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
            )
        })?;
        Self::validate_file(&actual)?;
        if !same(original, &actual)? {
            return Err(io::Error::other("journal original file replaced"));
        }
        Ok(())
    }
    pub(super) fn remove_temporary(&self, basename: &OsStr, original: &File) -> io::Result<()> {
        self.verify_file(basename, original)?;
        let component = name(basename)?;
        // SAFETY: the caller holds both operation and temporary locks. The verified
        // basename is a single component relative to the retained journal directory.
        if unsafe { libc::unlinkat(self.leaf()?.as_raw_fd(), component.as_ptr(), 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    pub(super) fn rename(&self, from: &OsStr, original: &File, to: &OsStr) -> io::Result<()> {
        self.verify_file(from, original)?;
        let from = name(from)?;
        let to = name(to)?;
        let parent = self.leaf()?.as_raw_fd();
        // SAFETY: both bounded names in the same retained directory, no lexical re-resolution.
        if unsafe { libc::renameat(parent, from.as_ptr(), parent, to.as_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        self.revalidate()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn refusing_a_truncating_open_preserves_the_linked_file() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let namespace = Namespace::acquire(home.path(), false)?;
        let original = home.path().join("original");
        std::fs::write(&original, b"preserve this record")?;
        std::fs::hard_link(&original, home.path().join("alias"))?;

        let result = namespace.open_regular(OsStr::new("alias"), libc::O_WRONLY | libc::O_TRUNC);
        assert_eq!(std::fs::read(original)?, b"preserve this record");
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidInput);
        Ok(())
    }

    #[test]
    fn only_read_and_exclusive_create_are_allowed() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let namespace = Namespace::acquire(home.path(), false)?;
        let name = OsStr::new("record");
        for flags in [
            libc::O_WRONLY | libc::O_CREAT,
            libc::O_RDONLY | libc::O_CREAT,
        ] {
            assert_eq!(
                namespace.open_regular(name, flags).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert!(!home.path().join(name).try_exists()?);
        }
        let create = libc::O_EXCL | libc::O_CREAT;
        let mut file = namespace.open_regular(name, libc::O_WRONLY | create)?;
        file.write_all(b"record")?;
        assert_eq!(
            namespace
                .open_regular(name, libc::O_RDWR | create)
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        let existing = namespace.open_regular(name, libc::O_RDONLY)?;
        assert!(same(&file, &existing)?);
        Ok(())
    }

    #[test]
    fn changed_permissions_on_a_retained_directory_block_creation() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let namespace = Namespace::acquire(home.path(), false)?;
        std::fs::set_permissions(home.path(), std::fs::Permissions::from_mode(0o720))?;
        let flags = libc::O_RDWR | libc::O_CREAT | libc::O_EXCL;
        assert!(namespace.open_regular(OsStr::new("new"), flags).is_err());
        assert!(!home.path().join("new").try_exists()?);
        Ok(())
    }
}
