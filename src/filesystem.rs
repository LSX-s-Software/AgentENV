//! Filesystem accounting shared by cache maintenance and node observations.
use std::fs;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use nix::sys::statvfs::statvfs;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Space {
    pub dev: u64,
    pub total: u64,
    pub used: u64,
    pub available: u64,
}

impl Space {
    pub fn read(path: &Path) -> io::Result<Self> {
        let dev = fs::metadata(path)?.dev();
        let stats = statvfs(path)?;
        let block = stats.fragment_size();
        let total = stats.blocks().saturating_mul(block);
        let available = stats.blocks_available().saturating_mul(block);
        if total == 0 || available > total {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid filesystem capacity",
            ));
        }
        Ok(Self {
            dev,
            total,
            used: total.saturating_sub(stats.blocks_free().saturating_mul(block)),
            available,
        })
    }
}

/// Some roots only appear on the first image pull or sandbox launch. Resolve
/// them again at each observation so a later mount takes effect.
pub(crate) fn existing_root(path: &Path) -> io::Result<PathBuf> {
    for ancestor in path.ancestors() {
        match fs::canonicalize(ancestor) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            result => return result,
        }
    }
    Err(io::ErrorKind::NotFound.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_children_follow_existing_symlink_ancestor() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let link = temp.path().join("link");
        std::os::unix::fs::symlink(temp.path(), &link)?;
        let root = existing_root(&link.join("future/commits"))?;
        assert_eq!(root, temp.path().canonicalize()?);
        let space = Space::read(&root)?;
        assert_eq!(space.dev, fs::metadata(&link)?.dev());
        assert!(space.available <= space.total);
        assert!(Space::read(&link.join("future")).is_err());
        Ok(())
    }
}
