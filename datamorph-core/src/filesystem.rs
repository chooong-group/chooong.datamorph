//! Portable atomic commit primitives for staged output files.

use std::fs;
use std::io;
use std::path::Path;

#[derive(Clone, Copy)]
pub enum CommitMode {
    NoClobber,
    Replace,
}

/// Publish a staged inode while preserving the chosen destination policy.
pub fn commit_file(staged: &Path, destination: &Path, mode: CommitMode) -> io::Result<()> {
    match mode {
        CommitMode::NoClobber => fs::hard_link(staged, destination),
        CommitMode::Replace => fs::rename(staged, destination),
    }
}
