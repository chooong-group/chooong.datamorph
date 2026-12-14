//! Read effective cgroup v2 limits without changing host resource controls.

use std::fmt;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};

#[derive(Clone, Copy)]
pub enum Controller {
    Memory,
    Cpu,
    Tasks,
}

impl Controller {
    pub(crate) fn file(self) -> &'static str {
        match self {
            Self::Memory => "memory.max",
            Self::Cpu => "cpu.max",
            Self::Tasks => "pids.max",
        }
    }

    fn parse(self, data: &str) -> Result<Option<u128>, CgroupError> {
        if !data.is_ascii() {
            return Err(CgroupError::InvalidLimit);
        }
        let mut words = data.split_ascii_whitespace();
        let amount = words.next().ok_or(CgroupError::InvalidLimit)?;
        let period = match self {
            Self::Cpu => Some(
                words
                    .next()
                    .and_then(|word| word.parse::<u64>().ok())
                    .filter(|value| *value > 0)
                    .ok_or(CgroupError::InvalidLimit)?,
            ),
            _ => None,
        };
        if words.next().is_some() {
            return Err(CgroupError::InvalidLimit);
        }
        if amount == "max" {
            return Ok(None);
        }
        let amount = u128::from(
            amount
                .parse::<u64>()
                .map_err(|_| CgroupError::InvalidLimit)?,
        );
        Ok(Some(match period {
            Some(period) => (amount * 1000).div_ceil(u128::from(period)),
            None => amount,
        }))
    }
}

#[derive(Debug)]
pub enum CgroupError {
    Unsupported,
    InvalidMembership,
    InvalidLimit,
    Io(io::Error),
}

impl fmt::Display for CgroupError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported => {
                formatter.write_str("hard RAM, CPU and task budgets require Linux cgroup v2")
            }
            Self::InvalidMembership => formatter.write_str("invalid cgroup path"),
            Self::InvalidLimit => formatter.write_str("invalid cgroup limit"),
            Self::Io(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for CgroupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for CgroupError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

pub struct CgroupV2 {
    relative: PathBuf,
}

impl CgroupV2 {
    pub fn current() -> Result<Self, CgroupError> {
        if !cfg!(target_os = "linux") {
            return Err(CgroupError::Unsupported);
        }
        let membership = fs::read_to_string("/proc/self/cgroup")?;
        Self::from_membership(&membership)
    }

    fn from_membership(membership: &str) -> Result<Self, CgroupError> {
        if !membership.is_ascii() {
            return Err(CgroupError::InvalidMembership);
        }
        let root = membership
            .lines()
            .find_map(|line| line.strip_prefix("0::"))
            .ok_or(CgroupError::InvalidMembership)?;
        let path = Path::new(root);
        if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
            return Err(CgroupError::InvalidMembership);
        }
        let relative = path
            .strip_prefix("/")
            .map_err(|_| CgroupError::InvalidMembership)?
            .to_path_buf();
        Ok(Self { relative })
    }

    /// Return the tightest finite limit from the process cgroup and its ancestors.
    pub fn effective_limit(&self, controller: Controller) -> Result<Option<u128>, CgroupError> {
        self.effective_limit_in(controller, Path::new("/sys/fs/cgroup"))
    }

    fn effective_limit_in(
        &self,
        controller: Controller,
        mount: &Path,
    ) -> Result<Option<u128>, CgroupError> {
        let mut effective: Option<u128> = None;
        for group in self.relative.ancestors() {
            match fs::read_to_string(mount.join(group).join(controller.file())) {
                Ok(data) => {
                    if let Some(value) = controller.parse(&data)? {
                        effective = Some(effective.map_or(value, |current| current.min(value)));
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(effective)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn membership_stays_under_the_mount_and_cpu_quotas_round_up() {
        let cgroup = CgroupV2::from_membership("1:name=legacy:/\n0::/tenant/worker\n").unwrap();
        let groups: Vec<_> = cgroup.relative.ancestors().collect();
        assert_eq!(groups, ["tenant/worker", "tenant", ""].map(Path::new));
        assert!(CgroupV2::from_membership("0::/../other").is_err());
        assert!(CgroupV2::from_membership("0::relative").is_err());
        assert_eq!(Controller::Cpu.parse("50001 100000\n").unwrap(), Some(501));
        assert_eq!(Controller::Cpu.parse("max 100000\n").unwrap(), None);
        assert!(Controller::Cpu.parse("20000 0\n").is_err());
    }
}
