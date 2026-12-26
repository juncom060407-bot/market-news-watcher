use anyhow::{Context, Result};
use reqwest::header::HeaderValue;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, File, TryLockError},
    io::{BufReader, BufWriter, ErrorKind, Write},
    path::Path,
};
use tempfile::NamedTempFile;

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Validators {
    pub etag: Option<String>,
    pub last_modified: Option<String>,
}

#[derive(Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct State {
    pub seen: BTreeMap<String, u64>,
    pub validators: BTreeMap<String, Validators>,
}

impl State {
    /// Keep the lock on a separate file because saving replaces the state inode.
    pub fn lock(path: &Path) -> Result<File> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).context("cannot create state directory")?;
        }
        let mut lock_path = path.as_os_str().to_owned();
        lock_path.push(".lock");
        let file = File::options()
            .create(true)
            .write(true)
            .truncate(false)
            .open(lock_path)
            .context("cannot open state lock")?;
        match file.try_lock() {
            Ok(()) => Ok(file),
            Err(TryLockError::WouldBlock) => {
                anyhow::bail!("state file is locked by another process")
            }
            Err(TryLockError::Error(error)) => Err(error).context("cannot lock state file"),
        }
    }

    pub fn load(path: &Path) -> Result<Self> {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(e).context("cannot open state"),
        };
        let state: Self =
            serde_json::from_reader(BufReader::new(file)).context("corrupt state file")?;
        for pair in state.validators.values() {
            for value in pair.etag.iter().chain(&pair.last_modified) {
                HeaderValue::from_str(value)
                    .context("corrupt state file: invalid HTTP validator")?;
            }
        }
        Ok(state)
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        let dir = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(dir)?;
        let mut temp = NamedTempFile::new_in(dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            temp.as_file()
                .set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        {
            let mut writer = BufWriter::new(temp.as_file_mut());
            serde_json::to_writer(&mut writer, self)?;
            writer.flush()?;
        }
        temp.as_file().sync_all()?;
        temp.persist(path).context("cannot replace state file")?;
        #[cfg(unix)]
        File::open(dir)?.sync_all()?;
        Ok(())
    }

    pub fn prune(&mut self, now: u64, ttl_secs: u64) {
        self.seen
            .retain(|_, timestamp| now.saturating_sub(*timestamp) < ttl_secs);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_state_and_atomic_replacement() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("nested/seen.json");
        let mut state = State::load(&path).unwrap();
        assert_eq!(state, State::default());
        state.save(&path).unwrap();
        let old = File::open(&path).unwrap();
        state.seen.insert("title:example".into(), 10);
        state.save(&path).unwrap();
        assert_eq!(State::load(&path).unwrap(), state);
        // An open reader still sees the complete previous snapshot.
        assert_eq!(
            serde_json::from_reader::<_, State>(old).unwrap(),
            State::default()
        );
        assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 1);
    }

    #[test]
    #[cfg(unix)]
    fn unix_state_mode_is_private_after_replacement() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("seen.json");
        State::default().save(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        State::default().save(&path).unwrap();
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[test]
    fn corrupt_or_partial_state_is_rejected() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("seen.json");
        for invalid in [
            "{",
            "",
            "{}",
            r#"{"seen":{},"validators":{"a":{"etag":"x\ny"}}}"#,
        ] {
            fs::write(&path, invalid).unwrap();
            assert!(State::load(&path)
                .unwrap_err()
                .to_string()
                .contains("corrupt state"));
            assert_eq!(fs::read_to_string(&path).unwrap(), invalid);
        }
    }
}
