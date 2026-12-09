use std::{
    fs::{self, File, OpenOptions},
    io::{Error, ErrorKind, Result, Write},
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

// Stores committed consumer offsets on disk.
//
// There is one file per `(group, topic)` pair at:
// `<root>/offsets/<group>/<topic>.offset`.
#[derive(Debug)]
pub struct OffsetStore {
    offsets_dir: PathBuf,
    mutex: Mutex<()>,
}

impl OffsetStore {
    pub fn open(root: &Path) -> Result<Self> {
        let offsets_dir = root.join("offsets");
        fs::create_dir_all(&offsets_dir)?;
        Ok(Self {
            offsets_dir,
            mutex: Mutex::new(()),
        })
    }

    pub fn offsets_dir(&self) -> &Path {
        &self.offsets_dir
    }

    pub fn offset_path(&self, group: &str, topic: &str) -> Result<PathBuf> {
        validate_name(group, "group")?;
        validate_name(topic, "topic")?;
        Ok(self.offsets_dir.join(group).join(format!("{topic}.offset")))
    }

    /// Load the committed offset. A missing commit means offset 0
    pub fn load(&self, group: &str, topic: &str) -> Result<u64> {
        let path = self.offset_path(group, topic)?;
        match fs::read(&path) {
            Ok(bytes) => {
                let text = std::str::from_utf8(&bytes).map_err(|_| {
                    Error::new(
                        ErrorKind::InvalidData,
                        format!("invalid offset file {}", path.display()),
                    )
                })?;
                let text = text.trim();
                if text.is_empty() {
                    return Ok(0);
                }
                text.parse::<u64>().map_err(|_| {
                    Error::new(
                        ErrorKind::InvalidData,
                        format!("invalid offset file {}", path.display()),
                    )
                })
            }
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(0),
            Err(error) => Err(error),
        }
    }

    /// Alias for load()
    pub fn committed(&self, group: &str, topic: &str) -> Result<u64> {
        self.load(group, topic)
    }

    pub fn get(&self, group: &str, topic: &str) -> Result<u64> {
        self.load(group, topic)
    }

    // Atomically commit the next offset to process
    pub fn commit(&self, group: &str, topic: &str, next_offset: u64) -> Result<()> {
        let path = self.offset_path(group, topic)?;
        let _guard = self
            .mutex
            .lock()
            .map_err(|_| Error::new(ErrorKind::Other, "offset store lock poisoned"))?;

        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        let temp = unique_temp_path(&path);
        let write_result = (|| -> Result<()> {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temp)?;
            file.write_all(next_offset.to_string().as_bytes())?;
            file.sync_all()?;
            drop(file);

            fs::rename(&temp, &path)?;

            // Persist the directory entry on filesystems that support directory fsync.
            if let Some(parent) = path.parent() {
                let dir = File::open(parent)?;
                dir.sync_all()?;
            }
            Ok(())
        })();

        if write_result.is_err() {
            let _ = fs::remove_file(&temp);
        }
        write_result
    }

    pub fn set(&self, group: &str, topic: &str, next_offset: u64) -> Result<()> {
        self.commit(group, topic, next_offset)
    }
}

fn validate_name(name: &str, kind: &str) -> Result<()> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\\')
        || name.contains('\0')
    {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            format!("invalid {kind} name: {name:?}"),
        ));
    }
    Ok(())
}

fn unique_temp_path(target: &Path) -> PathBuf {
    let sequence = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let name = format!(".{}.{}.{}.tmp", std::process::id(), sequence, "offset");
    target.parent().unwrap_or_else(|| Path::new(".")).join(name)
}

pub fn load_offset(root: &Path, group: &str, topic: &str) -> Result<u64> {
    OffsetStore::open(root)?.load(group, topic)
}

pub fn commit_offset(root: &Path, group: &str, topic: &str, next_offset: u64) -> Result<()> {
    OffsetStore::open(root)?.commit(group, topic, next_offset)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_root(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "streamd-offset-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn missing_offset_starts_at_zero() {
        let root = temp_root("missing");
        let store = OffsetStore::open(&root).unwrap();
        assert_eq!(store.load("workers", "events").unwrap(), 0);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn commit_is_readable_after_reopen() {
        let root = temp_root("reopen");
        {
            let store = OffsetStore::open(&root).unwrap();
            store.commit("workers", "events", 42).unwrap();
        }
        let store = OffsetStore::open(&root).unwrap();
        assert_eq!(store.load("workers", "events").unwrap(), 42);
        assert_eq!(store.load("workers", "other").unwrap(), 0);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn commit_replaces_previous_value() {
        let root = temp_root("replace");
        let store = OffsetStore::open(&root).unwrap();
        store.commit("workers", "events", 10).unwrap();
        store.commit("workers", "events", 11).unwrap();
        assert_eq!(
            fs::read_to_string(store.offset_path("workers", "events").unwrap()).unwrap(),
            "11"
        );
        fs::remove_dir_all(root).unwrap();
    }
}
