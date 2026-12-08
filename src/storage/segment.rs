use std::{
    fs::{self, File, OpenOptions},
    io::{BufReader, ErrorKind, Result},
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::{
    config::{RECORD_HEADER_LEN, SystemConfig},
    storage::{
        index::{idx_name, idx_path, load_idx},
        record::read_record,
    },
};

#[derive(Clone, Copy, Debug)]
pub enum FileType {
    Segment,
    Index,
}

pub fn seg_name(base: u64) -> String {
    format!("{:020}.log", base)
}

pub fn seg_path(root: &Path, base: u64) -> PathBuf {
    root.join("segments").join(seg_name(base))
}

pub fn create_file(root: &Path, file_name: &str, file_type: FileType) -> Result<File> {
    let dir = match file_type {
        FileType::Segment => root.join("segments"),
        FileType::Index => root.join("indexes"),
    };
    fs::create_dir_all(&dir)?;
    let path = dir.join(file_name);
    let (file, created) = match OpenOptions::new().create_new(true).append(true).open(&path) {
        Ok(file) => (file, true),
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            (OpenOptions::new().append(true).open(path)?, false)
        }
        Err(error) => return Err(error),
    };

    if created && matches!(file_type, FileType::Segment) {
        File::open(&dir)?.sync_all()?;
    }

    Ok(file)
}

pub struct ActiveSegment {
    pub root: PathBuf,
    pub seg_file: File,
    pub idx_file: File,
    pub base_offset: u64, // current offset
    pub next_offset: u64, // next offset
    pub size: u64,        // bytes in the segment
    pub since_idx: u64,   // bytes appended since last index entry
    pub unsynced: u64,    // records written since the last fsync
    pub config: Arc<SystemConfig>,
}

impl ActiveSegment {
    pub fn open(root: &Path, config: Arc<SystemConfig>) -> Result<Self> {
        let segs = list_segments(root)?;

        let (base, size, next_offset, since_idx) = match segs.last() {
            None => (0, 0, 0, config.idx_interval_bytes),
            Some((base, path)) => {
                let (valid_len, next_offset) = scan_segment(path, *base, &config)?;
                let real_len = fs::metadata(path)?.len();
                if valid_len != real_len {
                    println!(
                        "recovery: truncating torn tail {} -> {} bytes",
                        real_len, valid_len
                    );
                    OpenOptions::new()
                        .write(true)
                        .open(path)?
                        .set_len(valid_len)?;
                }
                let idx = load_idx(&idx_path(root, *base), valid_len, true)?;
                let since = match idx.last() {
                    Some(&(_, pos)) => valid_len - pos,
                    None => config.idx_interval_bytes,
                };
                (*base, valid_len, next_offset, since)
            }
        };

        Ok(ActiveSegment {
            root: root.to_path_buf(),
            seg_file: create_file(root, &seg_name(base), FileType::Segment)?,
            idx_file: create_file(root, &idx_name(base), FileType::Index)?,
            base_offset: base,
            next_offset,
            size,
            since_idx,
            unsynced: 0,
            config,
        })
    }

    pub fn rotate(&mut self) -> Result<()> {
        self.seg_file.sync_data()?;
        self.idx_file.sync_data()?;

        self.base_offset = self.next_offset;
        self.seg_file = create_file(&self.root, &seg_name(self.base_offset), FileType::Segment)?;
        self.idx_file = create_file(&self.root, &idx_name(self.base_offset), FileType::Index)?;
        self.size = 0;
        self.since_idx = self.config.idx_interval_bytes;
        self.unsynced = 0;
        println!("rotated: new segment base={}", self.base_offset);
        Ok(())
    }
}

pub fn scan_segment(path: &Path, base: u64, config: &SystemConfig) -> Result<(u64, u64)> {
    let mut r = BufReader::new(File::open(path)?);
    let mut pos = 0u64;
    let mut next = base;
    while let Some((off, payload)) = read_record(&mut r, config)? {
        pos += RECORD_HEADER_LEN + payload.len() as u64;
        next = off + 1;
    }
    Ok((pos, next))
}

pub fn list_segments(root: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let dir = root.join("segments");
    if !dir.exists() {
        return Ok(vec![]);
    }
    let mut segs = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().and_then(|x| x.to_str()) != Some("log") {
            continue;
        }
        if let Some(base) = path
            .file_stem()
            .and_then(|s| s.to_str())
            .and_then(|s| s.parse::<u64>().ok())
        {
            segs.push((base, path));
        }
    }
    segs.sort_by_key(|(base, _)| *base);
    Ok(segs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn temp_root(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "streamd-segment-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn open_fresh_segment_and_rotate() {
        let root = temp_root("rotate");
        let mut config = SystemConfig::default();
        config.idx_interval_bytes = 1;
        let mut segment = ActiveSegment::open(&root, Arc::new(config)).unwrap();

        assert_eq!(segment.base_offset, 0);
        assert_eq!(segment.next_offset, 0);

        segment.next_offset = 25;
        segment.rotate().unwrap();
        assert_eq!(segment.base_offset, 25);
        assert_eq!(segment.size, 0);
        assert_eq!(segment.unsynced, 0);

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn list_segments_is_sorted_by_base_offset() {
        let root = temp_root("sorted");
        create_file(&root, &seg_name(30), FileType::Segment).unwrap();
        create_file(&root, &seg_name(10), FileType::Segment).unwrap();

        let segments = list_segments(&root).unwrap();
        let bases: Vec<u64> = segments.iter().map(|(base, _)| *base).collect();
        assert_eq!(bases, vec![10, 30]);

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn scan_segment_finds_valid_length_and_next_offset() {
        let root = temp_root("scan");
        let config = SystemConfig::default();
        let path = seg_path(&root, 0);
        let mut segment = ActiveSegment::open(&root, Arc::new(config.clone())).unwrap();

        segment
            .seg_file
            .write_all(&crate::storage::record::encode_record(0, b"first", &config).unwrap())
            .unwrap();
        segment
            .seg_file
            .write_all(&crate::storage::record::encode_record(1, b"second", &config).unwrap())
            .unwrap();
        segment.seg_file.sync_all().unwrap();

        let (valid_len, next_offset) = scan_segment(&path, 0, &config).unwrap();
        assert_eq!(next_offset, 2);
        assert!(valid_len > 32);

        std::fs::remove_dir_all(root).unwrap();
    }
}
