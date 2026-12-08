use std::{
    fs::{self, File, metadata},
    io::{BufReader, Error, ErrorKind, Result, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use crate::config::SystemConfig;
use crate::storage::{
    index::{idx_path, load_idx, lookup, write_idx_entry},
    record::{encode_record, read_record},
    segment::{ActiveSegment, list_segments},
};

#[derive(Debug)]
pub struct Data {
    pub msg: String,
}

pub struct Log {
    root: PathBuf,
    segment: Mutex<ActiveSegment>,
    high_watermark: AtomicU64,
    config: Arc<SystemConfig>,
}

impl Log {
    pub fn open(root: &Path, config: Arc<SystemConfig>) -> Result<Self> {
        ensure_data_dirs(root)?;
        let segment = ActiveSegment::open(root, Arc::clone(&config))?;
        let high_watermark = segment.next_offset;
        Ok(Self {
            root: root.to_path_buf(),
            segment: Mutex::new(segment),
            high_watermark: AtomicU64::new(high_watermark),
            config,
        })
    }

    pub fn append(&self, data: Data) -> Result<u64> {
        let mut segment = self
            .segment
            .lock()
            .map_err(|_| Error::new(ErrorKind::Other, "log segment lock poisoned"))?;
        let offset = write_to_seg(&mut segment, data)?;
        self.high_watermark
            .store(segment.next_offset, Ordering::Release);
        Ok(offset)
    }

    pub fn read<W: Write>(&self, next: &mut u64, out: &mut W) -> Result<u64> {
        let high = self.high_watermark.load(Ordering::Acquire);
        consume_msgs(&self.root, next, high, out, &self.config)
    }

    pub fn high_watermark(&self) -> u64 {
        self.high_watermark.load(Ordering::Acquire)
    }

    pub fn active_segment_base(&self) -> Result<u64> {
        self.segment
            .lock()
            .map(|segment| segment.base_offset)
            .map_err(|_| Error::new(ErrorKind::Other, "log segment lock poisoned"))
    }

    pub fn active_segment_size(&self) -> Result<u64> {
        self.segment
            .lock()
            .map(|segment| segment.size)
            .map_err(|_| Error::new(ErrorKind::Other, "log segment lock poisoned"))
    }
}

// write_all() => pushes data to OS buf
// sync_data() or sync_all() => performs fsync()

// write_to_seg() flow:
// encode => rotate? => write to index? => append => fsync
fn write_to_seg(seg: &mut ActiveSegment, data: Data) -> Result<u64> {
    let offset = seg.next_offset;
    let rec = encode_record(offset, data.msg.as_bytes(), &seg.config)?;

    if seg.size > 0 && seg.size + rec.len() as u64 > seg.config.segment_max_size {
        seg.rotate()?;
    }

    if seg.since_idx >= seg.config.idx_interval_bytes {
        write_idx_entry(&mut seg.idx_file, &offset, &seg.size)?;
        seg.since_idx = 0;
    }

    seg.seg_file.write_all(&rec)?;
    seg.size += rec.len() as u64;
    seg.since_idx += rec.len() as u64;
    seg.next_offset += 1;

    seg.unsynced += 1;
    if seg.config.sync_every_n_records > 0 && seg.unsynced >= seg.config.sync_every_n_records {
        seg.seg_file.sync_data()?;
        seg.idx_file.sync_data()?;
        seg.unsynced = 0;
    }

    Ok(offset)
}

// consume_msgs() flow:
// find segment => use index => read from offset to highwatermark
fn consume_msgs<W: Write>(
    root: &Path,
    next: &mut u64,
    hw: u64,
    out: &mut W,
    config: &crate::config::SystemConfig,
) -> Result<u64> {
    let mut delivered = 0;

    while *next < hw {
        let segs = list_segments(root)?;
        let i = segs.partition_point(|(base, _)| *base <= *next);
        if i == 0 {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!(
                    "no segment found for offset {} below high watermark {hw}",
                    *next
                ),
            ));
        }
        let (base, path) = &segs[i - 1];

        let log_len = metadata(path)?.len();
        let idx = load_idx(&idx_path(root, *base), log_len, false)?;
        let pos = lookup(&idx, *next);

        let mut reader = BufReader::with_capacity(64 * 1024, File::open(path)?);
        reader.seek(SeekFrom::Start(pos))?;

        let before = *next;
        while let Some((off, payload)) = read_record(&mut reader, config)? {
            if off < *next {
                continue;
            }
            if off >= hw {
                break;
            }
            out.write_all(&payload)?;
            *next = off + 1;
            delivered += 1;
        }

        if *next == before {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!(
                    "record at offset {} in segment {} is missing, truncated, or corrupt",
                    *next,
                    path.display()
                ),
            ));
        }
    }

    Ok(delivered)
}

pub fn ensure_data_dirs(root: &Path) -> Result<()> {
    fs::create_dir_all(root.join("segments"))?;
    fs::create_dir_all(root.join("indexes"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn temp_root(name: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!(
            "streamd-log-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        ensure_data_dirs(&path).unwrap();
        path
    }

    #[test]
    fn appends_records_and_assigns_sequential_offsets() {
        let root = temp_root("append");
        let mut config = crate::config::SystemConfig::default();
        config.idx_interval_bytes = 1;
        let log = Log::open(&root, Arc::new(config)).unwrap();

        assert_eq!(log.append(Data { msg: "one".into() }).unwrap(), 0);
        assert_eq!(log.append(Data { msg: "two".into() }).unwrap(), 1);
        assert_eq!(log.high_watermark(), 2);

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn consume_delivers_records_below_high_watermark() {
        let root = temp_root("consume");
        let mut config = crate::config::SystemConfig::default();
        config.idx_interval_bytes = 1;
        let log = Log::open(&root, Arc::new(config)).unwrap();

        log.append(Data { msg: "one".into() }).unwrap();
        log.append(Data { msg: "two".into() }).unwrap();

        let mut output = Vec::new();
        let mut next = 0;
        let delivered = log.read(&mut next, &mut output).unwrap();

        assert_eq!(delivered, 2);
        assert_eq!(next, 2);
        assert_eq!(output, b"onetwo");

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn read_reports_corrupt_record() {
        let root = temp_root("corrupt");
        let log = Log::open(&root, Arc::new(crate::config::SystemConfig::default())).unwrap();
        log.append(Data {
            msg: "payload".into(),
        })
        .unwrap();

        let (_, path) = list_segments(&root).unwrap().pop().unwrap();
        let mut file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        file.seek(SeekFrom::Start(crate::config::RECORD_HEADER_LEN))
            .unwrap();
        file.write_all(b"X").unwrap();
        file.sync_all().unwrap();

        let error = log.read(&mut 0, &mut Vec::new()).unwrap_err();

        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(error.to_string().contains("missing, truncated, or corrupt"));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn oversize_record_is_rejected() {
        let root = temp_root("oversize");
        let mut config = crate::config::SystemConfig::default();
        config.max_record_len = 3;
        let log = Log::open(&root, Arc::new(config)).unwrap();

        let error = log.append(Data { msg: "four".into() }).unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert_eq!(log.high_watermark(), 0);
        std::fs::remove_dir_all(root).unwrap();
    }
}
