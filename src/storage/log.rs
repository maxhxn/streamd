use std::{
    fs::{self, File, metadata},
    io::{BufReader, Result, Seek, SeekFrom, Write},
    path::Path,
};

use crate::storage::{
    index::{idx_path, load_idx, lookup, write_idx_entry},
    record::{encode_record, read_record},
    segment::{ActiveSegment, list_segments},
};

#[derive(Debug)]
pub struct Data {
    pub msg: String,
}

pub fn write_to_seg(seg: &mut ActiveSegment, data: Data) -> Result<u64> {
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
        seg.unsynced = 0;
    }

    Ok(offset)
}

pub fn consume_msgs<W: Write>(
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
            break;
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
            break;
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
        let mut segment = ActiveSegment::open(&root, Arc::new(config)).unwrap();

        assert_eq!(
            write_to_seg(&mut segment, Data { msg: "one".into() }).unwrap(),
            0
        );
        assert_eq!(
            write_to_seg(&mut segment, Data { msg: "two".into() }).unwrap(),
            1
        );
        assert_eq!(segment.next_offset, 2);

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn consume_delivers_records_below_high_watermark() {
        let root = temp_root("consume");
        let mut config = crate::config::SystemConfig::default();
        config.idx_interval_bytes = 1;
        let config = Arc::new(config);
        let mut segment = ActiveSegment::open(&root, Arc::clone(&config)).unwrap();

        write_to_seg(&mut segment, Data { msg: "one".into() }).unwrap();
        write_to_seg(&mut segment, Data { msg: "two".into() }).unwrap();

        let mut output = Vec::new();
        let mut next = 0;
        let delivered = consume_msgs(&root, &mut next, 2, &mut output, &config).unwrap();

        assert_eq!(delivered, 2);
        assert_eq!(next, 2);
        assert_eq!(output, b"onetwo");

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn oversize_record_is_rejected() {
        let root = temp_root("oversize");
        let mut config = crate::config::SystemConfig::default();
        config.max_record_len = 3;
        let mut segment = ActiveSegment::open(&root, Arc::new(config)).unwrap();

        let error = write_to_seg(&mut segment, Data { msg: "four".into() }).unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert_eq!(segment.next_offset, 0);
        std::fs::remove_dir_all(root).unwrap();
    }
}
