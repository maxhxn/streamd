// one <base_offset>.index file PER SEGMENT (not per group).
// every ~4KB written to the segment we append one entry:
//
// SPARSE INDEX STRUCTURE:
//   [OFFSET u64][BYTE POS u64]  "always 16 bytes in .index file"
//
// loaded as Vec<(u64, u64)>, sorted by offset, binary searched with lookup().

use std::{
    fs::{File, OpenOptions},
    io::{ErrorKind, Read, Result, Write},
    path::{Path, PathBuf},
};

pub fn write_idx_entry(idx_file: &mut File, off: &u64, b_pos: &u64) -> Result<()> {
    let mut rec = [0u8; 16];
    rec[..8].copy_from_slice(&off.to_le_bytes());
    rec[8..].copy_from_slice(&b_pos.to_le_bytes());
    idx_file.write_all(&rec)
}

// repair = true only on the producer at startup (it owns the file).
// The consumer passes false so it never truncates a file being appended to.
pub fn load_idx(path: &Path, log_len: u64, repair: bool) -> Result<Vec<(u64, u64)>> {
    let mut bytes = Vec::new();
    match File::open(path) {
        Ok(mut file) => {
            file.read_to_end(&mut bytes)?;
        }
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(vec![]),
        Err(error) => return Err(error),
    }

    let mut entries: Vec<(u64, u64)> = Vec::with_capacity(bytes.len() / 16);
    for chunk in bytes.chunks_exact(16) {
        let off = u64::from_le_bytes(chunk[..8].try_into().unwrap());
        let b_pos = u64::from_le_bytes(chunk[8..16].try_into().unwrap());
        if b_pos >= log_len {
            break;
        }
        entries.push((off, b_pos));
    }

    if repair {
        let good_len = entries.len() as u64 * 16;
        if good_len != bytes.len() as u64 {
            OpenOptions::new()
                .write(true)
                .open(path)?
                .set_len(good_len)?;
        }
    }

    Ok(entries)
}

// looks from which bytes position to start scan for given target
pub fn lookup(entries: &[(u64, u64)], target: u64) -> u64 {
    let i = entries.partition_point(|&(off, _)| off <= target);
    if i == 0 { 0 } else { entries[i - 1].1 }
}

pub fn idx_path(root: &Path, base: u64) -> PathBuf {
    root.join("indexes").join(idx_name(base))
}

pub fn idx_name(base: u64) -> String {
    format!("{:020}.index", base)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "streamd-index-{name}-{}-{}",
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
    fn lookup_returns_nearest_prior_entry() {
        let entries = vec![(10, 100), (20, 300), (30, 500)];
        assert_eq!(lookup(&entries, 9), 0);
        assert_eq!(lookup(&entries, 25), 300);
        assert_eq!(lookup(&entries, 100), 500);
    }

    #[test]
    fn missing_index_loads_as_empty() {
        let dir = temp_dir("missing");
        let result = load_idx(&dir.join("missing.index"), 100, false).unwrap();
        assert!(result.is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn repair_truncates_entries_past_log_end() {
        let dir = temp_dir("repair");
        let path = dir.join("00000000000000000000.index");
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        write_idx_entry(&mut file, &10, &20).unwrap();
        write_idx_entry(&mut file, &11, &200).unwrap();

        let entries = load_idx(&path, 100, true).unwrap();
        assert_eq!(entries, vec![(10, 20)]);
        assert_eq!(std::fs::metadata(path).unwrap().len(), 16);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
