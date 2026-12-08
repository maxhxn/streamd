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