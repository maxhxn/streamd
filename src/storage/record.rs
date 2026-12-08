// record format
// [offset u64 BE][len u32 BE][crc32 u32 BE][payload]

use std::io::{ErrorKind, Read, Result};

use crate::config::SystemConfig;

pub fn encode_record(offset: u64, payload: &[u8], config: &SystemConfig) -> Result<Vec<u8>> {
    if payload.len() > config.max_record_len as usize {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "record payload exceeds MAX_RECORD_LEN",
        ));
    }

    let mut bytes = Vec::with_capacity(config.record_header_len as usize + payload.len());
    bytes.extend_from_slice(&offset.to_be_bytes());
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&crc32fast::hash(payload).to_be_bytes());
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

// Ok(None) = clean EOF, torn/partial record or bad CRC (treated as "end of valid data")
pub fn read_record<R: Read>(
    reader: &mut R,
    config: &SystemConfig,
) -> Result<Option<(u64, Vec<u8>)>> {
    let mut header = [0u8; 16];
    match reader.read_exact(&mut header) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error),
    }

    let offset = u64::from_be_bytes(header[..8].try_into().unwrap());
    let len = u32::from_be_bytes(header[8..12].try_into().unwrap());
    let crc = u32::from_be_bytes(header[12..16].try_into().unwrap());
    if len > config.max_record_len {
        return Ok(None);
    }

    let mut payload = vec![0u8; len as usize];
    match reader.read_exact(&mut payload) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error),
    }

    if crc32fast::hash(&payload) != crc {
        return Ok(None);
    }
    Ok(Some((offset, payload)))
}
