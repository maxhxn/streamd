// Record format
/*
    [offset u64 BE][len u32 BE][crc32 u32 BE][payload]

    {
        offset: u64 big-endian
        len: 32 big-endian
        crc32: u32 big-endian
        payload: Payload
    }
*/

use std::io::{ErrorKind, Read, Result};

use crate::config::{SystemConfig, RECORD_HEADER_LEN};

pub fn encode_record(offset: u64, payload: &[u8], config: &SystemConfig) -> Result<Vec<u8>> {
    if payload.len() > config.max_record_len as usize {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "record payload exceeds MAX_RECORD_LEN",
        ));
    }

    let mut bytes = Vec::with_capacity(RECORD_HEADER_LEN as usize + payload.len());
    bytes.extend_from_slice(&offset.to_be_bytes());
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&crc32fast::hash(payload).to_be_bytes());
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

// Ok(None) means clean EOF, torn/partial record or bad CRC treated as end of valid data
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

#[cfg(test)]
mod tests {
    use super::*;

    fn config(max_record_len: u32) -> SystemConfig {
        SystemConfig {
            max_record_len,
            ..SystemConfig::default()
        }
    }

    #[test]
    fn encodes_and_decodes_record() {
        let config = config(1024);
        let encoded = encode_record(42, b"hello", &config).unwrap();

        assert_eq!(encoded.len(), RECORD_HEADER_LEN as usize + 5);

        let mut cursor = encoded.as_slice();
        let record = read_record(&mut cursor, &config).unwrap();
        assert_eq!(record, Some((42, b"hello".to_vec())));
    }

    #[test]
    fn rejects_payload_over_configured_limit() {
        let config = config(3);
        let error = encode_record(1, b"four", &config).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[test]
    fn returns_none_for_torn_payload() {
        let config = config(1024);
        let mut torn = encode_record(7, b"payload", &config).unwrap();
        torn.pop();

        let record = read_record(&mut torn.as_slice(), &config).unwrap();
        assert_eq!(record, None);
    }

    #[test]
    fn returns_none_for_bad_crc() {
        let config = config(1024);
        let mut encoded = encode_record(9, b"hello", &config).unwrap();
        let last = encoded.len() - 1;
        encoded[last] ^= 0xff;

        let record = read_record(&mut encoded.as_slice(), &config).unwrap();
        assert_eq!(record, None);
    }

    #[test]
    fn clean_eof_is_none() {
        let record = read_record(&mut &[][..], &SystemConfig::default()).unwrap();
        assert_eq!(record, None);
    }
}
