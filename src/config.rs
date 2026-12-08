use std::{env, io, time::Duration};

use dotenvy::dotenv;

#[derive(Clone, Debug)]
pub struct SystemConfig {
    // each segment size
    pub segment_max_size: u64, // 1MB
    pub idx_interval_bytes: u64,
    pub record_header_len: u64, // [offset u64][len u32][crc32 u32]
    pub max_record_len: u32,

    // fsync policy (v1: every N records, plus always on segment rotation)
    pub sync_every_n_records: u64,

    // simulation knobs: PRODUCE_BURST msgs, then sleep => ~1000 msgs/sec
    pub produce_burst: u64,
    pub produce_pause: Duration,
    pub consumer_poll: Duration,
}

impl Default for SystemConfig {
    fn default() -> Self {
        Self {
            segment_max_size: 1_048_576,
            idx_interval_bytes: 4096,
            record_header_len: 16,
            max_record_len: 16_777_216,
            sync_every_n_records: 1000,
            produce_burst: 100,
            produce_pause: Duration::from_millis(100),
            consumer_poll: Duration::from_millis(50),
        }
    }
}

impl SystemConfig {
    pub fn load() -> io::Result<Self> {
        dotenv().ok();

        let mut config = Self::default();
        config.segment_max_size = read_u64("SEGMENT_MAX_SIZE", config.segment_max_size)?;
        config.idx_interval_bytes = read_u64("IDX_INTERVAL_BYTES", config.idx_interval_bytes)?;
        config.record_header_len = read_u64("RECORD_HEADER_LEN", config.record_header_len)?;
        config.max_record_len = read_u32("MAX_RECORD_LEN", config.max_record_len)?;
        config.sync_every_n_records =
            read_u64("SYNC_EVERY_N_RECORDS", config.sync_every_n_records)?;
        config.produce_burst = read_u64("PRODUCE_BURST", config.produce_burst)?;

        let produce_pause_ms = read_u64("PRODUCE_PAUSE", config.produce_pause.as_millis() as u64)?;
        let consumer_poll_ms = read_u64("CONSUMER_POLL", config.consumer_poll.as_millis() as u64)?;
        config.produce_pause = Duration::from_millis(produce_pause_ms);
        config.consumer_poll = Duration::from_millis(consumer_poll_ms);

        if config.segment_max_size == 0
            || config.idx_interval_bytes == 0
            || config.record_header_len != 16
            || config.max_record_len == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid streamd configuration",
            ));
        }

        Ok(config)
    }

    pub fn new() -> io::Result<Self> {
        Self::load()
    }
}

fn read_u64(name: &str, default: u64) -> io::Result<u64> {
    match env::var(name) {
        Ok(value) => value.parse().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{name} must be an unsigned integer"),
            )
        }),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(io::Error::new(io::ErrorKind::InvalidInput, error)),
    }
}

fn read_u32(name: &str, default: u32) -> io::Result<u32> {
    match env::var(name) {
        Ok(value) => value.parse().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{name} must be an unsigned integer"),
            )
        }),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(io::Error::new(io::ErrorKind::InvalidInput, error)),
    }
}
