// WRITE:
//  encode → rotate? → index entry? → append (page cache) → fsync every N → hw advances

// READ:
//  pick segment by base offset → index lookup → seek → skip to offset → read until hw

use std::{
    fs::File,
    io::{BufWriter, Result, Write},
    path::PathBuf,
    sync::Arc,
    thread,
    time::Instant,
};

use streamd::{
    config::SystemConfig,
    consumer::group::ConsumerGroup,
    storage::log::{Data, Log},
};

// msg for simulation
static LOREM_IPSUM: &str =
    "Lorem ipsum dolor sit amet, consectetur adipisicing elit, sed do eiusmod
tempor incididunt ut labore et dolore magna aliqua. Ut enim ad minim veniam,
quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea commodo
consequat. Duis aute irure dolor in reprehenderit in voluptate velit esse
cillum dolore eu fugiat nulla pariatur. Excepteur sint occaecat cupidatat non
proident.\n";

fn main() -> Result<()> {
    let config = Arc::new(SystemConfig::load()?);
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data");

    // load segments, validate tail, repair index, continue offsets
    let log = Arc::new(Log::open(&root, Arc::clone(&config))?);
    println!(
        "startup: segment base={} next_offset={} size={}",
        log.active_segment_base()?,
        log.high_watermark(),
        log.active_segment_size()?
    );

    // consumer thread, loops forever
    {
        let log = Arc::clone(&log);
        let consumer_root = root.clone();
        let consumer_poll = config.consumer_poll;
        thread::spawn(move || {
            if let Err(error) = run_consumer(log, consumer_root, consumer_poll) {
                eprintln!("consumer died: {error}");
            }
        });
    }

    // producer loop on the main thread
    let mut total = 0u64;
    let mut last_report = Instant::now();

    loop {
        for _ in 0..config.produce_burst {
            log.append(Data {
                msg: LOREM_IPSUM.to_string(),
            })?;
            total += 1;
        }

        if last_report.elapsed() >= std::time::Duration::from_secs(1) {
            println!(
                "produced={} hw={} active_segment={}",
                total,
                log.high_watermark(),
                log.active_segment_base()?
            );
            last_report = Instant::now();
        }

        thread::sleep(config.produce_pause);
    }
}

fn run_consumer(log: Arc<Log>, root: PathBuf, consumer_poll: std::time::Duration) -> Result<()> {
    let mut group = ConsumerGroup::open(&root, "simulation", "events")?;
    let mut next = group.next_offset();
    let mut consumed = 0u64;
    let mut out = BufWriter::new(File::create("output.log")?);

    println!("consumer startup: committed_offset={}", next);

    loop {
        let count = log.read(&mut next, &mut out)?;
        if count == 0 {
            thread::sleep(consumer_poll);
            continue;
        }

        // Process the batch into output.log first. Only then advance and commit.
        out.flush()?;
        group.advance(next);
        group.commit()?;

        consumed += count;
        if consumed % 1000 < count {
            println!("consumed={} next_offset={}", consumed, next);
        }
    }
}
