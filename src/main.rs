// TODO: Add CI using git actions after 1st feature.

use std::{
    fs::File,
    io::{BufWriter, Result, Write},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::Instant,
};

use streamd::{
    config::SystemConfig,
    storage::{
        log::{Data, consume_msgs, ensure_data_dirs, write_to_seg},
        segment::ActiveSegment,
    },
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
    ensure_data_dirs(&root)?;

    // load segments, validate tail, repair index, continue offsets
    let mut active = ActiveSegment::open(&root, Arc::clone(&config))?;
    println!(
        "startup: segment base={} next_offset={} size={}",
        active.base_offset, active.next_offset, active.size
    );

    // high watermark => consumers may read offsets < hw
    // (single node: hw == last offset written + 1)
    let hw = Arc::new(AtomicU64::new(active.next_offset));

    // consumer thread, loops forever
    {
        let hw = Arc::clone(&hw);
        let root = root.clone();
        let config = Arc::clone(&config);
        thread::spawn(move || {
            if let Err(error) = run_consumer(&root, &hw, &config) {
                eprintln!("consumer died: {error}");
            }
        });
    }

    // producer loop on the main thread
    let mut total = 0u64;
    let mut last_report = Instant::now();

    loop {
        for _ in 0..config.produce_burst {
            write_to_seg(
                &mut active,
                Data {
                    msg: LOREM_IPSUM.to_string(),
                },
            )?;
            total += 1;
        }

        // publish only AFTER the bytes reached the OS (page cache)
        hw.store(active.next_offset, Ordering::Release);

        if last_report.elapsed() >= std::time::Duration::from_secs(1) {
            println!(
                "produced={} hw={} active_segment={}",
                total,
                hw.load(Ordering::Relaxed),
                active.base_offset
            );
            last_report = Instant::now();
        }

        thread::sleep(config.produce_pause);
    }
}

fn run_consumer(root: &std::path::Path, hw: &AtomicU64, config: &Arc<SystemConfig>) -> Result<()> {
    let mut next = 0u64;
    let mut consumed = 0u64;
    let mut out = BufWriter::new(File::create("output.log")?);

    loop {
        let high = hw.load(Ordering::Acquire);
        let count = consume_msgs(root, &mut next, high, &mut out, config)?;
        out.flush()?;
        consumed += count;

        if count == 0 {
            thread::sleep(config.consumer_poll);
        } else if consumed % 1000 < count {
            println!("consumed={} next_offset={}", consumed, next);
        }
    }
}
