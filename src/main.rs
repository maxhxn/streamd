// TODO: Add CI using git actions after 1st feature.

use std::{
    fs::{self, File, OpenOptions }, io::{ BufReader, BufWriter, ErrorKind, Read, Result, Write }, path::PathBuf, time::Instant
};


// msg for simulation
static LOREM_IPSUM: &str = "Lorem ipsum dolor sit amet, consectetur adipisicing elit, sed do eiusmod
tempor incididunt ut labore et dolore magna aliqua. Ut enim ad minim veniam,
quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea commodo
consequat. Duis aute irure dolor in reprehenderit in voluptate velit esse
cillum dolore eu fugiat nulla pariatur. Excepteur sint occaecat cupidatat non
proident.\n";

// each segment size
const SEGMENT_MAX_SIZE: u64 = 1_048_567; // (1024 * 1024 => 1MB) 

// TODO: add offset dir
// TODO: add offset reading writing fn
// TODO: add sparse index
// DONE: add file naming logic using max file size and number of msgs(offset)


fn main() -> Result<()> {
    let mut dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data");

    let mut sparse_idx = Vec::<(u64, u64)>::new();

    sparse_idx_loader(&mut sparse_idx, _);

    let start_p = Instant::now();
    // writing 
    write_msgs(&mut dir, LOREM_IPSUM.as_bytes())?;
    
    println!("Producer time for 10,000 enteries: {}", start_p.elapsed().as_secs());
    
    let start_c = Instant::now();
    //consuming
    consume_msgs(&mut dir)?;

    println!("Consumer time for 10,000 enteries: {}", start_c.elapsed().as_secs());
    Ok(())
}

fn write_msgs(dir: &mut PathBuf, msg: &[u8]) -> Result<()> {
    dir.push("logs"); // segments will be added here 
    //msg counter
    let mut count = 0;

    // the very first log file
    dir.push(format!("{:020}.log", count));

    // create the data dir. if not exists of disk
    if !dir.is_file() {
        if let Some(parent) = dir.parent() {
            fs::create_dir_all(parent)?;
        }
    } else {
        println!("dir already created")
    }
    
    //enabling the append for the log file
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&dir)?;

    let mut file_size = file.metadata()?.len();

    // appending to the log file
    while count < 10000 {
        if file_size >= SEGMENT_MAX_SIZE {
            dir.push(format!("{:020}.log", count));
            
            file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&dir)?;
        }

        match file.write_all(msg) {
            Ok(_) => println!("successfully written to {}", dir.display()),
            Err(e) => panic!("couldn't write to {}, {}", dir.display(), e)
        };

        count += 1;
        file_size += 4096 // incrementing the file size by 4KB
    }
    
    
    Ok(())
}

fn consume_msgs(dir: &mut PathBuf) -> Result<()>{
    dir.push("logs"); // contains segments
    // reading the logs directory
    let mut segments : Vec<PathBuf>= fs::read_dir(&dir)?
        .map(|e| e.map(|e| e.path()))
        .collect::<Result<_>>()?;   

    // sorting the segment (log files)
    segments.sort();
    
    // creating the consumer file
    let mut consumer_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open("output.log")?;

    // 4 kb buffer
    let mut buf = [0u8; 4096]; // 4KB chunks


    // looping through the logs directory
    for segment in segments {
        // each file size is 1 MB
        // and each chunk read is 4KB
        // so each file contain maximum 250 chunks
        let mut file = File::open(segment)?;

        loop {
            let bytes = file.read(&mut buf)?;
            if bytes == 0 { break } // EOF
            consumer_file.write_all(&buf[..bytes])?
        }
    }

    Ok(())
}

// MAKING SPARSE INDEX:

// while commiting the incoming messages to the disk on every 4KB 
// being committed we commit the spare index to the index file (<group>.index)
// IT WILL HELP IN FAST LOOKUPS FOR CONSUMERS :)

// SPARSE INDEX STRUCTURE:

/*
    - [OFFSET][BYTES POS] "always be 16 bytes in .index file"
    - always read the 16 byte one by one
*/

// this index file will bring into the memory as Vec<(u64, u64)> when
// server starts up.
// while server being up it will be maintained on both disk and memory.

fn sparse_idx_writer(idx_file: &mut File, off: &u64, b_pos: &u64) -> Result<()> {
    let mut rec = [0u8; 16];
    rec[..8].copy_from_slice(&off.to_le_bytes());
    rec[8..].copy_from_slice(&b_pos.to_le_bytes());

    // wrapping index file in BufWriter for faster writes
    let mut writer = BufWriter::new(idx_file);

    writer.write_all(&rec)?;
    
    writer.flush()?; // ensuring persistence

    Ok(())
}

fn sparse_idx_loader(v: &mut Vec<(u64, u64)>, idx_file: &mut File) -> Result<()> {
    // wrapping index file in BufReader for faster reads
    let mut reader = BufReader::new(idx_file);
    
    let mut buf = [0u8; 16]; // 16 bytes buffer for reading

    loop {
        match reader.read_exact(&mut buf) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e),
        }
        
        
        let off = u64::from_le_bytes(buf[..8].try_into().unwrap()); // parsing offset
        let b_pos = u64::from_le_bytes(buf[8..16].try_into().unwrap()); // parsing byte position
        
        v.push((off, b_pos)); // building in-memory idx
    }

    Ok(())
}