// TODO: Add CI using git actions after 1st feature.

use std::{
    fs::{self, File, OpenOptions }, io::{ Read, Result, Write }, path::PathBuf, time::Instant
};

static LOREM_IPSUM: &str = "Lorem ipsum dolor sit amet, consectetur adipisicing elit, sed do eiusmod
tempor incididunt ut labore et dolore magna aliqua. Ut enim ad minim veniam,
quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea commodo
consequat. Duis aute irure dolor in reprehenderit in voluptate velit esse
cillum dolore eu fugiat nulla pariatur. Excepteur sint occaecat cupidatat non
proident.\n";

const SEGMENT_MAX_SIZE: u64 = 1_024_000; // (1024 * 1024 => 1MB) 

// TODO: add offset dir
// TODO: add offset reading writing fn
// TODO: add sparse index
// DONE: add file naming logic using max file size and number of msgs(offset)


fn main() {
    let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.push("data");
    path.push("logs");

    let mut p = path.clone();

    let start_p = Instant::now();
    // writing 
    write_msgs(&mut path, LOREM_IPSUM.as_bytes()).unwrap();
    
    println!("Producer time for 10,000 enteries: {}", start_p.elapsed().as_secs());
    
    let start_c = Instant::now();
    //consuming
    consume_msgs(&mut p).unwrap();

     println!("Consumer time for 10,000 enteries: {}", start_c.elapsed().as_secs());
}

fn write_msgs(path: &mut PathBuf, msg: &[u8]) -> Result<()> {
    //msg counter
    let mut count = 0;
    // the very first log file
    path.push(format!("{:020}.log", count));

    // create the data dir. if not exists of disk
    if !path.is_file() {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
    } else {
        println!("dir already created")
    }
    
    //enabling the append for the log file
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .unwrap();

    // appending to the log file
    while count < 10000 {
        let file_size = file.metadata().unwrap().len();
    
        if file_size >= SEGMENT_MAX_SIZE {
            path.set_file_name(format!("{:020}.log", count));
            
            file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .unwrap();
        }

        match file.write_all(msg) {
            Ok(_) => println!("successfully written to {}", path.display()),
            Err(e) => panic!("couldn't write to {}, {}", path.display(), e)
        };

        count += 1;
    }
    
    
    Ok(())
}

fn consume_msgs(dir: &mut PathBuf) -> Result<()>{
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
        .open("output.log")
        .unwrap();

    // 4 kb buffer
    let mut buf = [0u8; 4096]; // 4KB chunks


    // looping through the logs directory
    for segment in segments {
        // each file size is 1 MB
        // and each chunk read is 4KB
        // so each file contain maximum 250
        let mut file = File::open(segment).unwrap();

        loop {
            let bytes = file.read(&mut buf)?;
            if bytes == 0 { break } // EOF
            consumer_file.write_all(&buf[..bytes]).unwrap()
        }
    }

    Ok(())
}