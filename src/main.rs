// TODO: Add CI using git actions after 1st feature.

use std::{
    fs::{self, File, OpenOptions}, 
    io::{self, BufRead, Result, Write}, 
    path::{Path, PathBuf}
};

static LOREM_IPSUM: &str = "Lorem ipsum dolor sit amet, consectetur adipisicing elit, sed do eiusmod
tempor incididunt ut labore et dolore magna aliqua. Ut enim ad minim veniam,
quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea commodo
consequat. Duis aute irure dolor in reprehenderit in voluptate velit esse
cillum dolore eu fugiat nulla pariatur. Excepteur sint occaecat cupidatat non
proident.\n";

const SEGMENT_MAX_SIZE: u64 = 1_000_000; // (1024 * 1024 => 1MB) 
// TODO: add offset dir
// TODO: add offset reading writing fn
// TODO: add file naming logic using max file size and number of msgs(offset)



fn main() {
    let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.push("data");
    path.push("logs");

    // writing 
    write_msgs(&mut path, LOREM_IPSUM.as_bytes()).unwrap();
    
    // reading
    /*
    if let Ok(lines) = read_msgs(path) {
        for line in lines.map_while(Result::ok) {
            println!("{}", line)
        }
    }
    */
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


#[allow(unused)]
fn read_msgs<P>(filename: P) -> io::Result<io::Lines<io::BufReader<File>>> 
where P: AsRef<Path> {
    let file = File::open(filename)?;
    Ok(io::BufReader::new(file).lines())
}

