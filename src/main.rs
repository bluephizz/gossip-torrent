mod files;
mod networking;

use std::{net::Ipv4Addr, path::Path};

#[async_std::main]
async fn main()
{
    // let path = Path::new("/home/tensor/dev/probe/rust/main");
    let path = Path::new("/home/tensor/Documents/archive/jobs_report.md");
    let file_blocks_metadata = files::file_block_meta_generator(&path).unwrap();
    let bitwise_progress = files::create_file_block_mask(&file_blocks_metadata);

    // println!("{:?}", bitwise_progress); too large
    println!("{:?} KB", file_blocks_metadata.file_size / 1024);
    println!("{} KB", bitwise_progress.bytes.len() / 1024);

    let byte_offset = (bitwise_progress.bytes.len() / 2) as u64;
    let bit_offset = 4;

    // let byte_offset = 0;
    // let bit_offset = 0;
    let file_block = files::get_file_block_by_offset(path, byte_offset, bit_offset).unwrap();

    // println!("{:?}", file_block); too large

    let local_test_addr = Ipv4Addr::from_octets([127, 0, 0, 1]);
    match networking::send_block(local_test_addr, networking::wrap_block(file_block)).await {
        Ok(_) => println!("block sent"),
        Err(err) => eprintln!("failed to send block with errror: {err}"),
    }

    match networking::listen_for_blocks().await {
        Ok(_) => println!("exited successfully"),
        Err(err) => eprintln!("Encountered error while listening: {err}"),
    }

    println!("exited");
}