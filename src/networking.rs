use crate::files;
use std::{
    io::{Error, Read, Write}, net::{Ipv4Addr, TcpListener, TcpStream},
};

pub const PORT: u16 = 8899;
pub const HEADER_LENGTH: usize = 16;
pub const WRAPPED_BLOCK_LENGTH: usize = HEADER_LENGTH + files::BLOCK_SIZE as usize;
pub const HEADER_STRING: &str = "GTOR BLOCK START";
pub const BUFFER_SIZE: usize = 1024;

pub fn wrap_block(block_buffer: [u8; files::BLOCK_SIZE as usize]) -> [u8; WRAPPED_BLOCK_LENGTH]
{
    let header_string = String::from(HEADER_STRING);
    let mut header_buffer: [u8; HEADER_LENGTH] = [0; HEADER_LENGTH];
    // this shouldn't throw an error, i think
    header_buffer.as_mut_slice().write_all(&header_string.into_bytes()).unwrap();

    let mut wrapped_buffer: [u8; WRAPPED_BLOCK_LENGTH] = [0; WRAPPED_BLOCK_LENGTH];
    
    for i in 0..HEADER_LENGTH {
        wrapped_buffer[i] = header_buffer[i];
    }
    for i in 0..files::BLOCK_SIZE as usize {
        wrapped_buffer[HEADER_LENGTH + i] = block_buffer[i];
    }

    return wrapped_buffer;
}

pub async fn send_block(addr: Ipv4Addr, wrapped_block: [u8; WRAPPED_BLOCK_LENGTH]) -> Result<(), Error>
{
    let mut addr = addr.to_string();
    addr.push_str(":");
    addr.push_str(&PORT.to_string());
    
    let mut stream = TcpStream::connect(addr)?;

    stream.write(&wrapped_block)?;
    // stream.read(&mut [0; 128])?;
    return Ok(());
}

pub async fn listen_for_blocks() -> Result<(), Error>
{
    let listener = TcpListener::bind("0.0.0.0:8899")?;
    println!("all ears");
    
    let (mut stream, _) = listener.accept()?;
    let mut tcp_read_buffer: [u8; BUFFER_SIZE] = [0; BUFFER_SIZE];

    loop {
        let read = stream.read(&mut tcp_read_buffer)?;
        if read == 0 { return Ok(()); }

        // read buffer and perform work here
        
        tcp_read_buffer.fill(0); // NOTE: Check this in case of bugs 
    } 
}