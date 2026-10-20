use crate::files;
use std::{
    io::{Error, Read, Write}, net::{Ipv4Addr, TcpListener, TcpStream},
};

pub const PORT: u16 = 8899;
pub const HEADER_LENGTH: usize = 16;
pub const WRAPPED_BLOCK_SIZE: usize = HEADER_LENGTH + files::BLOCK_SIZE as usize;
pub const HEADER_STRING: &str = "GTOR BLOCK START";
pub const TCP_BLOCK_BUFFER_LENGTH: usize = WRAPPED_BLOCK_SIZE; // helpful comment

/*
 * File Hash Message(FHM) request:
 * "GTOR FILE HASH"    +   "RQST"    +    file_hash
 *         |--> 14 bytes     |--> 4 bytes    |-> 20 bytes
 * 
 * reply for file exists for given hash:
 * "GTOR FILE HASH"    +   "EXST"
 *         |--> 14 bytes     |--> 4 bytes
 * 
 * reply for file doesnt exist for given hash:
 * "GTOR FILE HASH"    +   "NONE"
 *         |--> 14 bytes     |--> 4 bytes
 */
pub const FHM_HEADER_LENGTH: usize = 14;
pub const FHM_FLAG_LENGTH: usize = 4;
pub const FHM_REQ_LENGTH: usize = FHM_HEADER_LENGTH + FHM_FLAG_LENGTH + files::FILE_HASH_LENGTH;
pub const FHM_REPLY_LENGTH: usize = FHM_HEADER_LENGTH + FHM_FLAG_LENGTH;
pub const FHM_HEADER_STRING: &str = "GTOR FILE HASH";
pub const FHM_RQST_STRING: &str = "RQST";
pub const FHM_EXST_STRING: &str = "EXST";
pub const FHM_NONE_STRING: &str = "NONE";

pub fn wrap_block(block_buffer: [u8; files::BLOCK_SIZE as usize]) -> [u8; WRAPPED_BLOCK_SIZE]
{
    let header_string = String::from(HEADER_STRING);
    let mut header_buffer: [u8; HEADER_LENGTH] = [0; HEADER_LENGTH];
    // this shouldn't throw an error, i think
    header_buffer.as_mut_slice().write_all(&header_string.into_bytes()).unwrap();

    let mut wrapped_buffer: [u8; WRAPPED_BLOCK_SIZE] = [0; WRAPPED_BLOCK_SIZE];
    
    for i in 0..HEADER_LENGTH {
        wrapped_buffer[i] = header_buffer[i];
    }
    for i in 0..files::BLOCK_SIZE as usize {
        wrapped_buffer[HEADER_LENGTH + i] = block_buffer[i];
    }

    return wrapped_buffer;
}

pub async fn send_block(addr: Ipv4Addr, wrapped_block: [u8; WRAPPED_BLOCK_SIZE]) -> Result<(), Error>
{
    let mut addr = addr.to_string();
    addr.push_str(":");
    addr.push_str(&PORT.to_string());
    
    let mut stream = TcpStream::connect(addr)?;

    stream.write(&wrapped_block)?;
    // stream.read(&mut [0; 128])?;
    return Ok(());
}

/*
 * Incoming connections requesting for pieces of a file, request contains
 * the hash of the file
 */
pub async fn listen_for_incoming_connections() -> Result<(), Error>
{
    let listener = TcpListener::bind("0.0.0.0:8899")?;
    let (mut stream, _) = listener.accept()?;
    let mut file_hash_buffer: [u8; FHM_REQ_LENGTH] = [0; FHM_REQ_LENGTH];
    
    loop {
        let read = stream.read(&mut file_hash_buffer)?;
        if read == 0 { return Ok(()); }

        let mut msg_header: [u8; FHM_HEADER_LENGTH] = [0; FHM_HEADER_LENGTH];
        msg_header.as_mut_slice().write_all(&file_hash_buffer[0..FHM_HEADER_LENGTH])?;
        
        // biblically accurate tcp msg handler
        if String::from_utf8(file_hash_buffer.to_vec()).unwrap() == FHM_HEADER_STRING.to_string() {
                
            let mut hash_buffer: [u8; files::FILE_HASH_LENGTH] = [0; files::FILE_HASH_LENGTH];
            let mut flag_buffer: [u8; FHM_FLAG_LENGTH] = [0; FHM_FLAG_LENGTH];
            let mut reply_buffer: [u8; FHM_REPLY_LENGTH] = [0; FHM_REPLY_LENGTH];
            
            hash_buffer.as_mut_slice().write_all(&mut file_hash_buffer[FHM_HEADER_LENGTH+FHM_FLAG_LENGTH..])?;
            reply_buffer[..FHM_HEADER_LENGTH].as_mut().write_all(FHM_HEADER_STRING.to_string().as_bytes())?;
            flag_buffer.as_mut_slice().write_all(&mut file_hash_buffer[FHM_HEADER_LENGTH..FHM_HEADER_LENGTH+FHM_FLAG_LENGTH])?;
            
            // Not a valid flag
            if String::from_utf8(flag_buffer.to_vec()).unwrap_or(String::from("FAILED_PARSING")) != FHM_RQST_STRING.to_string() {
                continue;
            }

            if let Some(_) = files::lookup_file_by_hash(&files::FileHash(hash_buffer)) {
                reply_buffer[FHM_HEADER_LENGTH..FHM_HEADER_LENGTH+FHM_FLAG_LENGTH].as_mut().write_all(FHM_EXST_STRING.to_string().as_bytes())?;
            }
            else {
                reply_buffer[FHM_HEADER_LENGTH..FHM_HEADER_LENGTH+FHM_FLAG_LENGTH].as_mut().write_all(FHM_NONE_STRING.to_string().as_bytes())?;
            }

            /*
             * i dont know how to handle connections here so for now the client sending 
             * request for getting a file will receive a confirmation and it can use the 
             * the addr of this stream to initiate a connection
             */
            stream.write(&reply_buffer)?;
        }
        
        file_hash_buffer.fill(0);
    }
}

pub async fn listen_for_blocks() -> Result<(), Error>
{
    let listener = TcpListener::bind("0.0.0.0:8899")?;
    
    let (mut stream, _) = listener.accept()?;
    let mut tcp_read_buffer: [u8; TCP_BLOCK_BUFFER_LENGTH] = [0; TCP_BLOCK_BUFFER_LENGTH];

    loop {
        let read = stream.read(&mut tcp_read_buffer)?;
        if read == 0 { return Ok(()); }

        /*
         * Here im making a big assumption that if a client sends
         * 17 bytes to a server, only the TCP implementation will 
         * know how those 17 bytes were recieved, while the application
         * layer will only perceive the incoming data as 17 bytes that 
         * just magically appeared at some point (the "some point" being 
         * the moment when the entire incoming message was reconstructed 
         * by the server TCP implementation)
         * 
         * I could literally ask an LLM in a single line about this
         * but thats just how i roll
         */

        let mut block_header: [u8; HEADER_LENGTH] = [0; HEADER_LENGTH];
        block_header.as_mut_slice().write_all(&tcp_read_buffer[0..HEADER_LENGTH])?;
        if String::from_utf8(block_header.to_vec()).unwrap_or(String::from("FAILED_PARSING")) == HEADER_STRING.to_string() {
            let mut file_block_buffer: [u8; files::BLOCK_SIZE] = [0; files::BLOCK_SIZE];
            file_block_buffer.as_mut_slice().write_all(&tcp_read_buffer[HEADER_LENGTH..])?;
        } else {
            /* Either the header doesnt exist, so this is correct handling
             *
             * Or the header was split between two read() calls or 
             * offset within the buffer of a single read call in which case
             * this whole function needs to be rewritten
             */
        }

        tcp_read_buffer.fill(0);
    } 
}