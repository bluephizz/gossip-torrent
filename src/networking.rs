use crate::files::{self, FileBlocksMetadata};
use std::{
    io::{Error, Read, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    thread,
};

// pub const PORT: u16 = 8899;
// actual block
pub const HEADER_STRING: &str = "GTOR BLOCK START";
pub const BLOCK_HEADER_LENGTH: usize = HEADER_STRING.len();
pub const TCP_BLOCK_BUFFER_LENGTH: usize = WRAPPED_BLOCK_SIZE;
pub const WRAPPED_BLOCK_SIZE: usize = BLOCK_HEADER_LENGTH + files::BLOCK_SIZE as usize;

pub const FBM_HEADER_STRING: &str = "GTOR FILE META";
pub const FBM_HEADER_LENGTH: usize = FBM_HEADER_STRING.len();
pub const FBM_MSG_LENGTH: usize = FBM_HEADER_LENGTH + files::FBM_DATA_LENGTH;

// block request
pub const BLOCK_REQ_HEADER_STRING: &str = "GTOR BLOCK REQ";
pub const BLOCK_REQ_HEADER_LENGTH: usize = BLOCK_REQ_HEADER_STRING.len();
pub const BLOCK_REQ_OFFSET_LENGTH: usize = files::BYTE_OFFSET_LENGTH + files::BIT_OFFSET_LENGTH;
pub const BLOCK_REQ_MSG_LENGTH: usize = BLOCK_REQ_HEADER_LENGTH + BLOCK_REQ_OFFSET_LENGTH;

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
pub const FHM_HEADER_STRING: &str = "GTOR FILE HASH";
pub const FHM_HEADER_LENGTH: usize = FHM_HEADER_STRING.len();
pub const FHM_FLAG_LENGTH: usize = 4;
pub const FHM_REPLY_LENGTH: usize = FHM_HEADER_LENGTH + FHM_FLAG_LENGTH;
pub const FHM_RQST_LENGTH: usize = FHM_HEADER_LENGTH + FHM_FLAG_LENGTH + files::FILE_HASH_LENGTH;
pub const FHM_RQST_STRING: &str = "RQST";
pub const FHM_EXST_STRING: &str = "EXST";
pub const FHM_NONE_STRING: &str = "NONE";

pub enum ListenerCloseType
{
    CONN_CLOSED,
    STREAM_MOVED,
}

/*
 * Incoming connections requesting for pieces of a file, request contains
 * the hash of the file
 * 
 * if the stream is moved to the 
 */
pub async fn listen_for_incoming_connections() -> Result<ListenerCloseType, Error>
{
    let listener = TcpListener::bind("0.0.0.0:8899")?;
    let (mut stream, _) = listener.accept()?;
    let mut file_hash_buffer: [u8; FHM_RQST_LENGTH] = [0; FHM_RQST_LENGTH];
    
    loop {
        let read = stream.read(&mut file_hash_buffer)?;
        if read == 0 { return Ok(ListenerCloseType::CONN_CLOSED); }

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
            
            if String::from_utf8(flag_buffer.to_vec()).unwrap_or(String::from("FAILED_PARSING")) != FHM_RQST_STRING.to_string() {
                continue;
            } 
            /*
            * again, this way of parsing the header might be disastrous
            */

            let mut path_str = String::from("");
            if let Some(path) = files::lookup_file_by_hash(&files::FileHash(hash_buffer)) {
                reply_buffer[FHM_HEADER_LENGTH..FHM_HEADER_LENGTH+FHM_FLAG_LENGTH].as_mut().write_all(FHM_EXST_STRING.to_string().as_bytes())?;
                path_str = path;
            }
            else {
                reply_buffer[FHM_HEADER_LENGTH..FHM_HEADER_LENGTH+FHM_FLAG_LENGTH].as_mut().write_all(FHM_NONE_STRING.to_string().as_bytes())?;
            }

            /*
             * Current idea: clone this stream, and use it to send
             * the file blocks;
             */
            thread::spawn(|| async move { handle_file_transfer(path_str, stream) });
            return Ok(ListenerCloseType::STREAM_MOVED);
        }
        
        file_hash_buffer.fill(0);
    }
}

pub async fn handle_file_transfer(path: String, mut stream: TcpStream)
{
    /*
     * 1. wait for file_metadata and store it
     * 
     * 2. wait for incoming block requests containing |
     *    byte and bit offsets                        |
     *                                                | 
     * 3. reply with a wrapped block                  |--> handled by send_file_blocks()
     */
    let file_meta: FileBlocksMetadata;
    
    match receive_file_meta(&mut stream).await {
        Ok(meta) => file_meta = meta,
        Err(_) => {},
    }
    
    send_file_blocks(path, stream).await;
    println!("requsting node closed connection");
}

// runs indefinitely until a msg containing valid file metadata is received
pub async fn receive_file_meta(stream: &mut TcpStream) -> Result<FileBlocksMetadata, Error>
{
    let file_meta_data: FileBlocksMetadata;
    let mut tcp_meta_buffer: [u8; FBM_MSG_LENGTH] = [0; FBM_MSG_LENGTH];
    
    loop {
        let tcp_res = stream.read(&mut tcp_meta_buffer);
        match tcp_res {
            Ok(_) => {},
            Err(err) => {
                eprintln!("Error while incoming tcp msg: {err}");
                continue;
            }
        }
        
        if &tcp_meta_buffer[..FBM_HEADER_LENGTH] == FBM_HEADER_STRING.as_bytes() {
            file_meta_data = FileBlocksMetadata {
                file_size  : u64::from_ne_bytes(tcp_meta_buffer[FBM_HEADER_LENGTH..files::FBM_FIELD_LENGTH].try_into().unwrap()),
                block_size : u64::from_ne_bytes(tcp_meta_buffer[FBM_HEADER_LENGTH+files::FBM_FIELD_LENGTH..2*files::FBM_FIELD_LENGTH].try_into().unwrap()) as usize,
                blocks     : u64::from_ne_bytes(tcp_meta_buffer[FBM_HEADER_LENGTH+2*files::FBM_FIELD_LENGTH..3*files::FBM_FIELD_LENGTH].try_into().unwrap()),
            };

            return Ok(file_meta_data);
        }
    }     
}

pub async fn send_file_blocks(path: String, mut stream: TcpStream)
{
    let mut req_buffer: [u8; BLOCK_REQ_MSG_LENGTH] = [0; BLOCK_REQ_MSG_LENGTH];
    let mut wrapped_block_buffer: [u8; WRAPPED_BLOCK_SIZE] = [0; WRAPPED_BLOCK_SIZE];
            
    loop {
        let read_res = stream.read(&mut req_buffer);
        match read_res {
            Ok(read) => if read == 0 { break },
            Err(err) => eprintln!("Failed to read incoming reqest: {err}"),
        }

        if String::from_utf8(req_buffer[..BLOCK_REQ_HEADER_LENGTH].to_vec()).unwrap() == BLOCK_REQ_HEADER_STRING.to_string() {
            let header_string = String::from(HEADER_STRING);
            wrapped_block_buffer[..BLOCK_HEADER_LENGTH].as_mut().write_all(&header_string.into_bytes()).unwrap();
            
            let byte_offset: u64 = u64::from_ne_bytes(req_buffer[BLOCK_REQ_HEADER_LENGTH..BLOCK_REQ_HEADER_LENGTH+files::BYTE_OFFSET_LENGTH].try_into().unwrap());
            let bit_offset: u8 = u8::from_ne_bytes(req_buffer[BLOCK_REQ_HEADER_LENGTH+files::BYTE_OFFSET_LENGTH..].try_into().unwrap());
            
            match files::get_file_block_by_offset(Path::new(&path), byte_offset, bit_offset) {
                Ok(block) => wrapped_block_buffer[BLOCK_HEADER_LENGTH..].as_mut().write_all(&block).unwrap(),
                Err(err) => eprintln!("Error getting block by offset: {err}"),
            }
            
            match stream.write(&wrapped_block_buffer) {
                Ok(_) => {},
                Err(err) => eprintln!("Error sending blocks to stream: {err}"),
            }
        }

        req_buffer.fill(0);
    }
}

pub fn send_file_metadata(stream: &mut TcpStream, file_path: &Path) -> Result<(), Error>
{
    let meta_gen_res = files::file_block_meta_generator(file_path);
    let file_meta: FileBlocksMetadata;

    match meta_gen_res {
        Ok(meta) => file_meta = meta,
        Err(err) => {
            eprintln!("file meta generator returned an error: {err}");
            return Err(err);
        },
    }

    let mut tcp_buffer: [u8; FBM_MSG_LENGTH] = [0; FBM_MSG_LENGTH];
    let mut file_meta_buffer: [u8; files::FBM_DATA_LENGTH] = [0; files::FBM_DATA_LENGTH];
    
    file_meta_buffer[..files::FBM_FIELD_LENGTH].as_mut().write_all(&file_meta.file_size.to_ne_bytes())?;
    file_meta_buffer[files::FBM_FIELD_LENGTH..2*files::FBM_FIELD_LENGTH].as_mut().write_all(&file_meta.block_size.to_ne_bytes())?;
    file_meta_buffer[2*files::FBM_FIELD_LENGTH..3*files::FBM_FIELD_LENGTH].as_mut().write_all(&file_meta.blocks.to_ne_bytes())?;
        
    tcp_buffer[..FBM_HEADER_LENGTH].as_mut().write_all(FBM_HEADER_STRING.as_bytes())?;
    tcp_buffer[FBM_HEADER_LENGTH..].as_mut().write_all(file_meta_buffer.as_slice())?;

    stream.write_all(&tcp_buffer)?;

    return Ok(());
}

/*
 * In the case where my current approach for handling incoming
 * tcp bytes fails, this should do it (idk how tho)
 */
pub async fn tcp_msg_handler_loop()
{

}

// TODO: This will no longer be a function, instead 
// its internal implementation will be used when the 
// client receives "EXST" flag and it waits for blocks
// after sending their offsets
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

        let mut block_header: [u8; BLOCK_HEADER_LENGTH] = [0; BLOCK_HEADER_LENGTH];
        block_header.as_mut_slice().write_all(&tcp_read_buffer[0..BLOCK_HEADER_LENGTH])?;
        if String::from_utf8(block_header.to_vec()).unwrap_or(String::from("FAILED_PARSING")) == HEADER_STRING.to_string() {
            let mut file_block_buffer: [u8; files::BLOCK_SIZE] = [0; files::BLOCK_SIZE];
            file_block_buffer.as_mut_slice().write_all(&tcp_read_buffer[BLOCK_HEADER_LENGTH..])?;
        }
        /* Either the header doesnt exist, so this is correct handling
        *
        * Or the header was split between two read() calls or 
        * offset within the buffer of a single read call in which case
        * this whole function needs to be rewritten
        */

        tcp_read_buffer.fill(0);
    } 
}