use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Error},
    path::Path,
};

pub const BLOCK_SIZE: usize = 16 * 1024;
pub const FILE_HASH_LENGTH: usize = 20; 
pub const BYTE_OFFSET_LENGTH: usize = 8;
pub const BIT_OFFSET_LENGTH: usize = 1;

pub struct FileHash(pub [u8; FILE_HASH_LENGTH]);

#[derive(Debug)]
pub struct BitwiseProgress
{
    pub bytes: Vec<u8>,
    pub trailing_bits_len: u8,
}

#[derive(Debug)]
pub struct FileBlocksMetadata
{
    pub file_size: u64,
    pub block_size: usize,
    pub blocks: u64,
}
pub const FBM_FIELD_LENGTH: usize = 8;
pub const FBM_DATA_LENGTH: usize = 3 * FBM_FIELD_LENGTH;

// wont mind if this was async
pub fn file_block_meta_generator(path: &Path) -> Result<FileBlocksMetadata, Error>
{
    let file_size: u64;
    match fs::metadata(&path) {
        Ok(meta) => file_size = meta.len(),
        Err(err) => {
            eprintln!("Failed to generate metadata: {err}");
            /*
             * Creating a custom ErrorKind enum and implementing
             * its traits is too much work for now
             */
            return Err(err);
        }
    }
    
    let blocks = file_size / BLOCK_SIZE as u64 + file_size % BLOCK_SIZE as u64;
    let meta = FileBlocksMetadata {
        file_size: file_size,
        block_size: BLOCK_SIZE,
        blocks,
    };
    return Ok(meta);
}

/*
 * TODO: Move this to a struct + impl since this might require
 * methods associated on this bytes array
 */
pub fn create_file_block_mask(file_blocks_meta: &FileBlocksMetadata) -> BitwiseProgress
{
    let trailing_byte = if file_blocks_meta.blocks % 8 > 0 {1} else {0};
    let num_bytes = file_blocks_meta.blocks / 8 + trailing_byte;
    let bitset = vec![0; num_bytes as usize];
    
    let bitwise_prog = BitwiseProgress {
        bytes: bitset,
        trailing_bits_len: (file_blocks_meta.blocks % 8) as u8,
    };
    return bitwise_prog;
}

pub fn get_file_block_by_offset(path: &Path, byte_offset: u64, bit_offset: u8) -> Result<[u8; BLOCK_SIZE as usize], Error>
{
    let mut buffer: [u8; BLOCK_SIZE as usize] = [0; BLOCK_SIZE as usize];
    let file_reader_offset = byte_offset * 8 + bit_offset as u64;
    
    let mut file = File::open(&path)?;

    match file.seek(SeekFrom::Start(file_reader_offset)) {
        Ok(_) => {
            // i assume the error here just falls to the Err branch
            // of this this match block
            file.read_exact(&mut buffer)?;
        },
        Err(err) => {
            eprintln!("{}", &err.to_string());
            return Err(err);
        }
    }

    return Ok(buffer);
}

pub fn lookup_file_by_hash(hash: &FileHash) -> Option<String> // location of the file
{
    return None;
}