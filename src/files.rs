use std::{
    collections::HashMap,
    fmt,
    fs::{self, File},
    io::{BufReader, Error, ErrorKind, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

pub const BLOCK_SIZE: usize = 16 * 1024;
pub const FILE_HASH_LENGTH: usize = 20;
pub const BYTE_OFFSET_LENGTH: usize = 8;
pub const BIT_OFFSET_LENGTH: usize = 1;

pub const FBM_FIELD_LENGTH: usize = 8;
pub const FBM_DATA_LENGTH: usize = 3 * FBM_FIELD_LENGTH;

const REGISTRY_MAGIC: &[u8; 8] = b"GTORREG1";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FileHash(pub [u8; FILE_HASH_LENGTH]);

impl FileHash {
    pub fn to_hex(&self) -> String {
        let mut s = String::with_capacity(FILE_HASH_LENGTH * 2);
        for b in &self.0 {
            s.push_str(&format!("{b:02x}"));
        }
        s
    }

    pub fn from_hex(hex: &str) -> Result<Self, Error> {
        let trimmed = hex.trim();
        if trimmed.len() != FILE_HASH_LENGTH * 2 {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                format!(
                    "expected {} hex characters, got {}",
                    FILE_HASH_LENGTH * 2,
                    trimmed.len()
                ),
            ));
        }
        let mut bytes = [0u8; FILE_HASH_LENGTH];
        for (i, chunk) in trimmed.as_bytes().chunks_exact(2).enumerate() {
            let chunk_str = std::str::from_utf8(chunk)
                .map_err(|_| Error::new(ErrorKind::InvalidInput, "invalid UTF-8 in hex hash"))?;
            bytes[i] = u8::from_str_radix(chunk_str, 16)
                .map_err(|_| Error::new(ErrorKind::InvalidInput, "invalid hex digit in hash"))?;
        }
        Ok(FileHash(bytes))
    }
}

impl fmt::Display for FileHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

/// Pure-Rust FIPS 180-4 SHA-1 hasher for 20-byte `FileHash` digests.
pub struct Sha1 {
    state: [u32; 5],
    len_bits: u64,
    buf: [u8; 64],
    buf_len: usize,
}

impl Sha1 {
    pub fn new() -> Self {
        Self {
            state: [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0],
            len_bits: 0,
            buf: [0u8; 64],
            buf_len: 0,
        }
    }

    pub fn update(&mut self, mut data: &[u8]) {
        self.len_bits = self.len_bits.wrapping_add((data.len() as u64) * 8);

        if self.buf_len > 0 {
            let need = 64 - self.buf_len;
            if data.len() < need {
                self.buf[self.buf_len..self.buf_len + data.len()].copy_from_slice(data);
                self.buf_len += data.len();
                return;
            }
            self.buf[self.buf_len..64].copy_from_slice(&data[..need]);
            let block = self.buf;
            self.compress(&block);
            self.buf_len = 0;
            data = &data[need..];
        }

        while data.len() >= 64 {
            let mut block = [0u8; 64];
            block.copy_from_slice(&data[..64]);
            self.compress(&block);
            data = &data[64..];
        }

        if !data.is_empty() {
            self.buf[..data.len()].copy_from_slice(data);
            self.buf_len = data.len();
        }
    }

    pub fn finalize(mut self) -> FileHash {
        self.buf[self.buf_len] = 0x80;
        self.buf_len += 1;

        if self.buf_len > 56 {
            self.buf[self.buf_len..64].fill(0);
            let block = self.buf;
            self.compress(&block);
            self.buf_len = 0;
        }

        self.buf[self.buf_len..56].fill(0);
        self.buf[56..64].copy_from_slice(&self.len_bits.to_be_bytes());
        let block = self.buf;
        self.compress(&block);

        let mut out = [0u8; FILE_HASH_LENGTH];
        for (i, word) in self.state.iter().enumerate() {
            out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
        }
        FileHash(out)
    }

    fn compress(&mut self, block: &[u8; 64]) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }

        let [mut a, mut b, mut c, mut d, mut e] = self.state;

        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDCu32),
                _ => (b ^ c ^ d, 0xCA62C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }

        self.state[0] = self.state[0].wrapping_add(a);
        self.state[1] = self.state[1].wrapping_add(b);
        self.state[2] = self.state[2].wrapping_add(c);
        self.state[3] = self.state[3].wrapping_add(d);
        self.state[4] = self.state[4].wrapping_add(e);
    }
}

impl Default for Sha1 {
    fn default() -> Self {
        Self::new()
    }
}

pub fn sha1_bytes(data: &[u8]) -> FileHash {
    let mut hasher = Sha1::new();
    hasher.update(data);
    hasher.finalize()
}

pub fn compute_file_hash(path: &Path) -> Result<FileHash, Error> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    let mut hasher = Sha1::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BitwiseProgress {
    pub bytes: Vec<u8>,
    pub trailing_bits_len: u8,
}

impl BitwiseProgress {
    pub fn new(total_blocks: u64) -> Self {
        let trailing = (total_blocks % 8) as u8;
        let num_bytes = total_blocks.div_ceil(8) as usize;
        Self {
            bytes: vec![0; num_bytes],
            trailing_bits_len: trailing,
        }
    }

    pub fn total_blocks(&self) -> u64 {
        if self.bytes.is_empty() {
            return 0;
        }
        if self.trailing_bits_len == 0 {
            (self.bytes.len() as u64) * 8
        } else {
            ((self.bytes.len() as u64) - 1) * 8 + self.trailing_bits_len as u64
        }
    }

    pub fn block_index_to_offsets(block_idx: u64) -> (u64, u8) {
        (block_idx / 8, (block_idx % 8) as u8)
    }

    pub fn offsets_to_block_index(byte_offset: u64, bit_offset: u8) -> Result<u64, Error> {
        if bit_offset >= 8 {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                format!("bit_offset must be < 8, got {bit_offset}"),
            ));
        }
        byte_offset
            .checked_mul(8)
            .and_then(|v| v.checked_add(bit_offset as u64))
            .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "block offset overflow"))
    }

    pub fn has_block(&self, block_idx: u64) -> bool {
        if block_idx >= self.total_blocks() {
            return false;
        }
        let (byte_idx, bit_idx) = Self::block_index_to_offsets(block_idx);
        (self.bytes[byte_idx as usize] & (1u8 << bit_idx)) != 0
    }

    pub fn set_block(&mut self, block_idx: u64) {
        if block_idx >= self.total_blocks() {
            return;
        }
        let (byte_idx, bit_idx) = Self::block_index_to_offsets(block_idx);
        self.bytes[byte_idx as usize] |= 1u8 << bit_idx;
    }

    pub fn mark_all(&mut self) {
        for idx in 0..self.total_blocks() {
            self.set_block(idx);
        }
    }

    pub fn completed_count(&self) -> u64 {
        let total = self.total_blocks();
        (0..total).filter(|&idx| self.has_block(idx)).count() as u64
    }

    pub fn is_complete(&self) -> bool {
        self.completed_count() == self.total_blocks()
    }

    pub fn missing_blocks(&self) -> Vec<(u64, u8)> {
        let total = self.total_blocks();
        let mut missing = Vec::new();
        for idx in 0..total {
            if !self.has_block(idx) {
                missing.push(Self::block_index_to_offsets(idx));
            }
        }
        missing
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileBlocksMetadata {
    pub file_size: u64,
    pub block_size: usize,
    pub blocks: u64,
}

impl FileBlocksMetadata {
    pub fn to_be_bytes(&self) -> [u8; FBM_DATA_LENGTH] {
        let mut buf = [0u8; FBM_DATA_LENGTH];
        buf[0..FBM_FIELD_LENGTH].copy_from_slice(&self.file_size.to_be_bytes());
        buf[FBM_FIELD_LENGTH..2 * FBM_FIELD_LENGTH]
            .copy_from_slice(&(self.block_size as u64).to_be_bytes());
        buf[2 * FBM_FIELD_LENGTH..3 * FBM_FIELD_LENGTH].copy_from_slice(&self.blocks.to_be_bytes());
        buf
    }

    pub fn from_be_bytes(buf: &[u8; FBM_DATA_LENGTH]) -> Result<Self, Error> {
        let file_size = u64::from_be_bytes(buf[0..FBM_FIELD_LENGTH].try_into().unwrap());
        let block_size = u64::from_be_bytes(
            buf[FBM_FIELD_LENGTH..2 * FBM_FIELD_LENGTH]
                .try_into()
                .unwrap(),
        ) as usize;
        let blocks = u64::from_be_bytes(
            buf[2 * FBM_FIELD_LENGTH..3 * FBM_FIELD_LENGTH]
                .try_into()
                .unwrap(),
        );
        if block_size == 0 || block_size > BLOCK_SIZE {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("unsupported block_size: {block_size}"),
            ));
        }
        let expected_blocks = file_size.div_ceil(block_size as u64);
        if blocks != expected_blocks {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("inconsistent block count {blocks}, expected {expected_blocks}"),
            ));
        }
        Ok(Self {
            file_size,
            block_size,
            blocks,
        })
    }
}

pub fn file_block_meta_generator(path: &Path) -> Result<FileBlocksMetadata, Error> {
    let meta = fs::metadata(path)?;
    let file_size = meta.len();
    let blocks = file_size.div_ceil(BLOCK_SIZE as u64);
    Ok(FileBlocksMetadata {
        file_size,
        block_size: BLOCK_SIZE,
        blocks,
    })
}

pub fn create_file_block_mask(file_blocks_meta: &FileBlocksMetadata) -> BitwiseProgress {
    BitwiseProgress::new(file_blocks_meta.blocks)
}

pub fn get_file_block_by_offset(
    path: &Path,
    byte_offset: u64,
    bit_offset: u8,
) -> Result<Vec<u8>, Error> {
    let block_idx = BitwiseProgress::offsets_to_block_index(byte_offset, bit_offset)?;
    let file_byte_offset = block_idx
        .checked_mul(BLOCK_SIZE as u64)
        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "file offset overflow"))?;

    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len();
    if file_byte_offset >= file_len {
        return Err(Error::new(
            ErrorKind::UnexpectedEof,
            format!("block {block_idx} starts at {file_byte_offset} >= file size {file_len}"),
        ));
    }

    file.seek(SeekFrom::Start(file_byte_offset))?;
    let mut buffer = vec![0u8; BLOCK_SIZE];
    let expected = ((file_len - file_byte_offset) as usize).min(BLOCK_SIZE);
    file.read_exact(&mut buffer[..expected])?;
    Ok(buffer)
}

pub fn write_file_block_by_offset(
    file: &mut File,
    file_size: u64,
    byte_offset: u64,
    bit_offset: u8,
    block: &[u8],
) -> Result<(), Error> {
    if block.len() != BLOCK_SIZE {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            format!("expected block of {BLOCK_SIZE} bytes, got {}", block.len()),
        ));
    }
    let block_idx = BitwiseProgress::offsets_to_block_index(byte_offset, bit_offset)?;
    let file_byte_offset = block_idx
        .checked_mul(BLOCK_SIZE as u64)
        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "file offset overflow"))?;
    if file_byte_offset >= file_size {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            format!("block {block_idx} starts past file_size {file_size}"),
        ));
    }
    let valid_len = ((file_size - file_byte_offset) as usize).min(BLOCK_SIZE);
    file.seek(SeekFrom::Start(file_byte_offset))?;
    file.write_all(&block[..valid_len])?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    pub path: PathBuf,
    pub meta: FileBlocksMetadata,
}

#[derive(Debug, Clone, Default)]
pub struct FileRegistry {
    entries: HashMap<FileHash, FileEntry>,
}

impl FileRegistry {
    pub fn new() -> Self {
        Self {
            entries: HashMap::new(),
        }
    }

    pub fn register_file(&mut self, path: &Path) -> Result<(FileHash, FileBlocksMetadata), Error> {
        let abs_path = fs::canonicalize(path)?;
        let meta = file_block_meta_generator(&abs_path)?;
        let hash = compute_file_hash(&abs_path)?;
        self.entries.insert(
            hash,
            FileEntry {
                path: abs_path,
                meta,
            },
        );
        Ok((hash, meta))
    }

    pub fn insert_verified(&mut self, hash: FileHash, path: PathBuf, meta: FileBlocksMetadata) {
        self.entries.insert(hash, FileEntry { path, meta });
    }

    pub fn get(&self, hash: &FileHash) -> Option<&FileEntry> {
        self.entries.get(hash)
    }

    pub fn entries(&self) -> impl Iterator<Item = (&FileHash, &FileEntry)> {
        self.entries.iter()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn load(path: &Path) -> Result<Self, Error> {
        if !path.try_exists()? {
            return Ok(Self::new());
        }
        let mut file = File::open(path)?;
        let mut magic = [0u8; 8];
        match file.read_exact(&mut magic) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::UnexpectedEof => return Ok(Self::new()),
            Err(err) => return Err(err),
        }
        if &magic != REGISTRY_MAGIC {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "invalid registry file magic",
            ));
        }
        let mut count_buf = [0u8; 4];
        file.read_exact(&mut count_buf)?;
        let count = u32::from_be_bytes(count_buf) as usize;

        let mut registry = Self::new();
        for _ in 0..count {
            let mut hash_buf = [0u8; FILE_HASH_LENGTH];
            file.read_exact(&mut hash_buf)?;
            let mut meta_buf = [0u8; FBM_DATA_LENGTH];
            file.read_exact(&mut meta_buf)?;
            let meta = FileBlocksMetadata::from_be_bytes(&meta_buf)?;

            let mut path_len_buf = [0u8; 4];
            file.read_exact(&mut path_len_buf)?;
            let path_len = u32::from_be_bytes(path_len_buf) as usize;
            let mut path_bytes = vec![0u8; path_len];
            file.read_exact(&mut path_bytes)?;
            let path_str = String::from_utf8(path_bytes)
                .map_err(|_| Error::new(ErrorKind::InvalidData, "invalid UTF-8 in registry path"))?;
            let entry_path = PathBuf::from(path_str);
            if entry_path.exists() {
                registry.entries.insert(
                    FileHash(hash_buf),
                    FileEntry {
                        path: entry_path,
                        meta,
                    },
                );
            }
        }
        Ok(registry)
    }

    pub fn save(&self, path: &Path) -> Result<(), Error> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let mut file = File::create(path)?;
        file.write_all(REGISTRY_MAGIC)?;
        file.write_all(&(self.entries.len() as u32).to_be_bytes())?;
        for (hash, entry) in &self.entries {
            file.write_all(&hash.0)?;
            file.write_all(&entry.meta.to_be_bytes())?;
            let path_str = entry.path.to_str().ok_or_else(|| {
                Error::new(ErrorKind::InvalidInput, "non-UTF-8 path cannot be persisted")
            })?;
            let path_bytes = path_str.as_bytes();
            file.write_all(&(path_bytes.len() as u32).to_be_bytes())?;
            file.write_all(path_bytes)?;
        }
        Ok(())
    }
}

pub fn lookup_file_by_hash(registry: &FileRegistry, hash: &FileHash) -> Option<PathBuf> {
    registry.get(hash).map(|entry| entry.path.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "gtor_files_test_{name}_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn sha1_matches_standard_vectors() {
        assert_eq!(
            sha1_bytes(b"").to_hex(),
            "da39a3ee5e6b4b0d3255bfef95601890afd80709"
        );
        assert_eq!(
            sha1_bytes(b"abc").to_hex(),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
        assert_eq!(
            sha1_bytes(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq").to_hex(),
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
        );
    }

    #[test]
    fn block_metadata_and_mask_roundtrip() {
        let dir = temp_dir("meta");
        let file_path = dir.join("sample.bin");
        let data = vec![0xABu8; BLOCK_SIZE * 2 + 123];
        fs::write(&file_path, &data).unwrap();

        let meta = file_block_meta_generator(&file_path).unwrap();
        assert_eq!(meta.file_size, (BLOCK_SIZE * 2 + 123) as u64);
        assert_eq!(meta.blocks, 3);

        let mut mask = create_file_block_mask(&meta);
        assert_eq!(mask.total_blocks(), 3);
        assert!(!mask.is_complete());
        assert_eq!(mask.missing_blocks(), vec![(0, 0), (0, 1), (0, 2)]);

        mask.set_block(0);
        mask.set_block(2);
        assert!(mask.has_block(0));
        assert!(!mask.has_block(1));
        assert!(mask.has_block(2));
        assert_eq!(mask.missing_blocks(), vec![(0, 1)]);

        mask.set_block(1);
        assert!(mask.is_complete());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn read_and_write_blocks_with_partial_tail() {
        let dir = temp_dir("blocks");
        let src = dir.join("src.bin");
        let dst = dir.join("dst.bin");
        let payload: Vec<u8> = (0..(BLOCK_SIZE * 2 + 500)).map(|i| (i % 251) as u8).collect();
        fs::write(&src, &payload).unwrap();

        let meta = file_block_meta_generator(&src).unwrap();
        let mut out = File::create(&dst).unwrap();
        out.set_len(meta.file_size).unwrap();

        for idx in 0..meta.blocks {
            let (byte_off, bit_off) = BitwiseProgress::block_index_to_offsets(idx);
            let block = get_file_block_by_offset(&src, byte_off, bit_off).unwrap();
            write_file_block_by_offset(&mut out, meta.file_size, byte_off, bit_off, &block).unwrap();
        }
        drop(out);

        assert_eq!(fs::read(&dst).unwrap(), payload);
        assert_eq!(compute_file_hash(&src).unwrap(), compute_file_hash(&dst).unwrap());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn registry_persists_and_reloads() {
        let dir = temp_dir("reg");
        let file_path = dir.join("hello.txt");
        fs::write(&file_path, b"hello gossip torrent").unwrap();
        let reg_path = dir.join("registry.dat");

        let mut reg = FileRegistry::new();
        let (hash, meta) = reg.register_file(&file_path).unwrap();
        reg.save(&reg_path).unwrap();

        let loaded = FileRegistry::load(&reg_path).unwrap();
        let entry = loaded.get(&hash).unwrap();
        assert_eq!(entry.meta, meta);
        assert_eq!(lookup_file_by_hash(&loaded, &hash).unwrap(), entry.path);
        fs::remove_dir_all(&dir).unwrap();
    }
}
