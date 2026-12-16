// Copyright 2025 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Compression codecs for Kafka record batches (org.apache.kafka.common.compress).
//!
//! Uses an enum (not trait) since the set of compression types is fixed by the
//! protocol. Each variant wraps configuration specific to that codec.
//!
//! Corresponds to Java's `org.apache.kafka.common.compress.Compression` and its
//! subclasses (`NoCompression`, `GzipCompression`, `SnappyCompression`,
//! `Lz4Compression`, `ZstdCompression`).
//!
//! # Dead-code lint
//!
//! Java marks this package "not a supported API", so it is crate-private. It
//! is translated in full (DoD #2), but the client uses only part of it; the
//! rest has no caller yet, or only the translated tests. Nothing outside the
//! crate can reach it, so the module allows dead code rather than dropping
//! Java methods.

#![expect(unused_imports)]
#![cfg_attr(not(test), expect(dead_code))]

mod compression;
pub mod gzip_compression;
pub mod lz4_compression;
pub mod zstd_compression;

pub use compression::{Compression, StatelessCompressionBuilder};
pub use gzip_compression::GzipCompression;
pub use lz4_compression::Lz4Compression;
pub use zstd_compression::ZstdCompression;

use std::io::{self, BufRead, Cursor, Read, Write};

// --- Xerial/snappy-java framing format ---
//
// The Java client writes snappy batches in the xerial/snappy-java block
// format, NOT the standard Snappy framing format (RFC 7849). The formats are
// incompatible.
//
// Xerial format:
//   - 16-byte magic header
//   - Sequence of blocks, each: 4-byte big-endian compressed length + compressed data
//
// librdkafka writes a snappy batch as one raw snappy block, with no header.
// snappy-java's `SnappyInputStream` reads both, and so does the reader here:
// input without the magic header is decompressed as one raw block.
//
// See: https://github.com/xerial/snappy-java

/// Magic header for the xerial/snappy-java format.
#[cfg(feature = "snappy")]
const XERIAL_HEADER: [u8; 16] = [
    0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0, // magic
    0, 0, 0, 1, // min compatible version
    0, 0, 0, 1, // version
];

/// Default block size for xerial snappy (matches Java's default of 32KB).
#[cfg(feature = "snappy")]
const XERIAL_BLOCK_SIZE: usize = 32 * 1024;

/// The longest compressed block the reader accepts: snappy-java's
/// `SnappyInputStream.MAX_CHUNK_SIZE` (512 MiB), which Kafka keeps by building
/// its `SnappyInputStream` with the default constructor
/// (`SnappyCompression.wrapForInput`).
#[cfg(feature = "snappy")]
const XERIAL_MAX_CHUNK_SIZE: usize = 512 * 1024 * 1024;

/// A writer that compresses data using the xerial/snappy-java block format.
///
/// Buffers input data and compresses in blocks when the buffer reaches
/// `XERIAL_BLOCK_SIZE`. Call `finish()` to flush the final block.
#[cfg(feature = "snappy")]
pub struct XerialSnappyWriter<W: Write> {
    inner: W,
    buffer: Vec<u8>,
    header_written: bool,
}

#[cfg(feature = "snappy")]
impl<W: Write> XerialSnappyWriter<W> {
    fn new(inner: W) -> Self {
        Self { inner, buffer: Vec::with_capacity(XERIAL_BLOCK_SIZE), header_written: false }
    }

    fn ensure_header(&mut self) -> io::Result<()> {
        if !self.header_written {
            self.inner.write_all(&XERIAL_HEADER)?;
            self.header_written = true;
        }
        Ok(())
    }

    fn flush_block(&mut self) -> io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        self.ensure_header()?;
        let mut encoder = snap::raw::Encoder::new();
        let compressed = encoder
            .compress_vec(&self.buffer)
            .map_err(|e| io::Error::other(e.to_string()))?;
        let len = compressed.len() as u32;
        self.inner.write_all(&len.to_be_bytes())?;
        self.inner.write_all(&compressed)?;
        self.buffer.clear();
        Ok(())
    }

    fn finish(mut self) -> io::Result<W> {
        self.ensure_header()?;
        self.flush_block()?;
        Ok(self.inner)
    }
}

#[cfg(feature = "snappy")]
impl<W: Write> Write for XerialSnappyWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.buffer.extend_from_slice(buf);
        while self.buffer.len() >= XERIAL_BLOCK_SIZE {
            let block: Vec<u8> = self.buffer.drain(..XERIAL_BLOCK_SIZE).collect();
            self.ensure_header()?;
            let mut encoder = snap::raw::Encoder::new();
            let compressed = encoder.compress_vec(&block).map_err(|e| io::Error::other(e.to_string()))?;
            let len = compressed.len() as u32;
            self.inner.write_all(&len.to_be_bytes())?;
            self.inner.write_all(&compressed)?;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// A reader that decompresses snappy data as snappy-java's
/// `SnappyInputStream` does: in the xerial/snappy-java block format, or as one
/// raw snappy block.
///
/// Input with the xerial magic header is decompressed one block at a time.
/// Input without it, as librdkafka writes it, is read in full and
/// decompressed whole, into a buffer of the size the block declares.
#[cfg(feature = "snappy")]
pub struct XerialSnappyReader<R: Read> {
    inner: R,
    decompressed: Cursor<Vec<u8>>,
    header_read: bool,
}

#[cfg(feature = "snappy")]
impl<R: Read> XerialSnappyReader<R> {
    fn new(inner: R) -> Self {
        Self { inner, decompressed: Cursor::new(Vec::new()), header_read: false }
    }

    /// Like snappy-java's `SnappyInputStream.readHeader`: input without the
    /// xerial magic, or shorter than its header, is one raw snappy block
    /// (`readFully`). librdkafka writes snappy batches this way.
    fn ensure_header(&mut self) -> io::Result<()> {
        if self.header_read {
            return Ok(());
        }
        // Read as much of the header as there is, as `readHeader` reads it:
        // `read_exact` would refuse a raw block shorter than the header.
        let mut header = [0u8; XERIAL_HEADER.len()];
        let mut header_len = 0;
        while header_len < header.len() {
            match self.inner.read(&mut header[header_len..]) {
                Ok(0) => break,
                Ok(n) => header_len += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {},
                Err(e) => return Err(e),
            }
        }
        if header_len == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "[EMPTY_INPUT] Cannot decompress empty stream",
            ));
        }
        if header_len < XERIAL_HEADER.len() || header[..8] != XERIAL_HEADER[..8] {
            // `inner` is at its end after this, so `read_next_block` finds no
            // block after the raw one.
            let mut block = header[..header_len].to_vec();
            self.inner.read_to_end(&mut block)?;
            let decompressed = snap::raw::Decoder::new()
                .decompress_vec(&block)
                .map_err(|e| io::Error::other(e.to_string()))?;
            self.decompressed = Cursor::new(decompressed);
        }
        self.header_read = true;
        Ok(())
    }

    fn read_next_block(&mut self) -> io::Result<bool> {
        let mut len_buf = [0u8; 4];
        match self.inner.read_exact(&mut len_buf) {
            Ok(()) => {},
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(false),
            Err(e) => return Err(e),
        }
        let compressed_len = checked_chunk_size(len_buf)?;
        let mut compressed = vec![0u8; compressed_len];
        self.inner.read_exact(&mut compressed)?;
        let mut decoder = snap::raw::Decoder::new();
        let decompressed = decoder
            .decompress_vec(&compressed)
            .map_err(|e| io::Error::other(e.to_string()))?;
        self.decompressed = Cursor::new(decompressed);
        Ok(true)
    }
}

/// A block's length field, checked as snappy-java's
/// `SnappyInputStream.hasNextChunk` checks it before allocating for the block.
/// Java reads the field as a signed `int`, so a length of 2 GiB or more is
/// negative there; a negative length and one above [`XERIAL_MAX_CHUNK_SIZE`]
/// are refused with snappy-java's messages, which `SnappyError.getMessage()`
/// prefixes with the error code.
///
/// Java first compares the field with `SnappyCodec.MAGIC_HEADER_HEAD`, the
/// start of a concatenated stream's header. This reader does not read
/// concatenated streams, so such a header is refused here as a negative length.
#[cfg(feature = "snappy")]
fn checked_chunk_size(len_buf: [u8; 4]) -> io::Result<usize> {
    let chunk_size = i32::from_be_bytes(len_buf);
    let Ok(len) = usize::try_from(chunk_size) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("[INVALID_CHUNK_SIZE] chunkSize is too big or negative : {chunk_size}"),
        ));
    };
    if len > XERIAL_MAX_CHUNK_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "[FAILED_TO_UNCOMPRESS] Received chunkSize {} is greater than max configured chunk size {}",
                group_thousands(len),
                group_thousands(XERIAL_MAX_CHUNK_SIZE)
            ),
        ));
    }
    Ok(len)
}

/// `n` with its digits in groups of three separated by commas, as Java's `%,d`
/// formats it in an English locale.
#[cfg(feature = "snappy")]
fn group_thousands(n: usize) -> String {
    let digits = n.to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

#[cfg(feature = "snappy")]
impl<R: Read> Read for XerialSnappyReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.ensure_header()?;
        loop {
            let n = self.decompressed.read(buf)?;
            if n > 0 {
                return Ok(n);
            }
            if !self.read_next_block()? {
                return Ok(0);
            }
        }
    }
}

/// A writer that compresses data.
///
/// This enum wraps the different compression encoder types. Use
/// [`finish()`](CompressingWriter::finish) to finalize compression and
/// recover the inner writer.
#[non_exhaustive]
pub enum CompressingWriter<W: Write> {
    /// No compression — data is passed through.
    None(W),
    /// Gzip compression.
    #[cfg(feature = "gzip")]
    Gzip(flate2::write::GzEncoder<W>),
    /// Snappy compression using xerial/snappy-java block format (boxed to reduce enum size).
    #[cfg(feature = "snappy")]
    Snappy(Box<XerialSnappyWriter<W>>),
    /// LZ4 compression.
    #[cfg(feature = "lz4")]
    Lz4(lz4_flex::frame::FrameEncoder<W>),
    /// Zstd compression.
    #[cfg(feature = "zstd")]
    Zstd(zstd::Encoder<'static, W>),
}

impl<W: Write> CompressingWriter<W> {
    /// Finalize the compression and return the inner writer.
    pub fn finish(self) -> io::Result<W> {
        match self {
            Self::None(w) => Ok(w),
            #[cfg(feature = "gzip")]
            Self::Gzip(encoder) => encoder.finish(),
            #[cfg(feature = "snappy")]
            Self::Snappy(encoder) => encoder.finish(),
            #[cfg(feature = "lz4")]
            Self::Lz4(encoder) => encoder.finish().map_err(|e| io::Error::other(e.to_string())),
            #[cfg(feature = "zstd")]
            Self::Zstd(encoder) => encoder.finish(),
        }
    }
}

impl<W: Write> Write for CompressingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::None(w) => w.write(buf),
            #[cfg(feature = "gzip")]
            Self::Gzip(w) => w.write(buf),
            #[cfg(feature = "snappy")]
            Self::Snappy(w) => w.write(buf),
            #[cfg(feature = "lz4")]
            Self::Lz4(w) => w.write(buf),
            #[cfg(feature = "zstd")]
            Self::Zstd(w) => w.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::None(w) => w.flush(),
            #[cfg(feature = "gzip")]
            Self::Gzip(w) => w.flush(),
            #[cfg(feature = "snappy")]
            Self::Snappy(w) => w.flush(),
            #[cfg(feature = "lz4")]
            Self::Lz4(w) => w.flush(),
            #[cfg(feature = "zstd")]
            Self::Zstd(w) => w.flush(),
        }
    }
}

/// A reader that decompresses data, read in place from a [`BufRead`] (see
/// [`Compression::wrap_for_input`]).
#[non_exhaustive]
pub enum DecompressingReader<R: BufRead> {
    /// No compression — data is passed through.
    None(R),
    /// Gzip decompression.
    #[cfg(feature = "gzip")]
    Gzip(flate2::bufread::GzDecoder<R>),
    /// Snappy decompression: the xerial/snappy-java block format, or one raw
    /// snappy block.
    #[cfg(feature = "snappy")]
    Snappy(XerialSnappyReader<R>),
    /// LZ4 decompression.
    #[cfg(feature = "lz4")]
    Lz4(lz4_flex::frame::FrameDecoder<R>),
    /// Zstd decompression.
    #[cfg(feature = "zstd")]
    Zstd(zstd::Decoder<'static, R>),
}

impl<R: BufRead> Read for DecompressingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::None(r) => r.read(buf),
            #[cfg(feature = "gzip")]
            Self::Gzip(r) => r.read(buf),
            #[cfg(feature = "snappy")]
            Self::Snappy(r) => r.read(buf),
            #[cfg(feature = "lz4")]
            Self::Lz4(r) => r.read(buf),
            #[cfg(feature = "zstd")]
            Self::Zstd(r) => r.read(buf),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::record::internal::CompressionType;
    use std::io::{Read, Write};

    /// Use record batch magic v2 for tests — this is the only version the
    /// producer creates.
    const TEST_MESSAGE_VERSION: i8 = 2;

    fn round_trip(compression: &Compression, data: &[u8]) -> Vec<u8> {
        // Compress
        let mut compressed = Vec::new();
        let mut writer = compression.wrap_for_output(&mut compressed, TEST_MESSAGE_VERSION).unwrap();
        writer.write_all(data).unwrap();
        let compressed = writer.finish().unwrap().clone();

        // Decompress
        let mut decompressed = Vec::new();
        let mut reader = compression.wrap_for_input(compressed.as_slice(), TEST_MESSAGE_VERSION).unwrap();
        reader.read_to_end(&mut decompressed).unwrap();

        decompressed
    }

    #[test]
    fn test_none_round_trip() {
        let data = b"Hello, Kafka!";
        let result = round_trip(&Compression::none().build(), data);
        assert_eq!(result, data);
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn test_gzip_round_trip() {
        let data = b"Hello, Kafka! This is a test of gzip compression.";
        let result = round_trip(&Compression::gzip().build(), data);
        assert_eq!(result, data);
    }

    #[cfg(feature = "gzip")]
    #[test]
    fn test_gzip_with_level() {
        let data = b"Hello, Kafka! Testing gzip with specific level.";
        let compression = Compression::gzip().level(6).unwrap().build();
        let result = round_trip(&compression, data);
        assert_eq!(result, data);
    }

    #[test]
    fn test_gzip_invalid_level() {
        // Java throws IllegalArgumentException with this exact text; the message
        // is part of the contract, so assert it and not merely `is_err`.
        let err = Compression::gzip().level(10).unwrap_err();
        assert!(
            err.to_string().contains("gzip doesn't support given compression level: 10"),
            "unexpected message: {err}"
        );
        assert!(Compression::gzip().level(0).is_err());
    }

    #[test]
    fn test_gzip_default_level_valid() {
        assert!(Compression::gzip().level(-1).is_ok());
    }

    #[cfg(feature = "snappy")]
    #[test]
    fn test_snappy_round_trip() {
        let data = b"Hello, Kafka! This is a test of snappy compression.";
        let result = round_trip(&Compression::snappy().build(), data);
        assert_eq!(result, data);
    }

    #[cfg(feature = "snappy")]
    fn snappy_read(stream: &[u8]) -> Vec<u8> {
        let mut decompressed = Vec::new();
        Compression::snappy()
            .build()
            .wrap_for_input(stream, TEST_MESSAGE_VERSION)
            .unwrap()
            .read_to_end(&mut decompressed)
            .unwrap();
        decompressed
    }

    /// librdkafka writes a snappy batch as one raw block without the xerial
    /// framing; snappy-java reads it as such (`SnappyInputStream.readFully`).
    #[cfg(feature = "snappy")]
    #[test]
    fn test_snappy_raw_block_without_xerial_header() {
        let data = b"Hello, Kafka! A batch written by librdkafka, repeated: Hello, Kafka!".repeat(20);
        let raw = snap::raw::Encoder::new().compress_vec(&data).unwrap();
        assert!(raw.len() > XERIAL_HEADER.len());
        assert_eq!(data, snappy_read(&raw));
    }

    #[cfg(feature = "snappy")]
    #[test]
    fn test_snappy_raw_block_shorter_than_xerial_header() {
        let data = b"Hi";
        let raw = snap::raw::Encoder::new().compress_vec(data).unwrap();
        assert!(raw.len() < XERIAL_HEADER.len());
        assert_eq!(data.to_vec(), snappy_read(&raw));
    }

    /// snappy-java refuses an empty stream (`SnappyInputStream.readHeader`).
    #[cfg(feature = "snappy")]
    #[test]
    fn test_snappy_empty_input_is_refused() {
        let (err, max_allocation) = snappy_read_error(&[]);
        assert_eq!(io::ErrorKind::InvalidData, err.kind());
        assert_eq!("[EMPTY_INPUT] Cannot decompress empty stream", err.to_string());
        assert!(max_allocation < 1024, "allocated {max_allocation} bytes for an empty stream");
    }

    /// A xerial stream holding one block whose length field is `chunk_size`,
    /// followed by `block`.
    #[cfg(feature = "snappy")]
    fn xerial_stream(chunk_size: u32, block: &[u8]) -> Vec<u8> {
        let mut stream = XERIAL_HEADER.to_vec();
        stream.extend_from_slice(&chunk_size.to_be_bytes());
        stream.extend_from_slice(block);
        stream
    }

    /// Reads `stream` with the snappy reader, and returns the error it fails
    /// with and the largest allocation made while reading.
    #[cfg(feature = "snappy")]
    fn snappy_read_error(stream: &[u8]) -> (io::Error, usize) {
        let _guard = crate::AllocTrackingGuard::new();
        let mut reader = Compression::snappy()
            .build()
            .wrap_for_input(stream, TEST_MESSAGE_VERSION)
            .unwrap();
        let err = reader.read_to_end(&mut Vec::new()).expect_err("the block is refused");
        (err, crate::AllocTrackingGuard::max_allocation())
    }

    /// A block longer than snappy-java's `MAX_CHUNK_SIZE` is refused before
    /// anything is allocated for it (`SnappyInputStream.hasNextChunk`).
    #[cfg(feature = "snappy")]
    #[test]
    fn test_xerial_block_longer_than_max_chunk_size_is_refused() {
        let (err, max_allocation) = snappy_read_error(&xerial_stream(512 * 1024 * 1024 + 1, b"abc"));
        assert_eq!(io::ErrorKind::InvalidData, err.kind());
        assert_eq!(
            "[FAILED_TO_UNCOMPRESS] Received chunkSize 536,870,913 is greater than max configured chunk size \
             536,870,912",
            err.to_string()
        );
        assert!(max_allocation < 1024, "allocated {max_allocation} bytes for a refused block");
    }

    /// A length field with the high bit set, such as the 4 GiB a broker can
    /// claim, is negative to snappy-java, which reads it as a signed `int`. It
    /// is refused before anything is allocated for it.
    #[cfg(feature = "snappy")]
    #[test]
    fn test_xerial_block_with_negative_length_is_refused() {
        let (err, max_allocation) = snappy_read_error(&xerial_stream(0xFFFF_FFFF, b"abc"));
        assert_eq!(io::ErrorKind::InvalidData, err.kind());
        assert_eq!("[INVALID_CHUNK_SIZE] chunkSize is too big or negative : -1", err.to_string());
        assert!(max_allocation < 1024, "allocated {max_allocation} bytes for a refused block");
    }

    /// The limits sit where snappy-java's do: a length of exactly
    /// `MAX_CHUNK_SIZE` is accepted, and a longer one is refused up to 2 GiB,
    /// where lengths turn negative.
    #[cfg(feature = "snappy")]
    #[test]
    fn test_xerial_chunk_size_limits() {
        let chunk_size = |len: u32| checked_chunk_size(len.to_be_bytes()).map_err(|e| e.to_string());
        assert_eq!(Ok(0), chunk_size(0));
        assert_eq!(Ok(XERIAL_MAX_CHUNK_SIZE), chunk_size(512 * 1024 * 1024));
        assert_eq!(
            Err(
                "[FAILED_TO_UNCOMPRESS] Received chunkSize 2,147,483,647 is greater than max configured chunk size \
                 536,870,912"
                    .to_owned()
            ),
            chunk_size(0x7FFF_FFFF)
        );
        assert_eq!(
            Err("[INVALID_CHUNK_SIZE] chunkSize is too big or negative : -2147483648".to_owned()),
            chunk_size(0x8000_0000)
        );
    }

    #[cfg(feature = "lz4")]
    #[test]
    fn test_lz4_round_trip() {
        let data = b"Hello, Kafka! This is a test of lz4 compression.";
        let result = round_trip(&Compression::lz4().build(), data);
        assert_eq!(result, data);
    }

    #[test]
    fn test_lz4_invalid_level() {
        let err = Compression::lz4().level(18).unwrap_err();
        assert!(
            err.to_string().contains("lz4 doesn't support given compression level: 18"),
            "unexpected message: {err}"
        );
        assert!(Compression::lz4().level(0).is_err());
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_zstd_round_trip() {
        let data = b"Hello, Kafka! This is a test of zstd compression.";
        let result = round_trip(&Compression::zstd().build(), data);
        assert_eq!(result, data);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_zstd_with_level() {
        let data = b"Hello, Kafka! Testing zstd with specific level.";
        let compression = Compression::zstd().level(1).unwrap().build();
        let result = round_trip(&compression, data);
        assert_eq!(result, data);
    }

    #[test]
    fn test_zstd_invalid_level() {
        let err = Compression::zstd().level(23).unwrap_err();
        assert!(
            err.to_string().contains("zstd doesn't support given compression level: 23"),
            "unexpected message: {err}"
        );
    }

    #[test]
    fn test_compression_type() {
        assert_eq!(Compression::NONE.compression_type(), CompressionType::None);
        assert_eq!(Compression::gzip().build().compression_type(), CompressionType::Gzip);
        assert_eq!(Compression::snappy().build().compression_type(), CompressionType::Snappy);
        assert_eq!(Compression::lz4().build().compression_type(), CompressionType::Lz4);
        assert_eq!(Compression::zstd().build().compression_type(), CompressionType::Zstd);
    }

    #[test]
    fn test_of() {
        assert_eq!(Compression::of(CompressionType::None).build(), Compression::NONE);
        assert_eq!(Compression::of(CompressionType::Gzip).build(), Compression::gzip().build());
        assert_eq!(Compression::of(CompressionType::Snappy).build(), Compression::snappy().build());
        assert_eq!(Compression::of(CompressionType::Lz4).build(), Compression::lz4().build());
        assert_eq!(Compression::of(CompressionType::Zstd).build(), Compression::zstd().build());
    }

    /// Translates Java's `Compression.of(String)` overload.
    #[test]
    fn test_of_name() {
        assert_eq!(Compression::of_name("none").unwrap().build(), Compression::NONE);
        assert_eq!(Compression::of_name("gzip").unwrap().build(), Compression::gzip().build());
        assert_eq!(Compression::of_name("snappy").unwrap().build(), Compression::snappy().build());
        assert_eq!(Compression::of_name("lz4").unwrap().build(), Compression::lz4().build());
        assert_eq!(Compression::of_name("zstd").unwrap().build(), Compression::zstd().build());

        // Java's CompressionType.forName throws for an unknown name.
        assert!(Compression::of_name("bogus").is_err());
    }

    #[test]
    fn test_empty_data_round_trip() {
        let data = b"";
        for compression_type in CompressionType::values().iter().filter(|t| Compression::is_enabled(**t)) {
            let compression = Compression::of(*compression_type).build();
            let result = round_trip(&compression, data);
            assert_eq!(result, data, "Empty data round-trip failed for {:?}", compression_type);
        }
    }

    #[test]
    fn test_large_data_round_trip() {
        let data: Vec<u8> = (0..10000).map(|i| (i % 256) as u8).collect();
        for compression_type in CompressionType::values().iter().filter(|t| Compression::is_enabled(**t)) {
            let compression = Compression::of(*compression_type).build();
            let result = round_trip(&compression, &data);
            assert_eq!(result, data, "Large data round-trip failed for {:?}", compression_type);
        }
    }

    /// A compression type whose feature is off fails to compress and to
    /// decompress with an explicit error, naming the feature.
    #[test]
    fn test_disabled_compression_type_fails() {
        for compression_type in CompressionType::values().iter().filter(|t| !Compression::is_enabled(**t)) {
            let compression = Compression::of(*compression_type).build();
            let name = compression_type.name();
            let expected =
                format!("Compression type {name} is not available: the client was built without the `{name}` feature");
            assert_eq!(expected, Compression::disabled_message(*compression_type));

            let error = compression
                .wrap_for_output(Vec::new(), TEST_MESSAGE_VERSION)
                .err()
                .expect("compressing fails");
            assert_eq!(io::ErrorKind::Unsupported, error.kind());
            assert_eq!(expected, error.to_string());

            let error = compression
                .wrap_for_input(&b"x"[..], TEST_MESSAGE_VERSION)
                .err()
                .expect("decompressing fails");
            assert_eq!(io::ErrorKind::Unsupported, error.kind());
            assert_eq!(expected, error.to_string());
        }
    }

    /// Java's `decompressionOutputSize()`: 16 KiB for gzip and zstd
    /// (`GzipCompression#decompressionOutputSize`, `ZstdCompression#decompressionOutputSize`),
    /// 2 KiB for snappy and lz4 (`SnappyCompression#decompressionOutputSize`,
    /// `Lz4Compression#decompressionOutputSize`), and for no compression the interface
    /// default's error (`Compression#decompressionOutputSize`).
    #[test]
    fn test_decompression_output_size_matches_java() {
        assert_eq!(16 * 1024, Compression::gzip().build().decompression_output_size().unwrap());
        assert_eq!(16 * 1024, Compression::zstd().build().decompression_output_size().unwrap());
        assert_eq!(2 * 1024, Compression::snappy().build().decompression_output_size().unwrap());
        assert_eq!(2 * 1024, Compression::lz4().build().decompression_output_size().unwrap());
        let error = Compression::NONE.decompression_output_size().unwrap_err();
        assert!(error.is_local_unsupported_operation_error(), "{error:?}");
        assert_eq!(
            "Size of decompression buffer is not defined for this compression type=none",
            error.message()
        );
    }

    /// gzip and zstd decompress the bytes [`Compression::wrap_for_input`] is
    /// given where they are, through its [`BufRead`]: their [`Read`] forms
    /// would first copy them through an input buffer of their own, 32 KiB for
    /// gzip and 128 KiB for zstd.
    #[cfg(all(feature = "gzip", feature = "zstd"))]
    #[test]
    fn test_gzip_and_zstd_read_their_input_in_place() {
        // `data` compressed with `compression`.
        fn compress(compression: &Compression, data: &[u8]) -> Vec<u8> {
            let mut compressed = Vec::new();
            let mut writer = compression.wrap_for_output(&mut compressed, TEST_MESSAGE_VERSION).unwrap();
            writer.write_all(data).unwrap();
            writer.finish().unwrap();
            compressed
        }
        // The bytes the reader `open` returns holds once it has read a byte.
        fn held<R: Read>(open: impl FnOnce() -> R) -> isize {
            let _guard = crate::AllocTrackingGuard::new();
            let mut reader = open();
            reader.read_exact(&mut [0u8; 1]).unwrap();
            crate::AllocTrackingGuard::net_bytes()
        }
        let data = vec![7u8; 64 * 1024];

        let gzip = Compression::gzip().build();
        let input = compress(&gzip, &data);
        let in_place = held(|| gzip.wrap_for_input(input.as_slice(), TEST_MESSAGE_VERSION).unwrap());
        let copied = held(|| flate2::read::GzDecoder::new(input.as_slice()));
        assert!(
            copied - in_place >= 32 * 1024,
            "gzip: {in_place} bytes held reading in place, {copied} through its Read form"
        );

        let zstd = Compression::zstd().build();
        let input = compress(&zstd, &data);
        let in_place = held(|| zstd.wrap_for_input(input.as_slice(), TEST_MESSAGE_VERSION).unwrap());
        let copied = held(|| zstd::Decoder::new(input.as_slice()).unwrap());
        assert!(
            copied - in_place >= 128 * 1024,
            "zstd: {in_place} bytes held reading in place, {copied} through its Read form"
        );
    }
}
