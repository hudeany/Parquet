package de.soderer.parquet.compression;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import de.soderer.parquet.metadata.CompressionCodec;

/**
 * Compression and decompression of page data with the codecs supported by this library.
 */
public final class CompressionUtilities {
	private CompressionUtilities() {
		// Static methods only
	}

	/**
	 * Returns whether data can be compressed with a codec.
	 *
	 * @param codec the compression codec (see {@link CompressionCodec})
	 * @return true if {@link #compress(int, byte[])} supports the codec
	 */
	public static boolean isCompressionSupported(final int codec) {
		return codec == CompressionCodec.UNCOMPRESSED || codec == CompressionCodec.SNAPPY || codec == CompressionCodec.GZIP || codec == CompressionCodec.ZSTD || codec == CompressionCodec.LZ4_RAW;
	}

	/**
	 * Returns whether data can be decompressed with a codec.
	 *
	 * @param codec the compression codec (see {@link CompressionCodec})
	 * @return true if {@link #decompress(int, byte[], int, int, int)} supports the codec
	 */
	public static boolean isDecompressionSupported(final int codec) {
		return codec == CompressionCodec.UNCOMPRESSED || codec == CompressionCodec.SNAPPY || codec == CompressionCodec.GZIP || codec == CompressionCodec.ZSTD || codec == CompressionCodec.LZ4_RAW || codec == CompressionCodec.LZ4;
	}

	/**
	 * Compresses page data.
	 *
	 * @param codec the compression codec (see {@link CompressionCodec})
	 * @param data the uncompressed data
	 * @return the compressed data (the same array for UNCOMPRESSED)
	 * @throws IOException if the codec is not supported for writing or compression fails
	 */
	public static byte[] compress(final int codec, final byte[] data) throws IOException {
		switch (codec) {
			case CompressionCodec.UNCOMPRESSED:
				return data;
			case CompressionCodec.SNAPPY:
				return Snappy.compress(data);
			case CompressionCodec.ZSTD:
				return ZstdCompressor.compress(data);
			case CompressionCodec.LZ4_RAW:
				return Lz4.compress(data);
			case CompressionCodec.GZIP:
				final ByteArrayOutputStream output = new ByteArrayOutputStream(Math.max(64, data.length / 2));
				try (GZIPOutputStream gzipOutputStream = new GZIPOutputStream(output)) {
					gzipOutputStream.write(data);
				}
				return output.toByteArray();
			default:
				throw new IOException("Compression codec " + CompressionCodec.getName(codec) + " is not supported for writing");
		}
	}

	/**
	 * Decompresses page data.
	 *
	 * @param codec the compression codec (see {@link CompressionCodec})
	 * @param data the compressed data
	 * @param offset start of the compressed data
	 * @param length length of the compressed data
	 * @param uncompressedLength the expected uncompressed length (from the page header)
	 * @return the uncompressed data with exactly the expected length
	 * @throws IOException if the codec is not supported, the data is invalid or its length does not match
	 */
	public static byte[] decompress(final int codec, final byte[] data, final int offset, final int length, final int uncompressedLength) throws IOException {
		if (offset < 0 || length < 0 || offset > data.length || length > data.length - offset) {
			throw new IOException("Invalid offset or length of compressed data");
		} else if (uncompressedLength < 0) {
			throw new IOException("Invalid uncompressed length: " + uncompressedLength);
		}

		switch (codec) {
			case CompressionCodec.UNCOMPRESSED:
				if (length != uncompressedLength) {
					throw new IOException("Uncompressed data length " + length + " does not match the expected length " + uncompressedLength);
				}
				return java.util.Arrays.copyOfRange(data, offset, offset + length);
			case CompressionCodec.SNAPPY:
				return Snappy.decompress(data, offset, length, uncompressedLength);
			case CompressionCodec.ZSTD:
				return ZstdDecompressor.decompress(data, offset, length, uncompressedLength);
			case CompressionCodec.LZ4_RAW:
				return Lz4.decompressBlock(data, offset, length, uncompressedLength);
			case CompressionCodec.LZ4:
				return Lz4.decompressHadoop(data, offset, length, uncompressedLength);
			case CompressionCodec.GZIP:
				try (GZIPInputStream gzipInputStream = new GZIPInputStream(new ByteArrayInputStream(data, offset, length))) {
					final byte[] result = gzipInputStream.readNBytes(uncompressedLength);
					if (result.length != uncompressedLength || gzipInputStream.read() != -1) {
						throw new IOException("GZIP data does not match the expected length " + uncompressedLength);
					}
					return result;
				}
			default:
				throw new IOException("Compression codec " + CompressionCodec.getName(codec) + " is not supported");
		}
	}
}
