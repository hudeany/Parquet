package de.soderer.parquet;

import de.soderer.parquet.metadata.CompressionCodec;

/**
 * Compression of the pages of a Parquet file. All compressions are implemented in pure Java.
 *
 * <p>
 * Additionally, the reader supports the deprecated codec LZ4 (Hadoop framing). BROTLI and LZO are not supported.
 * </p>
 */
public enum ParquetCompression {
	/** No compression. */
	UNCOMPRESSED(CompressionCodec.UNCOMPRESSED),
	/** Snappy, fast with moderate compression, the default of most Parquet writers. */
	SNAPPY(CompressionCodec.SNAPPY),
	/** GZIP (deflate with gzip header), good compression but slow. */
	GZIP(CompressionCodec.GZIP),
	/** Zstandard, good compression and fast, the default of Polars. */
	ZSTD(CompressionCodec.ZSTD),
	/** LZ4 block format, very fast with moderate compression. */
	LZ4_RAW(CompressionCodec.LZ4_RAW);

	private final int codec;

	ParquetCompression(final int codec) {
		this.codec = codec;
	}

	/**
	 * Returns the codec id used in the file metadata.
	 *
	 * @return the codec id (see {@link CompressionCodec})
	 */
	public int getCodec() {
		return codec;
	}
}
