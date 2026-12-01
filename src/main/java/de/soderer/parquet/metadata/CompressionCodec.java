package de.soderer.parquet.metadata;

/**
 * Compression codecs of Parquet pages (Thrift enum "CompressionCodec").
 *
 * <p>
 * Values are kept as int, so unknown values of newer writers can be read and reported instead of failing on the metadata.
 * </p>
 */
public final class CompressionCodec {
	/** No compression. */
	public static final int UNCOMPRESSED = 0;
	/** Snappy. */
	public static final int SNAPPY = 1;
	/** GZIP. */
	public static final int GZIP = 2;
	/** LZO. */
	public static final int LZO = 3;
	/** Brotli. */
	public static final int BROTLI = 4;
	/** Deprecated Hadoop LZ4 framing. */
	public static final int LZ4 = 5;
	/** Zstandard. */
	public static final int ZSTD = 6;
	/** LZ4 block format. */
	public static final int LZ4_RAW = 7;

	private CompressionCodec() {
		// Constants only
	}

	/**
	 * Returns the name of a value.
	 *
	 * @param value the value
	 * @return the name, or "UNKNOWN(value)" for unknown values
	 */
	public static String getName(final int value) {
		switch (value) {
			case UNCOMPRESSED:
				return "UNCOMPRESSED";
			case SNAPPY:
				return "SNAPPY";
			case GZIP:
				return "GZIP";
			case LZO:
				return "LZO";
			case BROTLI:
				return "BROTLI";
			case LZ4:
				return "LZ4";
			case ZSTD:
				return "ZSTD";
			case LZ4_RAW:
				return "LZ4_RAW";
			default:
				return "UNKNOWN(" + value + ")";
		}
	}
}
