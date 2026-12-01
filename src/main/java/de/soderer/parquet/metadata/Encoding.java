package de.soderer.parquet.metadata;

/**
 * Encodings of Parquet data (Thrift enum "Encoding").
 *
 * <p>
 * Values are kept as int, so unknown values of newer writers can be read and reported instead of failing on the metadata.
 * </p>
 */
public final class Encoding {
	/** Plain encoding. */
	public static final int PLAIN = 0;
	/** Deprecated dictionary encoding (data pages of format version 1). */
	public static final int PLAIN_DICTIONARY = 2;
	/** Run length / bit packing hybrid encoding. */
	public static final int RLE = 3;
	/** Deprecated bit packed encoding. */
	public static final int BIT_PACKED = 4;
	/** Delta encoding for integers. */
	public static final int DELTA_BINARY_PACKED = 5;
	/** Delta encoding of the lengths of byte arrays. */
	public static final int DELTA_LENGTH_BYTE_ARRAY = 6;
	/** Incremental (prefix) encoding of byte arrays. */
	public static final int DELTA_BYTE_ARRAY = 7;
	/** Dictionary encoding. */
	public static final int RLE_DICTIONARY = 8;
	/** Byte stream split encoding for fixed size types. */
	public static final int BYTE_STREAM_SPLIT = 9;

	private Encoding() {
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
			case PLAIN:
				return "PLAIN";
			case PLAIN_DICTIONARY:
				return "PLAIN_DICTIONARY";
			case RLE:
				return "RLE";
			case BIT_PACKED:
				return "BIT_PACKED";
			case DELTA_BINARY_PACKED:
				return "DELTA_BINARY_PACKED";
			case DELTA_LENGTH_BYTE_ARRAY:
				return "DELTA_LENGTH_BYTE_ARRAY";
			case DELTA_BYTE_ARRAY:
				return "DELTA_BYTE_ARRAY";
			case RLE_DICTIONARY:
				return "RLE_DICTIONARY";
			case BYTE_STREAM_SPLIT:
				return "BYTE_STREAM_SPLIT";
			default:
				return "UNKNOWN(" + value + ")";
		}
	}
}
