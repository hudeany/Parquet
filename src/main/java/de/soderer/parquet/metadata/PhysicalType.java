package de.soderer.parquet.metadata;

/**
 * Physical types of Parquet columns (Thrift enum "Type").
 *
 * <p>
 * Values are kept as int, so unknown values of newer writers can be read and reported instead of failing on the metadata.
 * </p>
 */
public final class PhysicalType {
	/** Boolean, bit packed. */
	public static final int BOOLEAN = 0;
	/** 32 bit signed integer. */
	public static final int INT32 = 1;
	/** 64 bit signed integer. */
	public static final int INT64 = 2;
	/** 96 bit integer, deprecated, used for legacy timestamps. */
	public static final int INT96 = 3;
	/** IEEE 32 bit floating point. */
	public static final int FLOAT = 4;
	/** IEEE 64 bit floating point. */
	public static final int DOUBLE = 5;
	/** Byte array of variable length. */
	public static final int BYTE_ARRAY = 6;
	/** Byte array of fixed length. */
	public static final int FIXED_LEN_BYTE_ARRAY = 7;

	private PhysicalType() {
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
			case BOOLEAN:
				return "BOOLEAN";
			case INT32:
				return "INT32";
			case INT64:
				return "INT64";
			case INT96:
				return "INT96";
			case FLOAT:
				return "FLOAT";
			case DOUBLE:
				return "DOUBLE";
			case BYTE_ARRAY:
				return "BYTE_ARRAY";
			case FIXED_LEN_BYTE_ARRAY:
				return "FIXED_LEN_BYTE_ARRAY";
			default:
				return "UNKNOWN(" + value + ")";
		}
	}
}
