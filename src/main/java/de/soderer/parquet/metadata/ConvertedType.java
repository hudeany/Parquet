package de.soderer.parquet.metadata;

/**
 * Legacy logical types of Parquet columns (Thrift enum "ConvertedType"), superseded by {@link LogicalType} but still written for compatibility.
 *
 * <p>
 * Values are kept as int, so unknown values of newer writers can be read and reported instead of failing on the metadata.
 * </p>
 */
public final class ConvertedType {
	/** UTF-8 string. */
	public static final int UTF8 = 0;
	/** Map. */
	public static final int MAP = 1;
	/** Map key value. */
	public static final int MAP_KEY_VALUE = 2;
	/** List. */
	public static final int LIST = 3;
	/** Enum. */
	public static final int ENUM = 4;
	/** Decimal. */
	public static final int DECIMAL = 5;
	/** Date. */
	public static final int DATE = 6;
	/** Time in milliseconds. */
	public static final int TIME_MILLIS = 7;
	/** Time in microseconds. */
	public static final int TIME_MICROS = 8;
	/** UTC timestamp in milliseconds. */
	public static final int TIMESTAMP_MILLIS = 9;
	/** UTC timestamp in microseconds. */
	public static final int TIMESTAMP_MICROS = 10;
	/** Unsigned 8 bit integer. */
	public static final int UINT_8 = 11;
	/** Unsigned 16 bit integer. */
	public static final int UINT_16 = 12;
	/** Unsigned 32 bit integer. */
	public static final int UINT_32 = 13;
	/** Unsigned 64 bit integer. */
	public static final int UINT_64 = 14;
	/** Signed 8 bit integer. */
	public static final int INT_8 = 15;
	/** Signed 16 bit integer. */
	public static final int INT_16 = 16;
	/** Signed 32 bit integer. */
	public static final int INT_32 = 17;
	/** Signed 64 bit integer. */
	public static final int INT_64 = 18;
	/** JSON. */
	public static final int JSON = 19;
	/** BSON. */
	public static final int BSON = 20;
	/** Interval. */
	public static final int INTERVAL = 21;

	private ConvertedType() {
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
			case UTF8:
				return "UTF8";
			case MAP:
				return "MAP";
			case MAP_KEY_VALUE:
				return "MAP_KEY_VALUE";
			case LIST:
				return "LIST";
			case ENUM:
				return "ENUM";
			case DECIMAL:
				return "DECIMAL";
			case DATE:
				return "DATE";
			case TIME_MILLIS:
				return "TIME_MILLIS";
			case TIME_MICROS:
				return "TIME_MICROS";
			case TIMESTAMP_MILLIS:
				return "TIMESTAMP_MILLIS";
			case TIMESTAMP_MICROS:
				return "TIMESTAMP_MICROS";
			case UINT_8:
				return "UINT_8";
			case UINT_16:
				return "UINT_16";
			case UINT_32:
				return "UINT_32";
			case UINT_64:
				return "UINT_64";
			case INT_8:
				return "INT_8";
			case INT_16:
				return "INT_16";
			case INT_32:
				return "INT_32";
			case INT_64:
				return "INT_64";
			case JSON:
				return "JSON";
			case BSON:
				return "BSON";
			case INTERVAL:
				return "INTERVAL";
			default:
				return "UNKNOWN(" + value + ")";
		}
	}
}
