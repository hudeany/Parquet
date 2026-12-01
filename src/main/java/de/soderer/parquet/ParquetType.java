package de.soderer.parquet;

import java.math.BigInteger;
import java.util.Objects;

import de.soderer.parquet.metadata.ConvertedType;
import de.soderer.parquet.metadata.LogicalType;
import de.soderer.parquet.metadata.PhysicalType;
import de.soderer.parquet.metadata.SchemaElement;

/**
 * Type of a Parquet column: a combination of physical type and logical type.
 *
 * <p>
 * Use the constants, or {@link #decimal(int, int)} for decimals. Types read from files of other writers may use
 * other physical types for the same kind (e.g. a DECIMAL stored as BYTE_ARRAY or an unsigned integer), they are
 * written with the standard physical type of their kind.
 * </p>
 */
public final class ParquetType {
	/**
	 * Kinds of column types, each with a fixed Java type for its values.
	 */
	public enum Kind {
		/** Boolean. Java type: Boolean. */
		@SuppressWarnings("hiding")
		BOOLEAN,
		/** 32 bit signed integer. Java type: Integer. */
		@SuppressWarnings("hiding")
		INT32,
		/** 64 bit signed integer. Java type: Long. */
		@SuppressWarnings("hiding")
		INT64,
		/** 32 bit floating point. Java type: Float. */
		@SuppressWarnings("hiding")
		FLOAT,
		/** 64 bit floating point. Java type: Double. */
		@SuppressWarnings("hiding")
		DOUBLE,
		/** Decimal with precision and scale. Java type: BigDecimal. */
		DECIMAL,
		/** UTF-8 string. Java type: String. */
		@SuppressWarnings("hiding")
		STRING,
		/** Binary data. Java type: byte[]. */
		@SuppressWarnings("hiding")
		BINARY,
		/** Date without time. Java type: LocalDate. */
		@SuppressWarnings("hiding")
		DATE,
		/** Time of day in milliseconds. Java type: LocalTime. */
		@SuppressWarnings("hiding")
		TIME_MILLIS,
		/** Time of day in microseconds. Java type: LocalTime. */
		@SuppressWarnings("hiding")
		TIME_MICROS,
		/** Time of day in nanoseconds. Java type: LocalTime. */
		@SuppressWarnings("hiding")
		TIME_NANOS,
		/** Local date and time (not adjusted to UTC) in milliseconds. Java type: LocalDateTime. */
		@SuppressWarnings("hiding")
		TIMESTAMP_MILLIS,
		/** Local date and time (not adjusted to UTC) in microseconds. Java type: LocalDateTime. */
		@SuppressWarnings("hiding")
		TIMESTAMP_MICROS,
		/** Local date and time (not adjusted to UTC) in nanoseconds. Java type: LocalDateTime. */
		@SuppressWarnings("hiding")
		TIMESTAMP_NANOS,
		/** Instant in time (adjusted to UTC) in milliseconds. Java type: Instant. */
		@SuppressWarnings("hiding")
		TIMESTAMP_MILLIS_UTC,
		/** Instant in time (adjusted to UTC) in microseconds. Java type: Instant. */
		@SuppressWarnings("hiding")
		TIMESTAMP_MICROS_UTC,
		/** Instant in time (adjusted to UTC) in nanoseconds. Java type: Instant. */
		@SuppressWarnings("hiding")
		TIMESTAMP_NANOS_UTC,
		/** UUID. Java type: UUID. */
		@SuppressWarnings("hiding")
		UUID
	}

	/** Boolean. Java type: Boolean. */
	public static final ParquetType BOOLEAN = new ParquetType(Kind.BOOLEAN, PhysicalType.BOOLEAN, null, null, null);
	/** 32 bit signed integer. Java type: Integer. */
	public static final ParquetType INT32 = new ParquetType(Kind.INT32, PhysicalType.INT32, null, null, null);
	/** 64 bit signed integer. Java type: Long. */
	public static final ParquetType INT64 = new ParquetType(Kind.INT64, PhysicalType.INT64, null, null, null);
	/** 32 bit floating point. Java type: Float. */
	public static final ParquetType FLOAT = new ParquetType(Kind.FLOAT, PhysicalType.FLOAT, null, null, null);
	/** 64 bit floating point. Java type: Double. */
	public static final ParquetType DOUBLE = new ParquetType(Kind.DOUBLE, PhysicalType.DOUBLE, null, null, null);
	/** UTF-8 string. Java type: String. */
	public static final ParquetType STRING = new ParquetType(Kind.STRING, PhysicalType.BYTE_ARRAY, null, LogicalType.of(LogicalType.STRING), ConvertedType.UTF8);
	/** Binary data. Java type: byte[]. */
	public static final ParquetType BINARY = new ParquetType(Kind.BINARY, PhysicalType.BYTE_ARRAY, null, null, null);
	/** Date as days since 1970-01-01. Java type: LocalDate. */
	public static final ParquetType DATE = new ParquetType(Kind.DATE, PhysicalType.INT32, null, LogicalType.of(LogicalType.DATE), ConvertedType.DATE);
	/** Time of day in milliseconds. Java type: LocalTime. */
	public static final ParquetType TIME_MILLIS = new ParquetType(Kind.TIME_MILLIS, PhysicalType.INT32, null, LogicalType.time(false, LogicalType.UNIT_MILLIS), ConvertedType.TIME_MILLIS);
	/** Time of day in microseconds. Java type: LocalTime. */
	public static final ParquetType TIME_MICROS = new ParquetType(Kind.TIME_MICROS, PhysicalType.INT64, null, LogicalType.time(false, LogicalType.UNIT_MICROS), ConvertedType.TIME_MICROS);
	/** Time of day in nanoseconds. Java type: LocalTime. */
	public static final ParquetType TIME_NANOS = new ParquetType(Kind.TIME_NANOS, PhysicalType.INT64, null, LogicalType.time(false, LogicalType.UNIT_NANOS), null);
	/** Local date and time in milliseconds. Java type: LocalDateTime. */
	public static final ParquetType TIMESTAMP_MILLIS = new ParquetType(Kind.TIMESTAMP_MILLIS, PhysicalType.INT64, null, LogicalType.timestamp(false, LogicalType.UNIT_MILLIS), ConvertedType.TIMESTAMP_MILLIS);
	/** Local date and time in microseconds. Java type: LocalDateTime. */
	public static final ParquetType TIMESTAMP_MICROS = new ParquetType(Kind.TIMESTAMP_MICROS, PhysicalType.INT64, null, LogicalType.timestamp(false, LogicalType.UNIT_MICROS), ConvertedType.TIMESTAMP_MICROS);
	/** Local date and time in nanoseconds (range 1677 to 2262). Java type: LocalDateTime. */
	public static final ParquetType TIMESTAMP_NANOS = new ParquetType(Kind.TIMESTAMP_NANOS, PhysicalType.INT64, null, LogicalType.timestamp(false, LogicalType.UNIT_NANOS), null);
	/** Instant in time in milliseconds. Java type: Instant. */
	public static final ParquetType TIMESTAMP_MILLIS_UTC = new ParquetType(Kind.TIMESTAMP_MILLIS_UTC, PhysicalType.INT64, null, LogicalType.timestamp(true, LogicalType.UNIT_MILLIS), ConvertedType.TIMESTAMP_MILLIS);
	/** Instant in time in microseconds. Java type: Instant. */
	public static final ParquetType TIMESTAMP_MICROS_UTC = new ParquetType(Kind.TIMESTAMP_MICROS_UTC, PhysicalType.INT64, null, LogicalType.timestamp(true, LogicalType.UNIT_MICROS), ConvertedType.TIMESTAMP_MICROS);
	/** Instant in time in nanoseconds (range 1677 to 2262). Java type: Instant. */
	public static final ParquetType TIMESTAMP_NANOS_UTC = new ParquetType(Kind.TIMESTAMP_NANOS_UTC, PhysicalType.INT64, null, LogicalType.timestamp(true, LogicalType.UNIT_NANOS), null);
	/** UUID as 16 byte fixed length byte array. Java type: UUID. */
	public static final ParquetType UUID = new ParquetType(Kind.UUID, PhysicalType.FIXED_LEN_BYTE_ARRAY, 16, LogicalType.of(LogicalType.UUID), null);

	private final Kind kind;
	private final int physicalType;
	private final Integer typeLength;
	private final LogicalType logicalType;
	private final Integer convertedType;
	private final int precision;
	private final int scale;
	private final boolean unsigned;

	private ParquetType(final Kind kind, final int physicalType, final Integer typeLength, final LogicalType logicalType, final Integer convertedType) {
		this(kind, physicalType, typeLength, logicalType, convertedType, 0, 0, false);
	}

	private ParquetType(final Kind kind, final int physicalType, final Integer typeLength, final LogicalType logicalType, final Integer convertedType, final int precision, final int scale, final boolean unsigned) {
		this.kind = kind;
		this.physicalType = physicalType;
		this.typeLength = typeLength;
		this.logicalType = logicalType;
		this.convertedType = convertedType;
		this.precision = precision;
		this.scale = scale;
		this.unsigned = unsigned;
	}

	/**
	 * Creates a decimal type. Java type: BigDecimal.
	 *
	 * <p>
	 * Stored as INT32 for a precision up to 9, as INT64 up to 18 and as FIXED_LEN_BYTE_ARRAY above.
	 * </p>
	 *
	 * @param precision the total number of digits (at least 1)
	 * @param scale the number of digits after the decimal point (0 to precision)
	 * @return the decimal type
	 */
	public static ParquetType decimal(final int precision, final int scale) {
		if (precision < 1) {
			throw new IllegalArgumentException("Invalid decimal precision: " + precision);
		} else if (scale < 0 || scale > precision) {
			throw new IllegalArgumentException("Invalid decimal scale: " + scale + " (precision: " + precision + ")");
		}

		final LogicalType logicalType = LogicalType.decimal(precision, scale);
		if (precision <= 9) {
			return new ParquetType(Kind.DECIMAL, PhysicalType.INT32, null, logicalType, ConvertedType.DECIMAL, precision, scale, false);
		} else if (precision <= 18) {
			return new ParquetType(Kind.DECIMAL, PhysicalType.INT64, null, logicalType, ConvertedType.DECIMAL, precision, scale, false);
		} else {
			return new ParquetType(Kind.DECIMAL, PhysicalType.FIXED_LEN_BYTE_ARRAY, getDecimalByteLength(precision), logicalType, ConvertedType.DECIMAL, precision, scale, false);
		}
	}

	/**
	 * Returns the minimum number of bytes of a signed two's complement value with the given number of decimal digits.
	 */
	private static int getDecimalByteLength(final int precision) {
		final int bits = BigInteger.TEN.pow(precision).subtract(BigInteger.ONE).bitLength() + 1;
		return (bits + 7) / 8;
	}

	/**
	 * Determines the type of a leaf column of a file, preferring the logical type over the legacy converted type.
	 * Unknown or invalid logical types fall back to the physical type.
	 *
	 * @param schemaElement the schema element of the leaf column
	 * @return the type
	 * @throws IllegalArgumentException if the physical type is unknown
	 */
	static ParquetType fromSchemaElement(final SchemaElement schemaElement) {
		final int physical = schemaElement.type;
		final Integer length = schemaElement.typeLength;

		ParquetType type = null;
		final LogicalType logical = schemaElement.logicalType;
		if (logical != null) {
			type = fromLogicalType(logical, physical, length);
		} else if (schemaElement.convertedType != null) {
			type = fromConvertedType(schemaElement, physical, length);
		}

		if (type == null) {
			switch (physical) {
				case PhysicalType.BOOLEAN:
					type = BOOLEAN;
					break;
				case PhysicalType.INT32:
					type = INT32;
					break;
				case PhysicalType.INT64:
					type = INT64;
					break;
				case PhysicalType.INT96:
					// Legacy timestamp of Impala and Spark: nanoseconds of the day and julian day
					type = new ParquetType(Kind.TIMESTAMP_NANOS, PhysicalType.INT96, null, null, null);
					break;
				case PhysicalType.FLOAT:
					type = FLOAT;
					break;
				case PhysicalType.DOUBLE:
					type = DOUBLE;
					break;
				case PhysicalType.BYTE_ARRAY:
					type = BINARY;
					break;
				case PhysicalType.FIXED_LEN_BYTE_ARRAY:
					type = new ParquetType(Kind.BINARY, PhysicalType.FIXED_LEN_BYTE_ARRAY, length, null, null);
					break;
				default:
					throw new IllegalArgumentException("Unknown physical type: " + PhysicalType.getName(physical));
			}
		}
		return type;
	}

	private static ParquetType fromLogicalType(final LogicalType logical, final int physical, final Integer length) {
		switch (logical.kind) {
			case LogicalType.STRING:
			case LogicalType.ENUM:
			case LogicalType.JSON:
				return physical == PhysicalType.BYTE_ARRAY ? STRING : null;
			case LogicalType.DECIMAL:
				return createDecimal(logical.precision, logical.scale, physical, length);
			case LogicalType.DATE:
				return physical == PhysicalType.INT32 ? DATE : null;
			case LogicalType.TIME:
				if (logical.unit == LogicalType.UNIT_MILLIS && physical == PhysicalType.INT32) {
					return TIME_MILLIS;
				} else if (logical.unit == LogicalType.UNIT_MICROS && physical == PhysicalType.INT64) {
					return TIME_MICROS;
				} else if (logical.unit == LogicalType.UNIT_NANOS && physical == PhysicalType.INT64) {
					return TIME_NANOS;
				} else {
					return null;
				}
			case LogicalType.TIMESTAMP:
				if (physical != PhysicalType.INT64) {
					return null;
				} else if (logical.unit == LogicalType.UNIT_MILLIS) {
					return logical.adjustedToUtc ? TIMESTAMP_MILLIS_UTC : TIMESTAMP_MILLIS;
				} else if (logical.unit == LogicalType.UNIT_MICROS) {
					return logical.adjustedToUtc ? TIMESTAMP_MICROS_UTC : TIMESTAMP_MICROS;
				} else if (logical.unit == LogicalType.UNIT_NANOS) {
					return logical.adjustedToUtc ? TIMESTAMP_NANOS_UTC : TIMESTAMP_NANOS;
				} else {
					return null;
				}
			case LogicalType.INTEGER:
				return createInteger(logical.bitWidth, logical.signed, physical);
			case LogicalType.UUID:
				return physical == PhysicalType.FIXED_LEN_BYTE_ARRAY && length != null && length == 16 ? UUID : null;
			case LogicalType.FLOAT16:
				return physical == PhysicalType.FIXED_LEN_BYTE_ARRAY && length != null && length == 2 ? new ParquetType(Kind.FLOAT, PhysicalType.FIXED_LEN_BYTE_ARRAY, 2, null, null) : null;
			default:
				// BSON, UNKNOWN (always null) and logical types of newer versions are read by their physical type
				return null;
		}
	}

	private static ParquetType fromConvertedType(final SchemaElement schemaElement, final int physical, final Integer length) {
		switch (schemaElement.convertedType) {
			case ConvertedType.UTF8:
			case ConvertedType.ENUM:
			case ConvertedType.JSON:
				return physical == PhysicalType.BYTE_ARRAY ? STRING : null;
			case ConvertedType.DECIMAL:
				return createDecimal(schemaElement.precision == null ? 0 : schemaElement.precision, schemaElement.scale == null ? 0 : schemaElement.scale, physical, length);
			case ConvertedType.DATE:
				return physical == PhysicalType.INT32 ? DATE : null;
			case ConvertedType.TIME_MILLIS:
				return physical == PhysicalType.INT32 ? TIME_MILLIS : null;
			case ConvertedType.TIME_MICROS:
				return physical == PhysicalType.INT64 ? TIME_MICROS : null;
			case ConvertedType.TIMESTAMP_MILLIS:
				// Legacy timestamps are adjusted to UTC
				return physical == PhysicalType.INT64 ? TIMESTAMP_MILLIS_UTC : null;
			case ConvertedType.TIMESTAMP_MICROS:
				return physical == PhysicalType.INT64 ? TIMESTAMP_MICROS_UTC : null;
			case ConvertedType.INT_8:
				return createInteger(8, true, physical);
			case ConvertedType.INT_16:
				return createInteger(16, true, physical);
			case ConvertedType.INT_32:
				return createInteger(32, true, physical);
			case ConvertedType.INT_64:
				return createInteger(64, true, physical);
			case ConvertedType.UINT_8:
				return createInteger(8, false, physical);
			case ConvertedType.UINT_16:
				return createInteger(16, false, physical);
			case ConvertedType.UINT_32:
				return createInteger(32, false, physical);
			case ConvertedType.UINT_64:
				return createInteger(64, false, physical);
			default:
				return null;
		}
	}

	private static ParquetType createDecimal(final int precision, final int scale, final int physical, final Integer length) {
		if (precision < 1 || scale < 0 || scale > precision) {
			return null;
		} else if (physical == PhysicalType.INT32 || physical == PhysicalType.INT64 || physical == PhysicalType.BYTE_ARRAY || physical == PhysicalType.FIXED_LEN_BYTE_ARRAY) {
			return new ParquetType(Kind.DECIMAL, physical, physical == PhysicalType.FIXED_LEN_BYTE_ARRAY ? length : null, LogicalType.decimal(precision, scale), ConvertedType.DECIMAL, precision, scale, false);
		} else {
			return null;
		}
	}

	private static ParquetType createInteger(final int bitWidth, final boolean signed, final int physical) {
		if (physical == PhysicalType.INT32 && bitWidth <= 32) {
			if (signed || bitWidth < 32) {
				return INT32;
			} else {
				// Unsigned 32 bit values need a long
				return new ParquetType(Kind.INT64, PhysicalType.INT32, null, null, null, 0, 0, true);
			}
		} else if (physical == PhysicalType.INT64) {
			if (signed) {
				return INT64;
			} else {
				// Unsigned 64 bit values need a BigDecimal
				return new ParquetType(Kind.DECIMAL, PhysicalType.INT64, null, null, null, 20, 0, true);
			}
		} else {
			return null;
		}
	}

	/**
	 * Returns the type with the standard physical type of its kind, which is used for writing.
	 *
	 * @return the standard type of the kind
	 */
	ParquetType toWritableType() {
		switch (kind) {
			case BOOLEAN:
				return BOOLEAN;
			case INT32:
				return INT32;
			case INT64:
				return INT64;
			case FLOAT:
				return FLOAT;
			case DOUBLE:
				return DOUBLE;
			case DECIMAL:
				return decimal(precision, scale);
			case STRING:
				return STRING;
			case BINARY:
				if (physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY) {
					return this;
				}
				return BINARY;
			case DATE:
				return DATE;
			case TIME_MILLIS:
				return TIME_MILLIS;
			case TIME_MICROS:
				return TIME_MICROS;
			case TIME_NANOS:
				return TIME_NANOS;
			case TIMESTAMP_MILLIS:
				return TIMESTAMP_MILLIS;
			case TIMESTAMP_MICROS:
				return TIMESTAMP_MICROS;
			case TIMESTAMP_NANOS:
				return TIMESTAMP_NANOS;
			case TIMESTAMP_MILLIS_UTC:
				return TIMESTAMP_MILLIS_UTC;
			case TIMESTAMP_MICROS_UTC:
				return TIMESTAMP_MICROS_UTC;
			case TIMESTAMP_NANOS_UTC:
				return TIMESTAMP_NANOS_UTC;
			case UUID:
				return UUID;
			default:
				throw new IllegalArgumentException("Unsupported type: " + kind);
		}
	}

	/**
	 * Returns the kind of this type.
	 *
	 * @return the kind
	 */
	public Kind getKind() {
		return kind;
	}

	/**
	 * Returns the precision of a decimal type.
	 *
	 * @return the precision, or 0 for other types
	 */
	public int getPrecision() {
		return precision;
	}

	/**
	 * Returns the scale of a decimal type.
	 *
	 * @return the scale, or 0 for other types
	 */
	public int getScale() {
		return scale;
	}

	int getPhysicalType() {
		return physicalType;
	}

	Integer getTypeLength() {
		return typeLength;
	}

	LogicalType getLogicalType() {
		return logicalType;
	}

	Integer getConvertedType() {
		return convertedType;
	}

	boolean isUnsigned() {
		return unsigned;
	}

	@Override
	public String toString() {
		if (kind == Kind.DECIMAL) {
			return "DECIMAL(" + precision + ", " + scale + ")";
		} else {
			return kind.name();
		}
	}

	/**
	 * Types are equal if they have the same kind (and precision and scale for decimals), regardless of the
	 * physical type used in a file.
	 */
	@Override
	public boolean equals(final Object other) {
		if (this == other) {
			return true;
		} else if (!(other instanceof ParquetType)) {
			return false;
		} else {
			final ParquetType otherType = (ParquetType) other;
			return kind == otherType.kind && precision == otherType.precision && scale == otherType.scale;
		}
	}

	@Override
	public int hashCode() {
		return Objects.hash(kind, precision, scale);
	}
}
