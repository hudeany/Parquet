package de.soderer.parquet;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Date;
import java.util.UUID;

/**
 * Converts Java values into the internal representation of the physical Parquet types: Boolean, Integer (INT32),
 * Long (INT64), Float, Double and byte[] (BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY).
 */
final class ValueConverter {
	private static final long MILLIS_PER_SECOND = 1_000L;
	private static final long MICROS_PER_SECOND = 1_000_000L;
	private static final long NANOS_PER_SECOND = 1_000_000_000L;
	/** Julian day number of 1970-01-01, used by INT96 timestamps. */
	private static final long JULIAN_DAY_OF_EPOCH = 2_440_588L;

	private ValueConverter() {
		// Static methods only
	}

	/**
	 * Converts a non-null value for a column type.
	 *
	 * @param type the column type
	 * @param value the value (not null)
	 * @return the internal representation
	 * @throws IllegalArgumentException if the value cannot be converted, with a message for the user
	 */
	static Object convert(final ParquetType type, final Object value) {
		switch (type.getKind()) {
			case BOOLEAN:
				return toBoolean(value);
			case INT32:
				return Integer.valueOf(Math.toIntExact(toLongExact(value)));
			case INT64:
				return Long.valueOf(toLongExact(value));
			case FLOAT:
				return Float.valueOf(toNumber(value).floatValue());
			case DOUBLE:
				return Double.valueOf(toNumber(value).doubleValue());
			case DECIMAL:
				return toDecimal(type, value);
			case STRING:
				if (value instanceof byte[]) {
					throw new IllegalArgumentException("Binary value is not allowed for a STRING column");
				}
				return value.toString().getBytes(StandardCharsets.UTF_8);
			case BINARY:
				final byte[] bytes = toBytes(value);
				if (type.getPhysicalType() == de.soderer.parquet.metadata.PhysicalType.FIXED_LEN_BYTE_ARRAY && bytes.length != type.getTypeLength()) {
					throw new IllegalArgumentException("Binary value has " + bytes.length + " bytes instead of the fixed length " + type.getTypeLength());
				}
				return bytes;
			case DATE:
				return Integer.valueOf(Math.toIntExact(toLocalDate(value).toEpochDay()));
			case TIME_MILLIS:
				return Integer.valueOf((int) (toLocalTime(value).toNanoOfDay() / 1_000_000L));
			case TIME_MICROS:
				return Long.valueOf(toLocalTime(value).toNanoOfDay() / 1_000L);
			case TIME_NANOS:
				return Long.valueOf(toLocalTime(value).toNanoOfDay());
			case TIMESTAMP_MILLIS:
				return Long.valueOf(toEpochValue(toLocalDateTime(value).toInstant(ZoneOffset.UTC), MILLIS_PER_SECOND));
			case TIMESTAMP_NANOS:
				return Long.valueOf(toEpochValue(toLocalDateTime(value).toInstant(ZoneOffset.UTC), NANOS_PER_SECOND));
			case TIMESTAMP_NANOS_UTC:
				return Long.valueOf(toEpochValue(toInstant(value), NANOS_PER_SECOND));
			case TIMESTAMP_MICROS:
				return Long.valueOf(toEpochValue(toLocalDateTime(value).toInstant(ZoneOffset.UTC), MICROS_PER_SECOND));
			case TIMESTAMP_MILLIS_UTC:
				return Long.valueOf(toEpochValue(toInstant(value), MILLIS_PER_SECOND));
			case TIMESTAMP_MICROS_UTC:
				return Long.valueOf(toEpochValue(toInstant(value), MICROS_PER_SECOND));
			case UUID:
				return toUuidBytes(value);
			default:
				throw new IllegalArgumentException("Unsupported column type: " + type);
		}
	}

	private static Boolean toBoolean(final Object value) {
		if (value instanceof Boolean) {
			return (Boolean) value;
		} else if (value instanceof Number) {
			return Boolean.valueOf(toNumber(value).doubleValue() != 0);
		} else if (value instanceof String) {
			final String text = ((String) value).trim();
			if ("true".equalsIgnoreCase(text) || "1".equals(text)) {
				return Boolean.TRUE;
			} else if ("false".equalsIgnoreCase(text) || "0".equals(text)) {
				return Boolean.FALSE;
			}
		}
		throw new IllegalArgumentException("Value is not a boolean: " + describe(value));
	}

	private static Number toNumber(final Object value) {
		if (value instanceof Number) {
			return (Number) value;
		} else if (value instanceof String) {
			try {
				return new BigDecimal(((String) value).trim());
			} catch (final NumberFormatException e) {
				throw new IllegalArgumentException("Value is not a number: " + describe(value), e);
			}
		} else {
			throw new IllegalArgumentException("Value is not a number: " + describe(value));
		}
	}

	private static long toLongExact(final Object value) {
		final Number number = toNumber(value);
		if (number instanceof Long || number instanceof Integer || number instanceof Short || number instanceof Byte) {
			return number.longValue();
		} else {
			try {
				return toBigDecimal(number).longValueExact();
			} catch (final ArithmeticException e) {
				throw new IllegalArgumentException("Value is not an integer or out of range: " + describe(value), e);
			}
		}
	}

	private static BigDecimal toBigDecimal(final Number number) {
		if (number instanceof BigDecimal) {
			return (BigDecimal) number;
		} else if (number instanceof BigInteger) {
			return new BigDecimal((BigInteger) number);
		} else if (number instanceof Double || number instanceof Float) {
			final double doubleValue = number.doubleValue();
			if (Double.isNaN(doubleValue) || Double.isInfinite(doubleValue)) {
				throw new IllegalArgumentException("Value is not a finite number: " + number);
			}
			// Via the string, so 0.1 stays 0.1 instead of its binary approximation
			return new BigDecimal(number.toString());
		} else {
			return BigDecimal.valueOf(number.longValue());
		}
	}

	private static Object toDecimal(final ParquetType type, final Object value) {
		final BigDecimal decimal;
		try {
			decimal = toBigDecimal(toNumber(value)).setScale(type.getScale(), RoundingMode.UNNECESSARY);
		} catch (final ArithmeticException e) {
			throw new IllegalArgumentException("Value has more decimal places than the scale " + type.getScale() + " allows: " + describe(value), e);
		}

		final BigInteger unscaledValue = decimal.unscaledValue();
		if (unscaledValue.abs().compareTo(BigInteger.TEN.pow(type.getPrecision())) >= 0) {
			throw new IllegalArgumentException("Value exceeds the precision of " + type + ": " + describe(value));
		}

		switch (type.getPhysicalType()) {
			case de.soderer.parquet.metadata.PhysicalType.INT32:
				return Integer.valueOf(unscaledValue.intValueExact());
			case de.soderer.parquet.metadata.PhysicalType.INT64:
				return Long.valueOf(unscaledValue.longValueExact());
			default:
				// Big endian two's complement, sign extended to the fixed length
				final byte[] minimalBytes = unscaledValue.toByteArray();
				final byte[] bytes = new byte[type.getTypeLength()];
				final byte signByte = (byte) (unscaledValue.signum() < 0 ? 0xFF : 0x00);
				final int padding = bytes.length - minimalBytes.length;
				for (int i = 0; i < padding; i++) {
					bytes[i] = signByte;
				}
				System.arraycopy(minimalBytes, 0, bytes, padding, minimalBytes.length);
				return bytes;
		}
	}

	private static byte[] toBytes(final Object value) {
		if (value instanceof byte[]) {
			return (byte[]) value;
		} else if (value instanceof ByteBuffer) {
			final ByteBuffer buffer = ((ByteBuffer) value).duplicate();
			final byte[] bytes = new byte[buffer.remaining()];
			buffer.get(bytes);
			return bytes;
		} else if (value instanceof String) {
			return ((String) value).getBytes(StandardCharsets.UTF_8);
		} else {
			throw new IllegalArgumentException("Value is not binary data: " + describe(value));
		}
	}

	private static LocalDate toLocalDate(final Object value) {
		if (value instanceof LocalDate) {
			return (LocalDate) value;
		} else if (value instanceof LocalDateTime) {
			return ((LocalDateTime) value).toLocalDate();
		} else if (value instanceof ZonedDateTime) {
			return ((ZonedDateTime) value).toLocalDate();
		} else if (value instanceof OffsetDateTime) {
			return ((OffsetDateTime) value).toLocalDate();
		} else if (value instanceof java.sql.Date) {
			return ((java.sql.Date) value).toLocalDate();
		} else if (value instanceof java.sql.Timestamp) {
			return ((java.sql.Timestamp) value).toLocalDateTime().toLocalDate();
		} else if (value instanceof Date) {
			return ((Date) value).toInstant().atZone(ZoneId.systemDefault()).toLocalDate();
		} else if (value instanceof Instant) {
			return ((Instant) value).atZone(ZoneId.systemDefault()).toLocalDate();
		} else {
			throw new IllegalArgumentException("Value is not a date: " + describe(value));
		}
	}

	private static LocalTime toLocalTime(final Object value) {
		if (value instanceof LocalTime) {
			return (LocalTime) value;
		} else if (value instanceof java.sql.Time) {
			return ((java.sql.Time) value).toLocalTime();
		} else if (value instanceof OffsetTime) {
			return ((OffsetTime) value).toLocalTime();
		} else if (value instanceof LocalDateTime) {
			return ((LocalDateTime) value).toLocalTime();
		} else if (value instanceof ZonedDateTime) {
			return ((ZonedDateTime) value).toLocalTime();
		} else if (value instanceof OffsetDateTime) {
			return ((OffsetDateTime) value).toLocalTime();
		} else {
			throw new IllegalArgumentException("Value is not a time: " + describe(value));
		}
	}

	private static LocalDateTime toLocalDateTime(final Object value) {
		if (value instanceof LocalDateTime) {
			return (LocalDateTime) value;
		} else if (value instanceof LocalDate) {
			return ((LocalDate) value).atStartOfDay();
		} else if (value instanceof ZonedDateTime) {
			return ((ZonedDateTime) value).toLocalDateTime();
		} else if (value instanceof OffsetDateTime) {
			return ((OffsetDateTime) value).toLocalDateTime();
		} else if (value instanceof java.sql.Timestamp) {
			return ((java.sql.Timestamp) value).toLocalDateTime();
		} else if (value instanceof java.sql.Date) {
			return ((java.sql.Date) value).toLocalDate().atStartOfDay();
		} else if (value instanceof Date) {
			return LocalDateTime.ofInstant(((Date) value).toInstant(), ZoneId.systemDefault());
		} else if (value instanceof Instant) {
			return LocalDateTime.ofInstant((Instant) value, ZoneId.systemDefault());
		} else {
			throw new IllegalArgumentException("Value is not a date time: " + describe(value));
		}
	}

	private static Instant toInstant(final Object value) {
		if (value instanceof Instant) {
			return (Instant) value;
		} else if (value instanceof ZonedDateTime) {
			return ((ZonedDateTime) value).toInstant();
		} else if (value instanceof OffsetDateTime) {
			return ((OffsetDateTime) value).toInstant();
		} else if (value instanceof java.sql.Date) {
			return ((java.sql.Date) value).toLocalDate().atStartOfDay(ZoneId.systemDefault()).toInstant();
		} else if (value instanceof Date) {
			// Also java.sql.Timestamp, including its nanoseconds
			return ((Date) value).toInstant();
		} else if (value instanceof LocalDateTime) {
			return ((LocalDateTime) value).atZone(ZoneId.systemDefault()).toInstant();
		} else if (value instanceof LocalDate) {
			return ((LocalDate) value).atStartOfDay(ZoneId.systemDefault()).toInstant();
		} else {
			throw new IllegalArgumentException("Value is not a date time: " + describe(value));
		}
	}

	/**
	 * Returns the time since 1970-01-01T00:00:00Z in the given unit, cutting off smaller units (rounding towards the past).
	 */
	private static long toEpochValue(final Instant instant, final long unitsPerSecond) {
		try {
			return Math.addExact(Math.multiplyExact(instant.getEpochSecond(), unitsPerSecond), instant.getNano() / (1_000_000_000L / unitsPerSecond));
		} catch (final ArithmeticException e) {
			throw new IllegalArgumentException("Date time is out of range: " + instant, e);
		}
	}

	private static byte[] toUuidBytes(final Object value) {
		final UUID uuid;
		if (value instanceof UUID) {
			uuid = (UUID) value;
		} else if (value instanceof String) {
			try {
				uuid = UUID.fromString(((String) value).trim());
			} catch (final IllegalArgumentException e) {
				throw new IllegalArgumentException("Value is not a UUID: " + describe(value), e);
			}
		} else if (value instanceof byte[] && ((byte[]) value).length == 16) {
			return (byte[]) value;
		} else {
			throw new IllegalArgumentException("Value is not a UUID: " + describe(value));
		}
		return ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits()).array();
	}

	/**
	 * Converts a non-null value in internal representation, as read from a file, into its Java type (see
	 * {@link ParquetType.Kind}).
	 *
	 * @param type the column type
	 * @param value the internal value: Boolean, Integer, Long, Float, Double or byte[] (BYTE_ARRAY,
	 *            FIXED_LEN_BYTE_ARRAY and INT96)
	 * @return the Java value
	 * @throws IllegalArgumentException if the value is invalid for the type
	 */
	static Object toJavaValue(final ParquetType type, final Object value) {
		switch (type.getKind()) {
			case BOOLEAN:
			case INT32:
			case DOUBLE:
				return value;
			case INT64:
				if (value instanceof Integer) {
					// Unsigned 32 bit integer
					return Long.valueOf(((Integer) value) & 0xFFFFFFFFL);
				}
				return value;
			case FLOAT:
				if (value instanceof byte[]) {
					final byte[] halfFloat = (byte[]) value;
					return Float.valueOf(halfFloatToFloat((halfFloat[0] & 0xFF) | (halfFloat[1] & 0xFF) << 8));
				}
				return value;
			case DECIMAL:
				if (value instanceof Integer) {
					return BigDecimal.valueOf((Integer) value, type.getScale());
				} else if (value instanceof Long) {
					if (type.isUnsigned()) {
						return new BigDecimal(new BigInteger(Long.toUnsignedString((Long) value)), type.getScale());
					}
					return BigDecimal.valueOf((Long) value, type.getScale());
				} else {
					final byte[] bytes = (byte[]) value;
					return bytes.length == 0 ? BigDecimal.ZERO.setScale(type.getScale()) : new BigDecimal(new BigInteger(bytes), type.getScale());
				}
			case STRING:
				return new String((byte[]) value, StandardCharsets.UTF_8);
			case BINARY:
				return value;
			case DATE:
				return LocalDate.ofEpochDay((Integer) value);
			case TIME_MILLIS:
				return LocalTime.ofNanoOfDay(((Integer) value) * 1_000_000L);
			case TIME_MICROS:
				return LocalTime.ofNanoOfDay(((Long) value) * 1_000L);
			case TIME_NANOS:
				return LocalTime.ofNanoOfDay((Long) value);
			case TIMESTAMP_MILLIS:
				return LocalDateTime.ofInstant(fromEpochValue((Long) value, MILLIS_PER_SECOND), ZoneOffset.UTC);
			case TIMESTAMP_MICROS:
				return LocalDateTime.ofInstant(fromEpochValue((Long) value, MICROS_PER_SECOND), ZoneOffset.UTC);
			case TIMESTAMP_NANOS:
				if (value instanceof byte[]) {
					return int96ToLocalDateTime((byte[]) value);
				}
				return LocalDateTime.ofInstant(fromEpochValue((Long) value, NANOS_PER_SECOND), ZoneOffset.UTC);
			case TIMESTAMP_MILLIS_UTC:
				return fromEpochValue((Long) value, MILLIS_PER_SECOND);
			case TIMESTAMP_MICROS_UTC:
				return fromEpochValue((Long) value, MICROS_PER_SECOND);
			case TIMESTAMP_NANOS_UTC:
				return fromEpochValue((Long) value, NANOS_PER_SECOND);
			case UUID:
				final ByteBuffer buffer = ByteBuffer.wrap((byte[]) value);
				return new UUID(buffer.getLong(), buffer.getLong());
			default:
				throw new IllegalArgumentException("Unsupported column type: " + type);
		}
	}

	private static Instant fromEpochValue(final long value, final long unitsPerSecond) {
		return Instant.ofEpochSecond(Math.floorDiv(value, unitsPerSecond), Math.floorMod(value, unitsPerSecond) * (NANOS_PER_SECOND / unitsPerSecond));
	}

	/**
	 * Converts an INT96 timestamp: 8 bytes nanoseconds of the day and 4 bytes julian day, both little endian.
	 */
	private static LocalDateTime int96ToLocalDateTime(final byte[] value) {
		long nanosOfDay = 0;
		for (int i = 0; i < 8; i++) {
			nanosOfDay |= (value[i] & 0xFFL) << (8 * i);
		}
		final int julianDay = (value[8] & 0xFF) | (value[9] & 0xFF) << 8 | (value[10] & 0xFF) << 16 | (value[11] & 0xFF) << 24;
		return LocalDate.ofEpochDay(julianDay - JULIAN_DAY_OF_EPOCH).atStartOfDay().plusNanos(nanosOfDay);
	}

	/**
	 * Converts an IEEE 754 half precision value (as used by FLOAT16) into a float.
	 */
	private static float halfFloatToFloat(final int bits) {
		final int sign = (bits >>> 15) & 0x1;
		final int exponent = (bits >>> 10) & 0x1F;
		final int mantissa = bits & 0x3FF;
		final float value;
		if (exponent == 0) {
			value = mantissa * (float) Math.pow(2, -24);
		} else if (exponent == 31) {
			value = mantissa == 0 ? Float.POSITIVE_INFINITY : Float.NaN;
		} else {
			value = (1 + mantissa / 1024f) * (float) Math.pow(2, exponent - 15);
		}
		return sign == 0 ? value : -value;
	}

	private static String describe(final Object value) {
		String text = String.valueOf(value);
		if (text.length() > 100) {
			text = text.substring(0, 100) + "...";
		}
		return "'" + text + "' (" + value.getClass().getSimpleName() + ")";
	}
}
