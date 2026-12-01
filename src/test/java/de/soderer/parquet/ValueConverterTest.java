package de.soderer.parquet;

import java.math.BigDecimal;
import java.math.BigInteger;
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
import java.util.Date;
import java.util.UUID;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import de.soderer.parquet.metadata.LogicalType;
import de.soderer.parquet.metadata.PhysicalType;
import de.soderer.parquet.metadata.SchemaElement;

@SuppressWarnings("static-method")
public class ValueConverterTest {
	private static Object convert(final ParquetType type, final Object value) {
		return ValueConverter.convert(type, value);
	}

	private static Object roundTrip(final ParquetType type, final Object value) {
		return ValueConverter.toJavaValue(type, ValueConverter.convert(type, value));
	}

	@Test
	public void testBoolean() {
		Assertions.assertEquals(Boolean.TRUE, convert(ParquetType.BOOLEAN, true));
		Assertions.assertEquals(Boolean.TRUE, convert(ParquetType.BOOLEAN, 1));
		Assertions.assertEquals(Boolean.FALSE, convert(ParquetType.BOOLEAN, 0L));
		Assertions.assertEquals(Boolean.TRUE, convert(ParquetType.BOOLEAN, " TRUE "));
		Assertions.assertEquals(Boolean.TRUE, convert(ParquetType.BOOLEAN, "1"));
		Assertions.assertEquals(Boolean.FALSE, convert(ParquetType.BOOLEAN, "false"));
		Assertions.assertEquals(Boolean.FALSE, convert(ParquetType.BOOLEAN, "0"));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.BOOLEAN, "yes"));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.BOOLEAN, new Object()));
	}

	@Test
	public void testIntegers() {
		Assertions.assertEquals(Integer.valueOf(5), convert(ParquetType.INT32, (byte) 5));
		Assertions.assertEquals(Integer.valueOf(5), convert(ParquetType.INT32, (short) 5));
		Assertions.assertEquals(Integer.valueOf(5), convert(ParquetType.INT32, 5L));
		Assertions.assertEquals(Integer.valueOf(5), convert(ParquetType.INT32, new BigDecimal("5.000")));
		Assertions.assertEquals(Integer.valueOf(5), convert(ParquetType.INT32, BigInteger.valueOf(5)));
		Assertions.assertEquals(Integer.valueOf(5), convert(ParquetType.INT32, 5.0d));
		Assertions.assertEquals(Integer.valueOf(-7), convert(ParquetType.INT32, " -7 "));
		Assertions.assertEquals(Long.valueOf(Long.MAX_VALUE), convert(ParquetType.INT64, Long.MAX_VALUE));
		Assertions.assertThrows(ArithmeticException.class, () -> convert(ParquetType.INT32, Long.MAX_VALUE));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.INT64, 1.5d));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.INT64, Double.NaN));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.INT64, new BigDecimal("1E+30")));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.INT64, "abc"));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.INT64, LocalDate.now()));
		Assertions.assertEquals(Float.valueOf(1.5f), convert(ParquetType.FLOAT, "1.5"));
		Assertions.assertEquals(Double.valueOf(2.5), convert(ParquetType.DOUBLE, 2.5f));
	}

	@Test
	public void testDecimals() {
		Assertions.assertEquals(new BigDecimal("12.30"), roundTrip(ParquetType.decimal(5, 2), new BigDecimal("12.3")));
		Assertions.assertEquals(new BigDecimal("-12.30"), roundTrip(ParquetType.decimal(15, 2), -12.3d));
		Assertions.assertEquals(new BigDecimal("0.10"), roundTrip(ParquetType.decimal(15, 2), 0.1f));
		Assertions.assertEquals(new BigDecimal("42.00000"), roundTrip(ParquetType.decimal(30, 5), 42));
		Assertions.assertEquals(new BigDecimal("-1.00000"), roundTrip(ParquetType.decimal(30, 5), BigInteger.ONE.negate()));
		Assertions.assertEquals(new BigDecimal("-99999999999999999999.99999"), roundTrip(ParquetType.decimal(25, 5), new BigDecimal("-99999999999999999999.99999")));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.decimal(5, 2), new BigDecimal("1.234")));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.decimal(5, 2), new BigDecimal("1234.5")));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.decimal(5, 2), Double.POSITIVE_INFINITY));

		// Reading: decimals stored as byte array, empty byte array, unsigned 64 bit
		final SchemaElement byteArrayDecimal = new SchemaElement();
		byteArrayDecimal.name = "x";
		byteArrayDecimal.type = PhysicalType.BYTE_ARRAY;
		byteArrayDecimal.logicalType = LogicalType.decimal(10, 2);
		final ParquetType byteArrayType = ParquetType.fromSchemaElement(byteArrayDecimal);
		Assertions.assertEquals(new BigDecimal("-1.28"), ValueConverter.toJavaValue(byteArrayType, new byte[] { (byte) 0x80 }));
		Assertions.assertEquals(new BigDecimal("0.00"), ValueConverter.toJavaValue(byteArrayType, new byte[0]));

		final SchemaElement unsigned64 = new SchemaElement();
		unsigned64.name = "x";
		unsigned64.type = PhysicalType.INT64;
		unsigned64.logicalType = LogicalType.of(LogicalType.INTEGER);
		unsigned64.logicalType.bitWidth = 64;
		final ParquetType unsigned64Type = ParquetType.fromSchemaElement(unsigned64);
		Assertions.assertEquals(new BigDecimal("18446744073709551615"), ValueConverter.toJavaValue(unsigned64Type, -1L));
		Assertions.assertEquals(new BigDecimal("1.23"), ValueConverter.toJavaValue(ParquetType.decimal(5, 2), 123));
		Assertions.assertEquals(new BigDecimal("1.23"), ValueConverter.toJavaValue(ParquetType.decimal(15, 2), 123L));

		final SchemaElement unsigned32 = new SchemaElement();
		unsigned32.name = "x";
		unsigned32.type = PhysicalType.INT32;
		unsigned32.logicalType = LogicalType.of(LogicalType.INTEGER);
		unsigned32.logicalType.bitWidth = 32;
		Assertions.assertEquals(Long.valueOf(4294967295L), ValueConverter.toJavaValue(ParquetType.fromSchemaElement(unsigned32), -1));
	}

	@Test
	public void testStringsAndBinaries() {
		Assertions.assertArrayEquals("äöü".getBytes(StandardCharsets.UTF_8), (byte[]) convert(ParquetType.STRING, "äöü"));
		Assertions.assertArrayEquals("42".getBytes(StandardCharsets.UTF_8), (byte[]) convert(ParquetType.STRING, 42));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.STRING, new byte[1]));
		Assertions.assertArrayEquals(new byte[] { 1, 2 }, (byte[]) convert(ParquetType.BINARY, new byte[] { 1, 2 }));
		Assertions.assertArrayEquals(new byte[] { 3, 4 }, (byte[]) convert(ParquetType.BINARY, ByteBuffer.wrap(new byte[] { 3, 4 })));
		Assertions.assertArrayEquals("ab".getBytes(StandardCharsets.UTF_8), (byte[]) convert(ParquetType.BINARY, "ab"));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.BINARY, 5));
		Assertions.assertEquals("text", ValueConverter.toJavaValue(ParquetType.STRING, "text".getBytes(StandardCharsets.UTF_8)));

		final SchemaElement fixed = new SchemaElement();
		fixed.name = "x";
		fixed.type = PhysicalType.FIXED_LEN_BYTE_ARRAY;
		fixed.typeLength = 3;
		final ParquetType fixedType = ParquetType.fromSchemaElement(fixed);
		Assertions.assertArrayEquals(new byte[] { 1, 2, 3 }, (byte[]) convert(fixedType, new byte[] { 1, 2, 3 }));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(fixedType, new byte[] { 1, 2 }));

		final UUID uuid = UUID.randomUUID();
		Assertions.assertEquals(uuid, roundTrip(ParquetType.UUID, uuid));
		Assertions.assertEquals(uuid, roundTrip(ParquetType.UUID, uuid.toString()));
		Assertions.assertEquals(uuid, roundTrip(ParquetType.UUID, convert(ParquetType.UUID, uuid)));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.UUID, "no uuid"));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.UUID, new byte[3]));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.UUID, 5));
	}

	@Test
	public void testDates() {
		final LocalDate date = LocalDate.of(1969, 12, 31);
		Assertions.assertEquals(date, roundTrip(ParquetType.DATE, date));
		Assertions.assertEquals(date, roundTrip(ParquetType.DATE, date.atTime(13, 5)));
		Assertions.assertEquals(date, roundTrip(ParquetType.DATE, date.atTime(13, 5).atZone(ZoneId.of("Europe/Berlin"))));
		Assertions.assertEquals(date, roundTrip(ParquetType.DATE, date.atTime(13, 5).atOffset(ZoneOffset.ofHours(2))));
		Assertions.assertEquals(date, roundTrip(ParquetType.DATE, java.sql.Date.valueOf(date)));
		Assertions.assertEquals(date, roundTrip(ParquetType.DATE, java.sql.Timestamp.valueOf(date.atTime(1, 2))));
		Assertions.assertEquals(date, roundTrip(ParquetType.DATE, Date.from(date.atTime(12, 0).atZone(ZoneId.systemDefault()).toInstant())));
		Assertions.assertEquals(date, roundTrip(ParquetType.DATE, date.atTime(12, 0).atZone(ZoneId.systemDefault()).toInstant()));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.DATE, "2026-01-01"));
	}

	@Test
	public void testTimes() {
		final LocalTime time = LocalTime.of(23, 59, 58, 123_456_789);
		Assertions.assertEquals(LocalTime.of(23, 59, 58, 123_000_000), roundTrip(ParquetType.TIME_MILLIS, time));
		Assertions.assertEquals(LocalTime.of(23, 59, 58, 123_456_000), roundTrip(ParquetType.TIME_MICROS, time));
		Assertions.assertEquals(time, roundTrip(ParquetType.TIME_NANOS, time));
		Assertions.assertEquals(LocalTime.of(10, 11, 12), roundTrip(ParquetType.TIME_NANOS, java.sql.Time.valueOf(LocalTime.of(10, 11, 12))));
		Assertions.assertEquals(time, roundTrip(ParquetType.TIME_NANOS, OffsetTime.of(time, ZoneOffset.UTC)));
		Assertions.assertEquals(time, roundTrip(ParquetType.TIME_NANOS, LocalDate.now().atTime(time)));
		Assertions.assertEquals(time, roundTrip(ParquetType.TIME_NANOS, LocalDate.now().atTime(time).atZone(ZoneId.of("UTC"))));
		Assertions.assertEquals(time, roundTrip(ParquetType.TIME_NANOS, LocalDate.now().atTime(time).atOffset(ZoneOffset.UTC)));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.TIME_MILLIS, 5));
	}

	@Test
	public void testTimestamps() {
		final LocalDateTime dateTime = LocalDateTime.of(1950, 6, 15, 12, 30, 45, 123_456_789);
		Assertions.assertEquals(dateTime.withNano(123_000_000), roundTrip(ParquetType.TIMESTAMP_MILLIS, dateTime));
		Assertions.assertEquals(dateTime.withNano(123_456_000), roundTrip(ParquetType.TIMESTAMP_MICROS, dateTime));
		Assertions.assertEquals(dateTime, roundTrip(ParquetType.TIMESTAMP_NANOS, dateTime));
		Assertions.assertEquals(dateTime.toLocalDate().atStartOfDay(), roundTrip(ParquetType.TIMESTAMP_MILLIS, dateTime.toLocalDate()));
		Assertions.assertEquals(dateTime, roundTrip(ParquetType.TIMESTAMP_NANOS, dateTime.atZone(ZoneId.of("Europe/Berlin"))));
		Assertions.assertEquals(dateTime, roundTrip(ParquetType.TIMESTAMP_NANOS, dateTime.atOffset(ZoneOffset.ofHours(-3))));
		Assertions.assertEquals(dateTime, roundTrip(ParquetType.TIMESTAMP_NANOS, java.sql.Timestamp.valueOf(dateTime)));
		Assertions.assertEquals(dateTime.toLocalDate().atStartOfDay(), roundTrip(ParquetType.TIMESTAMP_MICROS, java.sql.Date.valueOf(dateTime.toLocalDate())));
		final Instant instant = dateTime.atZone(ZoneId.systemDefault()).toInstant();
		Assertions.assertEquals(dateTime.withNano(123_000_000), roundTrip(ParquetType.TIMESTAMP_MILLIS, Date.from(instant)));
		Assertions.assertEquals(dateTime, roundTrip(ParquetType.TIMESTAMP_NANOS, instant));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.TIMESTAMP_MILLIS, "2026-01-01"));

		Assertions.assertEquals(instant.minusNanos(456_789), roundTrip(ParquetType.TIMESTAMP_MILLIS_UTC, instant));
		Assertions.assertEquals(instant.minusNanos(789), roundTrip(ParquetType.TIMESTAMP_MICROS_UTC, instant));
		Assertions.assertEquals(instant, roundTrip(ParquetType.TIMESTAMP_NANOS_UTC, instant));
		Assertions.assertEquals(instant, roundTrip(ParquetType.TIMESTAMP_NANOS_UTC, dateTime.atZone(ZoneId.systemDefault())));
		Assertions.assertEquals(instant, roundTrip(ParquetType.TIMESTAMP_NANOS_UTC, OffsetDateTime.ofInstant(instant, ZoneOffset.UTC)));
		Assertions.assertEquals(instant, roundTrip(ParquetType.TIMESTAMP_NANOS_UTC, java.sql.Timestamp.from(instant)));
		Assertions.assertEquals(instant, roundTrip(ParquetType.TIMESTAMP_NANOS_UTC, dateTime));
		Assertions.assertEquals(dateTime.toLocalDate().atStartOfDay(ZoneId.systemDefault()).toInstant(), roundTrip(ParquetType.TIMESTAMP_MILLIS_UTC, dateTime.toLocalDate()));
		Assertions.assertEquals(dateTime.toLocalDate().atStartOfDay(ZoneId.systemDefault()).toInstant(), roundTrip(ParquetType.TIMESTAMP_MILLIS_UTC, java.sql.Date.valueOf(dateTime.toLocalDate())));
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.TIMESTAMP_MILLIS_UTC, 5));

		// Out of range for nanoseconds (1677 to 2262)
		Assertions.assertThrows(IllegalArgumentException.class, () -> convert(ParquetType.TIMESTAMP_NANOS, LocalDateTime.of(3000, 1, 1, 0, 0)));

		// INT96: nanoseconds of the day and julian day
		final ParquetType int96Type = ParquetType.fromSchemaElement(int96Element());
		final byte[] int96 = new byte[12];
		final long nanosOfDay = 3_600_000_000_001L;
		for (int i = 0; i < 8; i++) {
			int96[i] = (byte) (nanosOfDay >>> (8 * i));
		}
		final int julianDay = 2_440_588 + 1;
		for (int i = 0; i < 4; i++) {
			int96[8 + i] = (byte) (julianDay >>> (8 * i));
		}
		Assertions.assertEquals(LocalDateTime.of(1970, 1, 2, 1, 0, 0, 1), ValueConverter.toJavaValue(int96Type, int96));
	}

	@Test
	public void testFloat16() {
		final SchemaElement element = new SchemaElement();
		element.name = "x";
		element.type = PhysicalType.FIXED_LEN_BYTE_ARRAY;
		element.typeLength = 2;
		element.logicalType = LogicalType.of(LogicalType.FLOAT16);
		final ParquetType type = ParquetType.fromSchemaElement(element);
		Assertions.assertEquals(1.0f, ValueConverter.toJavaValue(type, new byte[] { 0x00, 0x3C }));
		Assertions.assertEquals(-2.0f, ValueConverter.toJavaValue(type, new byte[] { 0x00, (byte) 0xC0 }));
		Assertions.assertEquals(Float.POSITIVE_INFINITY, ValueConverter.toJavaValue(type, new byte[] { 0x00, 0x7C }));
		Assertions.assertTrue(((Float) ValueConverter.toJavaValue(type, new byte[] { 0x01, 0x7C })).isNaN());
		// Subnormal: smallest positive value 2^-24
		Assertions.assertEquals((float) Math.pow(2, -24), ValueConverter.toJavaValue(type, new byte[] { 0x01, 0x00 }));
		Assertions.assertEquals(Float.valueOf(3.5f), ValueConverter.toJavaValue(ParquetType.FLOAT, 3.5f));
	}

	private static SchemaElement int96Element() {
		final SchemaElement element = new SchemaElement();
		element.name = "x";
		element.type = PhysicalType.INT96;
		return element;
	}
}
