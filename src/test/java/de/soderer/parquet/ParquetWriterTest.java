package de.soderer.parquet;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import de.soderer.parquet.metadata.ColumnMetaData;
import de.soderer.parquet.metadata.FieldRepetitionType;
import de.soderer.parquet.metadata.FileMetaData;
import de.soderer.parquet.metadata.LogicalType;
import de.soderer.parquet.metadata.PhysicalType;
import de.soderer.parquet.thrift.ThriftCompactReader;

@SuppressWarnings("static-method")
public class ParquetWriterTest {
	private static ParquetSchema createSchema() {
		return new ParquetSchema()
				.withColumn("id", ParquetType.INT64, false)
				.withColumn("name", ParquetType.STRING)
				.withColumn("amount", ParquetType.decimal(12, 2))
				.withColumn("big", ParquetType.decimal(30, 5))
				.withColumn("flag", ParquetType.BOOLEAN)
				.withColumn("day", ParquetType.DATE)
				.withColumn("created", ParquetType.TIMESTAMP_MILLIS)
				.withColumn("changed", ParquetType.TIMESTAMP_MICROS_UTC)
				.withColumn("uid", ParquetType.UUID);
	}

	private static FileMetaData readFileMetaData(final byte[] data) throws IOException {
		Assertions.assertEquals("PAR1", new String(data, 0, 4, StandardCharsets.US_ASCII));
		Assertions.assertEquals("PAR1", new String(data, data.length - 4, 4, StandardCharsets.US_ASCII));
		final int footerLength = (data[data.length - 8] & 0xFF) | (data[data.length - 7] & 0xFF) << 8 | (data[data.length - 6] & 0xFF) << 16 | (data[data.length - 5] & 0xFF) << 24;
		return FileMetaData.read(new ThriftCompactReader(data, data.length - 8 - footerLength, footerLength));
	}

	@Test
	public void testWriteMetadata() throws Exception {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		try (ParquetWriter writer = new ParquetWriter(output, createSchema(), new ParquetFormat().withKeyValueMetadata("source", "test"))) {
			writer.writeValues(1L, "Alice", new BigDecimal("12.50"), new BigDecimal("-1.5"), true, LocalDate.of(2026, 12, 1), LocalDateTime.of(2026, 12, 1, 19, 30), Instant.now(), UUID.randomUUID());
			writer.writeValues(2L, null, null, null, null, null, null, null, null);
			Assertions.assertEquals(2, writer.getWrittenRows());
		}

		final FileMetaData fileMetaData = readFileMetaData(output.toByteArray());
		Assertions.assertEquals(2, fileMetaData.numRows);
		Assertions.assertEquals(ParquetWriter.DEFAULT_CREATED_BY, fileMetaData.createdBy);
		Assertions.assertEquals(1, fileMetaData.rowGroups.size());
		Assertions.assertEquals(10, fileMetaData.schema.size());
		Assertions.assertEquals(9, fileMetaData.schema.get(0).numChildren);
		Assertions.assertEquals("source", fileMetaData.keyValueMetadata.get(0).key);

		Assertions.assertEquals(FieldRepetitionType.REQUIRED, fileMetaData.schema.get(1).repetitionType);
		Assertions.assertEquals(FieldRepetitionType.OPTIONAL, fileMetaData.schema.get(2).repetitionType);
		Assertions.assertEquals(PhysicalType.INT64, fileMetaData.schema.get(3).type);
		Assertions.assertEquals(PhysicalType.FIXED_LEN_BYTE_ARRAY, fileMetaData.schema.get(4).type);
		Assertions.assertEquals(13, fileMetaData.schema.get(4).typeLength);
		Assertions.assertEquals(LogicalType.TIMESTAMP, fileMetaData.schema.get(7).logicalType.kind);
		Assertions.assertFalse(fileMetaData.schema.get(7).logicalType.adjustedToUtc);
		Assertions.assertTrue(fileMetaData.schema.get(8).logicalType.adjustedToUtc);

		final ColumnMetaData nameColumn = fileMetaData.rowGroups.get(0).columns.get(1).metaData;
		Assertions.assertEquals(2, nameColumn.numValues);
		Assertions.assertEquals(1L, nameColumn.statistics.nullCount);
		Assertions.assertArrayEquals("Alice".getBytes(StandardCharsets.UTF_8), nameColumn.statistics.minValue);
	}

	@Test
	public void testStatistics() throws Exception {
		final ParquetSchema schema = new ParquetSchema()
				.withColumn("f", ParquetType.FLOAT)
				.withColumn("d", ParquetType.DOUBLE)
				.withColumn("b", ParquetType.BOOLEAN)
				.withColumn("long_text", ParquetType.STRING)
				.withColumn("big", ParquetType.decimal(30, 0))
				.withColumn("nan", ParquetType.DOUBLE)
				.withColumn("uid", ParquetType.UUID);
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		try (ParquetWriter writer = new ParquetWriter(output, schema, new ParquetFormat().withDictionaryEncoding(false))) {
			writer.writeValues(0.0f, -0.0, true, "x".repeat(2000), new BigDecimal("-5"), Double.NaN, new UUID(-1, 0));
			writer.writeValues(-0.0f, 3.5, false, "short", new BigDecimal("7"), Double.NaN, new UUID(1, 0));
			writer.writeValues(2.5f, 0.0, true, "y", new BigDecimal("-100000000000000000000"), null, new UUID(0, 5));
		}

		final ColumnMetaData[] columns = new ColumnMetaData[7];
		for (int i = 0; i < columns.length; i++) {
			columns[i] = readFileMetaData(output.toByteArray()).rowGroups.get(0).columns.get(i).metaData;
		}
		// Zero minimum as -0.0, zero maximum as +0.0
		Assertions.assertEquals(-0.0f, Float.intBitsToFloat(readInt(columns[0].statistics.minValue)));
		Assertions.assertEquals(2.5f, Float.intBitsToFloat(readInt(columns[0].statistics.maxValue)));
		Assertions.assertEquals(-0.0, Double.longBitsToDouble(readLong(columns[1].statistics.minValue)));
		Assertions.assertEquals(3.5, Double.longBitsToDouble(readLong(columns[1].statistics.maxValue)));
		Assertions.assertArrayEquals(new byte[] { 0 }, columns[2].statistics.minValue);
		Assertions.assertArrayEquals(new byte[] { 1 }, columns[2].statistics.maxValue);
		// Too long values: no minimum and maximum
		Assertions.assertNull(columns[3].statistics.minValue);
		// Decimals are compared signed
		Assertions.assertEquals(new java.math.BigInteger("-100000000000000000000"), new java.math.BigInteger(columns[4].statistics.minValue));
		Assertions.assertEquals(java.math.BigInteger.valueOf(7), new java.math.BigInteger(columns[4].statistics.maxValue));
		// NaN only: no minimum and maximum
		Assertions.assertNull(columns[5].statistics.minValue);
		Assertions.assertEquals(1L, columns[5].statistics.nullCount);
		// UUIDs are compared unsigned
		Assertions.assertEquals(0, columns[6].statistics.minValue[0]);
		Assertions.assertEquals((byte) 0xFF, columns[6].statistics.maxValue[0]);
	}

	private static int readInt(final byte[] bytes) {
		return (bytes[0] & 0xFF) | (bytes[1] & 0xFF) << 8 | (bytes[2] & 0xFF) << 16 | (bytes[3] & 0xFF) << 24;
	}

	private static long readLong(final byte[] bytes) {
		long value = 0;
		for (int i = 0; i < 8; i++) {
			value |= (bytes[i] & 0xFFL) << (8 * i);
		}
		return value;
	}

	@Test
	public void testRowGroups() throws Exception {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		final ParquetSchema schema = new ParquetSchema().withColumn("id", ParquetType.INT64, false).withColumn("text", ParquetType.STRING);
		try (ParquetWriter writer = new ParquetWriter(output, schema, new ParquetFormat().withRowGroupSize(10_000).withPageSize(1000).withCompression(ParquetCompression.GZIP))) {
			for (long i = 0; i < 10_000; i++) {
				writer.writeValues(i, i % 3 == 0 ? null : "Text " + i);
			}
		}

		final FileMetaData fileMetaData = readFileMetaData(output.toByteArray());
		Assertions.assertEquals(10_000, fileMetaData.numRows);
		Assertions.assertTrue(fileMetaData.rowGroups.size() > 1);
		long rows = 0;
		long previousOffset = 0;
		for (final de.soderer.parquet.metadata.RowGroup rowGroup : fileMetaData.rowGroups) {
			rows += rowGroup.numRows;
			Assertions.assertTrue(rowGroup.columns.get(0).metaData.dataPageOffset > previousOffset);
			previousOffset = rowGroup.columns.get(1).metaData.dataPageOffset;
		}
		Assertions.assertEquals(10_000, rows);
	}

	@Test
	public void testWriteValuesByName() throws Exception {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		try (ParquetWriter writer = new ParquetWriter(output, createSchema())) {
			final Map<String, Object> values = new HashMap<>();
			values.put("id", 1);
			values.put("name", "Bob");
			writer.writeValues(values);

			values.put("unknown", "x");
			final ParquetDataException exception = Assertions.assertThrows(ParquetDataException.class, () -> writer.writeValues(values));
			Assertions.assertEquals("unknown", exception.getColumnName());
		}
		Assertions.assertEquals(1, readFileMetaData(output.toByteArray()).numRows);
	}

	@Test
	public void testEmptyFile() throws Exception {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		new ParquetWriter(output, createSchema()).close();
		final FileMetaData fileMetaData = readFileMetaData(output.toByteArray());
		Assertions.assertEquals(0, fileMetaData.numRows);
		Assertions.assertEquals(0, fileMetaData.rowGroups.size());
	}

	@Test
	public void testInvalidValues() throws Exception {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		try (ParquetWriter writer = new ParquetWriter(output, createSchema())) {
			// Null in a required column
			ParquetDataException exception = Assertions.assertThrows(ParquetDataException.class, () -> writer.writeValues(null, null, null, null, null, null, null, null, null));
			Assertions.assertEquals("id", exception.getColumnName());
			Assertions.assertEquals(1, exception.getRowNumber());

			// Too many decimal places
			exception = Assertions.assertThrows(ParquetDataException.class, () -> writer.writeValues(1L, null, new BigDecimal("1.234"), null, null, null, null, null, null));
			Assertions.assertEquals("amount", exception.getColumnName());

			// Exceeds the precision
			Assertions.assertThrows(ParquetDataException.class, () -> writer.writeValues(1L, null, new BigDecimal("12345678901.00"), null, null, null, null, null, null));

			// Wrong type
			exception = Assertions.assertThrows(ParquetDataException.class, () -> writer.writeValues(1L, null, null, null, null, "no date", null, null, null));
			Assertions.assertEquals("day", exception.getColumnName());

			// Integer out of range
			Assertions.assertThrows(ParquetDataException.class, () -> writer.writeValues(new BigDecimal("1.5"), null, null, null, null, null, null, null, null));

			// Wrong number of values
			Assertions.assertThrows(ParquetDataException.class, () -> writer.writeValues(1L, "x"));

			// Rejected rows are not written
			Assertions.assertEquals(0, writer.getWrittenRows());
			writer.writeValues(Arrays.asList(1L, null, null, null, null, null, null, null, null));
		}
		Assertions.assertEquals(1, readFileMetaData(output.toByteArray()).numRows);
	}

	@Test
	public void testWriteVariants() throws Exception {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		final ParquetSchema schema = new ParquetSchema().withColumn("a", ParquetType.INT32).withColumn("b", ParquetType.STRING);
		try (ParquetWriter writer = new ParquetWriter(output, schema, new ParquetFormat().withCreatedBy(null))) {
			Assertions.assertSame(schema, writer.getSchema());
			writer.writeAll(Arrays.asList(Arrays.asList(1, "x"), Arrays.asList(2, null)));
			Assertions.assertThrows(ParquetDataException.class, () -> writer.writeValues((Object[]) null));
			Assertions.assertThrows(ParquetDataException.class, () -> writer.writeValues((Map<String, Object>) null));
			Assertions.assertThrows(ParquetDataException.class, () -> writer.writeValues((java.util.List<Object>) null));
			Assertions.assertEquals(2, writer.getWrittenRows());
		}
		final FileMetaData fileMetaData = readFileMetaData(output.toByteArray());
		Assertions.assertNull(fileMetaData.createdBy);
		Assertions.assertEquals(2, fileMetaData.numRows);

		Assertions.assertThrows(IllegalArgumentException.class, () -> new ParquetWriter(null, schema));
		Assertions.assertThrows(IllegalArgumentException.class, () -> new ParquetWriter(new ByteArrayOutputStream(), null));
		Assertions.assertThrows(IllegalArgumentException.class, () -> new ParquetWriter(new ByteArrayOutputStream(), schema, null));

		// A closed writer rejects rows given by name too
		try (final ParquetWriter closedWriter = new ParquetWriter(new ByteArrayOutputStream(), schema)) {
			closedWriter.close();
			Assertions.assertThrows(IOException.class, () -> closedWriter.writeValues(new HashMap<>()));
		}
	}

	@Test
	public void testClosedWriter() throws Exception {
		try (final ParquetWriter writer = new ParquetWriter(new ByteArrayOutputStream(), createSchema())) {
			writer.close();
			writer.close();
			Assertions.assertThrows(IOException.class, () -> writer.writeValues(1L, null, null, null, null, null, null, null, null));
		}
	}

	@Test
	public void testInvalidSchema() {
		Assertions.assertThrows(IllegalArgumentException.class, () -> new ParquetWriter(new ByteArrayOutputStream(), new ParquetSchema()));
		Assertions.assertThrows(IllegalArgumentException.class, () -> new ParquetSchema().withColumn("a", ParquetType.INT32).withColumn("a", ParquetType.INT64));
		Assertions.assertThrows(IllegalArgumentException.class, () -> ParquetType.decimal(5, 6));
		Assertions.assertThrows(IllegalArgumentException.class, () -> new ParquetFormat().withCompression(null));
	}
}
