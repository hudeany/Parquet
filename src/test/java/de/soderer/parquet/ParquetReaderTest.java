package de.soderer.parquet;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.InputStream;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

@SuppressWarnings("static-method")
public class ParquetReaderTest {
	private static ParquetSchema createAllTypesSchema() {
		return new ParquetSchema()
				.withColumn("id", ParquetType.INT64, false)
				.withColumn("i32", ParquetType.INT32)
				.withColumn("flag", ParquetType.BOOLEAN)
				.withColumn("f", ParquetType.FLOAT)
				.withColumn("d", ParquetType.DOUBLE)
				.withColumn("dec9", ParquetType.decimal(9, 2))
				.withColumn("dec18", ParquetType.decimal(18, 4))
				.withColumn("dec30", ParquetType.decimal(30, 5))
				.withColumn("text", ParquetType.STRING)
				.withColumn("bin", ParquetType.BINARY)
				.withColumn("day", ParquetType.DATE)
				.withColumn("tms", ParquetType.TIME_MILLIS)
				.withColumn("tns", ParquetType.TIME_NANOS)
				.withColumn("tsms", ParquetType.TIMESTAMP_MILLIS)
				.withColumn("tsns", ParquetType.TIMESTAMP_NANOS)
				.withColumn("tsus_utc", ParquetType.TIMESTAMP_MICROS_UTC)
				.withColumn("uid", ParquetType.UUID);
	}

	private static List<Object> createRow(final int i) {
		return Arrays.asList(
				Long.valueOf(i),
				i % 7 == 0 ? null : Integer.valueOf(i * 3 - 1000),
				i % 5 == 0 ? null : Boolean.valueOf(i % 2 == 0),
				Float.valueOf(i * 0.5f),
				i % 11 == 0 ? null : Double.valueOf(i * 1.25 - 7),
				new BigDecimal(i * 101L - 5000).movePointLeft(2),
				new BigDecimal(i * 123456789L - 900000000000L).movePointLeft(4),
				new BigDecimal("-12345678901234567890.12345").add(BigDecimal.valueOf(i)),
				i % 3 == 0 ? null : "Text " + i + " äöü€",
				i % 4 == 0 ? null : new byte[] { (byte) i, (byte) (i * 7), 0 },
				LocalDate.of(1969, 12, 25).plusDays(i),
				LocalTime.of(12, 30).plusNanos(i * 1_000_000L),
				LocalTime.of(23, 59).plusNanos(i),
				LocalDateTime.of(1950, 1, 1, 0, 0).plusSeconds(i * 3601L).plusNanos(i * 1_000_000L),
				LocalDateTime.of(2026, 12, 1, 19, 30).plusNanos(i * 123L),
				Instant.ofEpochSecond(1_700_000_000L + i, i * 1000L),
				new UUID(i, -i));
	}

	private static byte[] writeAllTypes(final int rowCount, final ParquetFormat parquetFormat) throws Exception {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		try (ParquetWriter writer = new ParquetWriter(output, createAllTypesSchema(), parquetFormat)) {
			for (int i = 0; i < rowCount; i++) {
				writer.writeValues(createRow(i));
			}
		}
		return output.toByteArray();
	}

	private static void assertRowEquals(final List<Object> expected, final List<Object> actual) {
		Assertions.assertEquals(expected.size(), actual.size());
		for (int i = 0; i < expected.size(); i++) {
			if (expected.get(i) instanceof byte[]) {
				Assertions.assertArrayEquals((byte[]) expected.get(i), (byte[]) actual.get(i));
			} else {
				Assertions.assertEquals(expected.get(i), actual.get(i));
			}
		}
	}

	@Test
	public void testRoundTrip() throws Exception {
		for (final ParquetCompression compression : ParquetCompression.values()) {
			final byte[] data = writeAllTypes(5000, new ParquetFormat().withCompression(compression).withPageSize(2000).withRowGroupSize(100_000));
			try (ParquetReader reader = new ParquetReader(data)) {
				Assertions.assertEquals(5000, reader.getRowCount());
				Assertions.assertTrue(reader.getRowGroupCount() > 1);
				Assertions.assertEquals(createAllTypesSchema().getColumnNames(), reader.getSchema().getColumnNames());
				Assertions.assertEquals(ParquetType.decimal(30, 5), reader.getSchema().getColumn("dec30").getType());
				Assertions.assertFalse(reader.getSchema().getColumn("id").isNullable());
				Assertions.assertTrue(reader.getSchema().getColumn("text").isNullable());

				for (int i = 0; i < 5000; i++) {
					assertRowEquals(createRow(i), reader.readNextRow());
				}
				Assertions.assertNull(reader.readNextRow());
				Assertions.assertEquals(5000, reader.getReadRows());
			}
		}
	}

	@Test
	public void testDictionaryEncoding() throws Exception {
		final ParquetSchema schema = new ParquetSchema()
				.withColumn("id", ParquetType.INT64, false)
				.withColumn("city", ParquetType.STRING)
				.withColumn("amount", ParquetType.decimal(30, 2))
				.withColumn("unique", ParquetType.STRING);
		final String[] cities = { "Munich", "Berlin", "Hamburg", "Cologne" };

		final long[] sizes = new long[3];
		final ParquetFormat[] formats = {
				new ParquetFormat().withDictionaryEncoding(false),
				new ParquetFormat(),
				// Small dictionary: falls back to PLAIN within the column chunks
				new ParquetFormat().withDictionaryPageSize(100).withPageSize(500)
		};
		for (int f = 0; f < formats.length; f++) {
			final ByteArrayOutputStream output = new ByteArrayOutputStream();
			try (ParquetWriter writer = new ParquetWriter(output, schema, formats[f])) {
				for (int i = 0; i < 20000; i++) {
					writer.writeValues((long) (i % 100), i % 9 == 0 ? null : cities[i % 4], new BigDecimal(i % 50).movePointLeft(2), "Unique value " + i);
				}
			}
			sizes[f] = output.size();

			try (ParquetReader reader = new ParquetReader(output.toByteArray())) {
				for (int i = 0; i < 20000; i++) {
					final List<Object> row = reader.readNextRow();
					Assertions.assertEquals(Arrays.asList((long) (i % 100), i % 9 == 0 ? null : cities[i % 4], new BigDecimal(i % 50).movePointLeft(2), "Unique value " + i), row);
				}
				Assertions.assertNull(reader.readNextRow());
			}
		}
		// Dictionary encoding makes the file with repeated values smaller
		Assertions.assertTrue(sizes[1] < sizes[0]);
	}

	@Test
	public void testInputStream() throws Exception {
		final byte[] data = writeAllTypes(1000, new ParquetFormat().withCompression(ParquetCompression.ZSTD));
		try (ParquetReader reader = new ParquetReader(new java.io.ByteArrayInputStream(data))) {
			Assertions.assertEquals(1000, reader.readAll().size());
		}
	}

	@Test
	public void testColumnSelectionAndMap() throws Exception {
		final byte[] data = writeAllTypes(100, new ParquetFormat());
		try (ParquetReader reader = new ParquetReader(data)) {
			reader.withColumns("text", "id");
			Assertions.assertEquals(Arrays.asList("text", "id"), reader.getColumnNames());
			Map<String, Object> row = reader.readNextRowAsMap();
			Assertions.assertNull(row.get("text"));
			Assertions.assertEquals(0L, row.get("id"));
			row = reader.readNextRowAsMap();
			Assertions.assertEquals("Text 1 äöü€", row.get("text"));
			Assertions.assertEquals(2, row.size());
			Assertions.assertThrows(IllegalStateException.class, () -> reader.withColumns("id"));
			Assertions.assertEquals(98, reader.readAll().size());
		}

		try (ParquetReader reader = new ParquetReader(data)) {
			Assertions.assertThrows(IllegalArgumentException.class, () -> reader.withColumns("unknown"));
		}
	}

	@Test
	public void testFileAndMetadata() throws Exception {
		final File file = File.createTempFile("ParquetReaderTest", ".parquet");
		try {
			final ParquetSchema schema = new ParquetSchema().withColumn("id", ParquetType.INT32);
			try (ParquetWriter writer = new ParquetWriter(new FileOutputStream(file), schema, new ParquetFormat().withKeyValueMetadata("source", "test").withCreatedBy("test writer"))) {
				writer.writeValues(1);
				writer.writeValues((Object) null);
			}

			try (ParquetReader reader = new ParquetReader(file)) {
				Assertions.assertEquals("test writer", reader.getCreatedBy());
				Assertions.assertEquals("test", reader.getKeyValueMetadata().get("source"));
				Assertions.assertEquals(Arrays.asList(1, null), Arrays.asList(reader.readNextRow().get(0), reader.readNextRow().get(0)));
				Assertions.assertNull(reader.readNextRow());
			}
		} finally {
			file.delete();
		}
	}

	@Test
	public void testEmptyFile() throws Exception {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		new ParquetWriter(output, createAllTypesSchema()).close();
		try (ParquetReader reader = new ParquetReader(output.toByteArray())) {
			Assertions.assertEquals(0, reader.getRowCount());
			Assertions.assertNull(reader.readNextRow());
		}
	}

	@Test
	public void testPyarrowFiles() throws Exception {
		for (final String fileName : new String[] { "pyarrow_dictionary_snappy.parquet", "pyarrow_v2_delta_gzip.parquet", "pyarrow_int96.parquet", "pyarrow_zstd.parquet", "pyarrow_lz4.parquet" }) {
			try (ParquetReader reader = new ParquetReader(readResource(fileName))) {
				Assertions.assertEquals(100, reader.getRowCount(), fileName);
				Assertions.assertEquals(Arrays.asList("id", "text", "amount", "day", "created", "flag", "color"), reader.getSchema().getColumnNames());
				for (int i = 0; i < 100; i++) {
					final Map<String, Object> row = reader.readNextRowAsMap();
					Assertions.assertEquals(Long.valueOf(i), row.get("id"));
					Assertions.assertEquals(i % 5 == 0 ? null : "Text " + i + " äöü", row.get("text"));
					Assertions.assertEquals(new BigDecimal(i * 125 - 5000).movePointLeft(2), row.get("amount"));
					Assertions.assertEquals(LocalDate.of(2026, 1, 1).plusDays(i), row.get("day"));
					Assertions.assertEquals(LocalDateTime.of(2026, 12, 1, 12, 0).plusMinutes(i), row.get("created"));
					Assertions.assertEquals(Boolean.valueOf(i % 3 == 0), row.get("flag"));
					Assertions.assertEquals(new String[] { "red", "green", "blue" }[i % 3], row.get("color"));
				}
				Assertions.assertNull(reader.readNextRow());
			}
		}
	}

	@Test
	public void testCopyFileWithReadSchema() throws Exception {
		// A schema read from a file of another writer can be used to write a new file
		final byte[] source = readResource("pyarrow_int96.parquet");
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		try (ParquetReader reader = new ParquetReader(source); ParquetWriter writer = new ParquetWriter(output, reader.getSchema())) {
			List<Object> row;
			while ((row = reader.readNextRow()) != null) {
				writer.writeValues(row);
			}
		}
		try (ParquetReader reader = new ParquetReader(output.toByteArray())) {
			Assertions.assertEquals(100, reader.readAll().size());
		}
	}

	@Test
	public void testInvalidData() throws Exception {
		Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(new byte[0]));
		Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader("no parquet data at all".getBytes()));

		final byte[] data = writeAllTypes(100, new ParquetFormat());
		// Truncated file
		Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(Arrays.copyOf(data, data.length - 10)));

		// Damaged page data: an exception, but never an endless loop or an unexpected exception type
		final byte[] damaged = data.clone();
		for (int i = 100; i < 300; i++) {
			damaged[i] = (byte) 0xFF;
		}
		try (ParquetReader reader = new ParquetReader(damaged)) {
			Assertions.assertThrows(ParquetDataException.class, () -> reader.readAll());
		}
	}

	private static byte[] readResource(final String fileName) throws Exception {
		try (InputStream inputStream = ParquetReaderTest.class.getResourceAsStream("/" + fileName)) {
			Assertions.assertNotNull(inputStream, "Missing test resource " + fileName);
			return inputStream.readAllBytes();
		}
	}
}
