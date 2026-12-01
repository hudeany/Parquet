package de.soderer.parquet;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Reads the same data written by pyarrow with different encodings, compressions and page formats. All variants must
 * yield the same values.
 */
@SuppressWarnings("static-method")
public class ParquetVariantsTest {
	private static final String[] VARIANTS = {
			"variant_v1_dict_snappy.parquet",
			"variant_v1_plain_gzip.parquet",
			"variant_v2_dict_zstd.parquet",
			"variant_v2_plain_lz4.parquet",
			"variant_v2_delta_none.parquet",
			"variant_int96_legacy.parquet"
	};

	@Test
	public void testSchema() throws Exception {
		try (ParquetReader reader = new ParquetReader(readResource("variant_v1_dict_snappy.parquet"))) {
			final ParquetSchema schema = reader.getSchema();
			Assertions.assertEquals(300, reader.getRowCount());
			Assertions.assertEquals(ParquetType.INT32, schema.getColumn("i8").getType());
			Assertions.assertEquals(ParquetType.INT32, schema.getColumn("u16").getType());
			Assertions.assertEquals(ParquetType.INT64, schema.getColumn("u32").getType());
			Assertions.assertEquals(ParquetType.decimal(20, 0), schema.getColumn("u64").getType());
			Assertions.assertEquals(ParquetType.FLOAT, schema.getColumn("f16").getType());
			Assertions.assertEquals(ParquetType.decimal(38, 10), schema.getColumn("dec38").getType());
			Assertions.assertEquals(ParquetType.STRING, schema.getColumn("ls").getType());
			Assertions.assertEquals(ParquetType.BINARY, schema.getColumn("fbin").getType());
			Assertions.assertEquals(ParquetType.TIME_MILLIS, schema.getColumn("t32").getType());
			Assertions.assertEquals(ParquetType.TIME_MICROS, schema.getColumn("t64us").getType());
			Assertions.assertEquals(ParquetType.TIME_NANOS, schema.getColumn("t64ns").getType());
			Assertions.assertEquals(ParquetType.TIMESTAMP_NANOS, schema.getColumn("tsns").getType());
			Assertions.assertEquals(ParquetType.TIMESTAMP_MICROS_UTC, schema.getColumn("tsusz").getType());
			Assertions.assertEquals(ParquetType.TIMESTAMP_NANOS_UTC, schema.getColumn("tsnsz").getType());
			Assertions.assertEquals(ParquetType.UUID, schema.getColumn("uid").getType());
			Assertions.assertEquals(ParquetType.STRING, schema.getColumn("dict").getType());
			Assertions.assertTrue(schema.getColumn("allnull").isNullable());
			// pyarrow writes all columns as OPTIONAL
			Assertions.assertTrue(schema.getColumn("id").isNullable());
			Assertions.assertNull(schema.getColumn("unknown"));
			Assertions.assertNotNull(reader.getCreatedBy());
			Assertions.assertTrue(schema.toString().contains("id INT64"));
		}

		try (ParquetReader reader = new ParquetReader(readResource("variant_int96_legacy.parquet"))) {
			// INT96 timestamps are read as local date times
			Assertions.assertEquals(ParquetType.TIMESTAMP_NANOS, reader.getSchema().getColumn("tsusz").getType());
			Assertions.assertEquals(ParquetType.decimal(9, 2), reader.getSchema().getColumn("dec9").getType());
		}
	}

	@Test
	public void testAllVariantsHaveTheSameValues() throws Exception {
		final List<Map<String, Object>> expectedRows = readRows("variant_v1_dict_snappy.parquet");
		Assertions.assertEquals(300, expectedRows.size());

		for (final String variant : VARIANTS) {
			final List<Map<String, Object>> rows = readRows(variant);
			Assertions.assertEquals(expectedRows.size(), rows.size(), variant);
			for (int i = 0; i < rows.size(); i++) {
				for (final Map.Entry<String, Object> entry : rows.get(i).entrySet()) {
					final Object expected = normalize(expectedRows.get(i).get(entry.getKey()));
					final Object actual = normalize(entry.getValue());
					Assertions.assertEquals(expected, actual, variant + ", row " + i + ", column " + entry.getKey());
				}
			}
		}
	}

	@Test
	public void testValues() throws Exception {
		final List<Map<String, Object>> rows = readRows("variant_v2_dict_zstd.parquet");
		final Map<String, Object> first = rows.get(0);
		Assertions.assertEquals(Long.valueOf(0), first.get("id"));
		Assertions.assertEquals(Boolean.TRUE, first.get("b"));
		Assertions.assertEquals(Integer.valueOf(71), first.get("i8"));
		Assertions.assertNull(first.get("i16"));
		Assertions.assertEquals(Integer.valueOf(7437), first.get("u16"));
		Assertions.assertEquals(new BigDecimal("17303126969489273544"), first.get("u64"));
		Assertions.assertEquals(Float.valueOf(0.0f), first.get("f16"));
		Assertions.assertEquals(Double.valueOf(-0.0), first.get("f64"));
		Assertions.assertEquals(new BigDecimal("-9626878.88"), first.get("dec9"));
		Assertions.assertEquals(new BigDecimal("3606419240839146853468922745.0000000000"), first.get("dec38"));
		Assertions.assertEquals("a0", first.get("s"));
		Assertions.assertEquals("large0", first.get("ls"));
		Assertions.assertArrayEquals(new byte[] { 0, 7, 9 }, (byte[]) first.get("fbin"));
		Assertions.assertEquals(LocalDate.of(1935, 8, 29), first.get("d"));
		Assertions.assertEquals(LocalTime.parse("11:00:24.171"), first.get("t32"));
		Assertions.assertEquals(LocalTime.parse("09:01:05.567648"), first.get("t64us"));
		Assertions.assertEquals(LocalTime.parse("07:30:07.525338392"), first.get("t64ns"));
		Assertions.assertEquals(LocalDateTime.parse("1950-10-09T04:40:51.546"), first.get("tsms"));
		Assertions.assertEquals(LocalDateTime.parse("1949-03-30T09:42:53.299466378"), first.get("tsns"));
		Assertions.assertEquals(Instant.parse("1991-04-10T21:19:24.765865Z"), first.get("tsusz"));
		Assertions.assertEquals(Instant.parse("2053-06-12T02:32:49.423306051Z"), first.get("tsnsz"));
		Assertions.assertEquals(UUID.fromString("5120ef0b-c29e-4ad2-d786-83ba89a753df"), first.get("uid"));
		Assertions.assertEquals("red", first.get("dict"));
		Assertions.assertNull(first.get("allnull"));

		for (int i = 0; i < rows.size(); i++) {
			Assertions.assertEquals(Long.valueOf(i), rows.get(i).get("id"));
			Assertions.assertNull(rows.get(i).get("allnull"));
			final Float f16 = (Float) rows.get(i).get("f16");
			Assertions.assertTrue(f16 == null || Arrays.asList(1.5f, -2.25f, 0.0f, 65504.0f, Float.POSITIVE_INFINITY).contains(f16) || Math.abs(f16 - 0.0001f) < 0.000001f || Math.abs(f16 - 6e-8f) < 1e-8f, "f16: " + f16);
		}

		final List<Map<String, Object>> legacyRows = readRows("variant_format_1_0.parquet");
		Assertions.assertEquals(300, legacyRows.size());
		Assertions.assertEquals("a0", legacyRows.get(0).get("s"));
		Assertions.assertEquals(new BigDecimal("-9626878.88"), legacyRows.get(0).get("dec9"));
	}

	@Test
	public void testCopyWithAllCompressions() throws Exception {
		// The schema read from pyarrow data (unsigned integers, FLOAT16, INT96, fixed length binary, ...) can be written
		for (final String variant : new String[] { "variant_v1_dict_snappy.parquet", "variant_int96_legacy.parquet" }) {
			final List<Map<String, Object>> expectedRows = readRows(variant);
			for (final ParquetCompression compression : ParquetCompression.values()) {
				for (final boolean dictionary : new boolean[] { true, false }) {
					final ByteArrayOutputStream output = new ByteArrayOutputStream();
					try (ParquetReader reader = new ParquetReader(readResource(variant));
							ParquetWriter writer = new ParquetWriter(output, reader.getSchema(), new ParquetFormat().withCompression(compression).withDictionaryEncoding(dictionary).withPageSize(1000))) {
						Map<String, Object> row;
						while ((row = reader.readNextRowAsMap()) != null) {
							writer.writeValues(row);
						}
					}

					final List<Map<String, Object>> rows = readRows(output.toByteArray());
					Assertions.assertEquals(expectedRows.size(), rows.size());
					for (int i = 0; i < rows.size(); i++) {
						for (final String column : expectedRows.get(i).keySet()) {
							Assertions.assertEquals(normalize(expectedRows.get(i).get(column)), normalize(rows.get(i).get(column)), variant + " " + compression + " " + column);
						}
					}
				}
			}
		}
	}

	@Test
	public void testUnsupportedFiles() throws Exception {
		final ParquetDataException nestedException = Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(readResource("nested.parquet")));
		Assertions.assertEquals("list", nestedException.getColumnName());

		// Encrypted file with encrypted footer (magic bytes "PARE")
		final byte[] encrypted = readResource("pyarrow_zstd.parquet");
		encrypted[encrypted.length - 1] = 'E';
		final ParquetDataException encryptedException = Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(encrypted));
		Assertions.assertTrue(encryptedException.getMessage().contains("Encrypted"));

		// Invalid footer length
		final byte[] invalidFooterLength = readResource("pyarrow_zstd.parquet");
		invalidFooterLength[invalidFooterLength.length - 5] = 0x7F;
		Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(invalidFooterLength));

		// Damaged footer
		final byte[] damagedFooter = readResource("pyarrow_zstd.parquet");
		final int footerLength = (damagedFooter[damagedFooter.length - 8] & 0xFF) | (damagedFooter[damagedFooter.length - 7] & 0xFF) << 8;
		Arrays.fill(damagedFooter, damagedFooter.length - 8 - footerLength, damagedFooter.length - 8 - footerLength + 10, (byte) 0xFF);
		Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(damagedFooter));
	}

	private static Object normalize(final Object value) {
		if (value instanceof byte[]) {
			return Arrays.toString((byte[]) value);
		} else if (value instanceof Instant) {
			// INT96 timestamps are read as local date time
			return LocalDateTime.ofInstant((Instant) value, ZoneOffset.UTC);
		} else if (value instanceof Float && ((Float) value).isNaN() || value instanceof Double && ((Double) value).isNaN()) {
			return "NaN";
		} else {
			return value;
		}
	}

	private static List<Map<String, Object>> readRows(final String fileName) throws Exception {
		return readRows(readResource(fileName));
	}

	private static List<Map<String, Object>> readRows(final byte[] data) throws Exception {
		final List<Map<String, Object>> rows = new ArrayList<>();
		try (ParquetReader reader = new ParquetReader(data)) {
			Map<String, Object> row;
			while ((row = reader.readNextRowAsMap()) != null) {
				rows.add(row);
			}
		}
		return rows;
	}

	static byte[] readResource(final String fileName) throws Exception {
		try (InputStream inputStream = ParquetVariantsTest.class.getResourceAsStream("/" + fileName)) {
			Assertions.assertNotNull(inputStream, "Missing test resource " + fileName);
			return inputStream.readAllBytes();
		}
	}
}
