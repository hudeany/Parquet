package de.soderer.parquet;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import de.soderer.parquet.metadata.ConvertedType;
import de.soderer.parquet.metadata.LogicalType;
import de.soderer.parquet.metadata.PhysicalType;
import de.soderer.parquet.metadata.SchemaElement;

@SuppressWarnings("static-method")
public class ParquetTypeTest {
	private static SchemaElement element(final int physicalType, final Integer typeLength, final LogicalType logicalType, final Integer convertedType) {
		final SchemaElement schemaElement = new SchemaElement();
		schemaElement.name = "column";
		schemaElement.type = physicalType;
		schemaElement.typeLength = typeLength;
		schemaElement.logicalType = logicalType;
		schemaElement.convertedType = convertedType;
		return schemaElement;
	}

	private static ParquetType fromLogical(final int physicalType, final LogicalType logicalType) {
		return ParquetType.fromSchemaElement(element(physicalType, null, logicalType, null));
	}

	private static ParquetType fromConverted(final int physicalType, final int convertedType) {
		return ParquetType.fromSchemaElement(element(physicalType, null, null, convertedType));
	}

	private static LogicalType integer(final int bitWidth, final boolean signed) {
		final LogicalType logicalType = LogicalType.of(LogicalType.INTEGER);
		logicalType.bitWidth = bitWidth;
		logicalType.signed = signed;
		return logicalType;
	}

	@Test
	public void testPhysicalTypes() {
		Assertions.assertEquals(ParquetType.BOOLEAN, ParquetType.fromSchemaElement(element(PhysicalType.BOOLEAN, null, null, null)));
		Assertions.assertEquals(ParquetType.INT32, ParquetType.fromSchemaElement(element(PhysicalType.INT32, null, null, null)));
		Assertions.assertEquals(ParquetType.INT64, ParquetType.fromSchemaElement(element(PhysicalType.INT64, null, null, null)));
		Assertions.assertEquals(ParquetType.TIMESTAMP_NANOS, ParquetType.fromSchemaElement(element(PhysicalType.INT96, null, null, null)));
		Assertions.assertEquals(ParquetType.FLOAT, ParquetType.fromSchemaElement(element(PhysicalType.FLOAT, null, null, null)));
		Assertions.assertEquals(ParquetType.DOUBLE, ParquetType.fromSchemaElement(element(PhysicalType.DOUBLE, null, null, null)));
		Assertions.assertEquals(ParquetType.BINARY, ParquetType.fromSchemaElement(element(PhysicalType.BYTE_ARRAY, null, null, null)));
		final ParquetType fixed = ParquetType.fromSchemaElement(element(PhysicalType.FIXED_LEN_BYTE_ARRAY, 12, null, null));
		Assertions.assertEquals(ParquetType.Kind.BINARY, fixed.getKind());
		Assertions.assertEquals(12, fixed.getTypeLength());
		Assertions.assertSame(fixed, fixed.toWritableType());
		Assertions.assertThrows(IllegalArgumentException.class, () -> ParquetType.fromSchemaElement(element(99, null, null, null)));
	}

	@Test
	public void testLogicalTypes() {
		Assertions.assertEquals(ParquetType.STRING, fromLogical(PhysicalType.BYTE_ARRAY, LogicalType.of(LogicalType.STRING)));
		Assertions.assertEquals(ParquetType.STRING, fromLogical(PhysicalType.BYTE_ARRAY, LogicalType.of(LogicalType.ENUM)));
		Assertions.assertEquals(ParquetType.STRING, fromLogical(PhysicalType.BYTE_ARRAY, LogicalType.of(LogicalType.JSON)));
		Assertions.assertEquals(ParquetType.BINARY, fromLogical(PhysicalType.BYTE_ARRAY, LogicalType.of(LogicalType.BSON)));
		Assertions.assertEquals(ParquetType.decimal(10, 2), fromLogical(PhysicalType.BYTE_ARRAY, LogicalType.decimal(10, 2)));
		Assertions.assertEquals(ParquetType.decimal(5, 1), fromLogical(PhysicalType.INT32, LogicalType.decimal(5, 1)));
		Assertions.assertEquals(ParquetType.DATE, fromLogical(PhysicalType.INT32, LogicalType.of(LogicalType.DATE)));
		Assertions.assertEquals(ParquetType.TIME_MILLIS, fromLogical(PhysicalType.INT32, LogicalType.time(true, LogicalType.UNIT_MILLIS)));
		Assertions.assertEquals(ParquetType.TIME_MICROS, fromLogical(PhysicalType.INT64, LogicalType.time(true, LogicalType.UNIT_MICROS)));
		Assertions.assertEquals(ParquetType.TIME_NANOS, fromLogical(PhysicalType.INT64, LogicalType.time(false, LogicalType.UNIT_NANOS)));
		Assertions.assertEquals(ParquetType.TIMESTAMP_MILLIS, fromLogical(PhysicalType.INT64, LogicalType.timestamp(false, LogicalType.UNIT_MILLIS)));
		Assertions.assertEquals(ParquetType.TIMESTAMP_MILLIS_UTC, fromLogical(PhysicalType.INT64, LogicalType.timestamp(true, LogicalType.UNIT_MILLIS)));
		Assertions.assertEquals(ParquetType.TIMESTAMP_MICROS, fromLogical(PhysicalType.INT64, LogicalType.timestamp(false, LogicalType.UNIT_MICROS)));
		Assertions.assertEquals(ParquetType.TIMESTAMP_MICROS_UTC, fromLogical(PhysicalType.INT64, LogicalType.timestamp(true, LogicalType.UNIT_MICROS)));
		Assertions.assertEquals(ParquetType.TIMESTAMP_NANOS, fromLogical(PhysicalType.INT64, LogicalType.timestamp(false, LogicalType.UNIT_NANOS)));
		Assertions.assertEquals(ParquetType.TIMESTAMP_NANOS_UTC, fromLogical(PhysicalType.INT64, LogicalType.timestamp(true, LogicalType.UNIT_NANOS)));
		Assertions.assertEquals(ParquetType.INT32, fromLogical(PhysicalType.INT32, integer(8, true)));
		Assertions.assertEquals(ParquetType.INT32, fromLogical(PhysicalType.INT32, integer(16, false)));
		Assertions.assertEquals(ParquetType.INT64, fromLogical(PhysicalType.INT32, integer(32, false)));
		Assertions.assertEquals(ParquetType.INT64, fromLogical(PhysicalType.INT64, integer(64, true)));
		Assertions.assertEquals(ParquetType.decimal(20, 0), fromLogical(PhysicalType.INT64, integer(64, false)));
		Assertions.assertEquals(ParquetType.UUID, ParquetType.fromSchemaElement(element(PhysicalType.FIXED_LEN_BYTE_ARRAY, 16, LogicalType.of(LogicalType.UUID), null)));
		Assertions.assertEquals(ParquetType.FLOAT, ParquetType.fromSchemaElement(element(PhysicalType.FIXED_LEN_BYTE_ARRAY, 2, LogicalType.of(LogicalType.FLOAT16), null)));
		Assertions.assertEquals(ParquetType.INT32, fromLogical(PhysicalType.INT32, LogicalType.of(LogicalType.UNKNOWN)));

		// Invalid combinations fall back to the physical type
		Assertions.assertEquals(ParquetType.INT32, fromLogical(PhysicalType.INT32, LogicalType.of(LogicalType.STRING)));
		Assertions.assertEquals(ParquetType.BINARY, fromLogical(PhysicalType.BYTE_ARRAY, LogicalType.of(LogicalType.DATE)));
		Assertions.assertEquals(ParquetType.INT32, fromLogical(PhysicalType.INT32, LogicalType.time(false, LogicalType.UNIT_NANOS)));
		Assertions.assertEquals(ParquetType.INT32, fromLogical(PhysicalType.INT32, LogicalType.timestamp(false, LogicalType.UNIT_MILLIS)));
		Assertions.assertEquals(ParquetType.INT64, fromLogical(PhysicalType.INT64, LogicalType.timestamp(false, 9)));
		Assertions.assertEquals(ParquetType.DOUBLE, fromLogical(PhysicalType.DOUBLE, integer(32, true)));
		Assertions.assertEquals(ParquetType.INT64, fromLogical(PhysicalType.INT64, LogicalType.decimal(0, 0)));
		Assertions.assertEquals(ParquetType.FLOAT, fromLogical(PhysicalType.FLOAT, LogicalType.decimal(5, 2)));
		Assertions.assertEquals(ParquetType.BINARY, fromLogical(PhysicalType.BYTE_ARRAY, LogicalType.of(LogicalType.UUID)));
		Assertions.assertEquals(ParquetType.BINARY, fromLogical(PhysicalType.BYTE_ARRAY, LogicalType.of(LogicalType.FLOAT16)));
		Assertions.assertEquals(ParquetType.INT64, fromLogical(PhysicalType.INT64, LogicalType.of(LogicalType.DATE)));
	}

	@Test
	public void testConvertedTypes() {
		Assertions.assertEquals(ParquetType.STRING, fromConverted(PhysicalType.BYTE_ARRAY, ConvertedType.UTF8));
		Assertions.assertEquals(ParquetType.STRING, fromConverted(PhysicalType.BYTE_ARRAY, ConvertedType.ENUM));
		Assertions.assertEquals(ParquetType.STRING, fromConverted(PhysicalType.BYTE_ARRAY, ConvertedType.JSON));
		Assertions.assertEquals(ParquetType.INT32, fromConverted(PhysicalType.INT32, ConvertedType.UTF8));
		Assertions.assertEquals(ParquetType.DATE, fromConverted(PhysicalType.INT32, ConvertedType.DATE));
		Assertions.assertEquals(ParquetType.INT64, fromConverted(PhysicalType.INT64, ConvertedType.DATE));
		Assertions.assertEquals(ParquetType.TIME_MILLIS, fromConverted(PhysicalType.INT32, ConvertedType.TIME_MILLIS));
		Assertions.assertEquals(ParquetType.INT64, fromConverted(PhysicalType.INT64, ConvertedType.TIME_MILLIS));
		Assertions.assertEquals(ParquetType.TIME_MICROS, fromConverted(PhysicalType.INT64, ConvertedType.TIME_MICROS));
		Assertions.assertEquals(ParquetType.INT32, fromConverted(PhysicalType.INT32, ConvertedType.TIME_MICROS));
		Assertions.assertEquals(ParquetType.TIMESTAMP_MILLIS_UTC, fromConverted(PhysicalType.INT64, ConvertedType.TIMESTAMP_MILLIS));
		Assertions.assertEquals(ParquetType.TIMESTAMP_MICROS_UTC, fromConverted(PhysicalType.INT64, ConvertedType.TIMESTAMP_MICROS));
		Assertions.assertEquals(ParquetType.INT32, fromConverted(PhysicalType.INT32, ConvertedType.TIMESTAMP_MILLIS));
		Assertions.assertEquals(ParquetType.INT32, fromConverted(PhysicalType.INT32, ConvertedType.TIMESTAMP_MICROS));
		Assertions.assertEquals(ParquetType.INT32, fromConverted(PhysicalType.INT32, ConvertedType.INT_8));
		Assertions.assertEquals(ParquetType.INT32, fromConverted(PhysicalType.INT32, ConvertedType.INT_16));
		Assertions.assertEquals(ParquetType.INT32, fromConverted(PhysicalType.INT32, ConvertedType.INT_32));
		Assertions.assertEquals(ParquetType.INT64, fromConverted(PhysicalType.INT64, ConvertedType.INT_64));
		Assertions.assertEquals(ParquetType.INT32, fromConverted(PhysicalType.INT32, ConvertedType.UINT_8));
		Assertions.assertEquals(ParquetType.INT32, fromConverted(PhysicalType.INT32, ConvertedType.UINT_16));
		Assertions.assertEquals(ParquetType.INT64, fromConverted(PhysicalType.INT32, ConvertedType.UINT_32));
		Assertions.assertEquals(ParquetType.decimal(20, 0), fromConverted(PhysicalType.INT64, ConvertedType.UINT_64));
		Assertions.assertEquals(ParquetType.BINARY, fromConverted(PhysicalType.BYTE_ARRAY, ConvertedType.BSON));

		final SchemaElement decimal = element(PhysicalType.FIXED_LEN_BYTE_ARRAY, 9, null, ConvertedType.DECIMAL);
		decimal.precision = 20;
		decimal.scale = 3;
		Assertions.assertEquals(ParquetType.decimal(20, 3), ParquetType.fromSchemaElement(decimal));
		// Decimal without precision falls back to the physical type
		Assertions.assertEquals(ParquetType.Kind.BINARY, ParquetType.fromSchemaElement(element(PhysicalType.FIXED_LEN_BYTE_ARRAY, 9, null, ConvertedType.DECIMAL)).getKind());
	}

	@Test
	public void testWritableTypes() {
		for (final ParquetType type : new ParquetType[] { ParquetType.BOOLEAN, ParquetType.INT32, ParquetType.INT64, ParquetType.FLOAT, ParquetType.DOUBLE, ParquetType.STRING, ParquetType.BINARY, ParquetType.DATE, ParquetType.TIME_MILLIS, ParquetType.TIME_MICROS, ParquetType.TIME_NANOS, ParquetType.TIMESTAMP_MILLIS, ParquetType.TIMESTAMP_MICROS, ParquetType.TIMESTAMP_NANOS, ParquetType.TIMESTAMP_MILLIS_UTC, ParquetType.TIMESTAMP_MICROS_UTC, ParquetType.TIMESTAMP_NANOS_UTC, ParquetType.UUID, ParquetType.decimal(5, 2) }) {
			Assertions.assertEquals(type, type.toWritableType());
		}
		// Unusual physical types of other writers get the standard physical type
		final ParquetType unsigned32 = fromLogical(PhysicalType.INT32, integer(32, false));
		Assertions.assertEquals(PhysicalType.INT64, unsigned32.toWritableType().getPhysicalType());
		final ParquetType decimalByteArray = fromLogical(PhysicalType.BYTE_ARRAY, LogicalType.decimal(25, 2));
		Assertions.assertEquals(PhysicalType.FIXED_LEN_BYTE_ARRAY, decimalByteArray.toWritableType().getPhysicalType());
		final ParquetType int96 = ParquetType.fromSchemaElement(element(PhysicalType.INT96, null, null, null));
		Assertions.assertEquals(PhysicalType.INT64, int96.toWritableType().getPhysicalType());
		final ParquetType float16 = ParquetType.fromSchemaElement(element(PhysicalType.FIXED_LEN_BYTE_ARRAY, 2, LogicalType.of(LogicalType.FLOAT16), null));
		Assertions.assertEquals(PhysicalType.FLOAT, float16.toWritableType().getPhysicalType());
	}

	@Test
	public void testDecimal() {
		Assertions.assertEquals(PhysicalType.INT32, ParquetType.decimal(9, 0).getPhysicalType());
		Assertions.assertEquals(PhysicalType.INT64, ParquetType.decimal(18, 0).getPhysicalType());
		Assertions.assertEquals(PhysicalType.FIXED_LEN_BYTE_ARRAY, ParquetType.decimal(19, 0).getPhysicalType());
		Assertions.assertEquals(9, ParquetType.decimal(19, 0).getTypeLength());
		Assertions.assertEquals(16, ParquetType.decimal(38, 0).getTypeLength());
		Assertions.assertEquals(12, ParquetType.decimal(12, 3).getPrecision());
		Assertions.assertEquals(3, ParquetType.decimal(12, 3).getScale());
		Assertions.assertEquals("DECIMAL(12, 3)", ParquetType.decimal(12, 3).toString());
		Assertions.assertThrows(IllegalArgumentException.class, () -> ParquetType.decimal(0, 0));
		Assertions.assertThrows(IllegalArgumentException.class, () -> ParquetType.decimal(5, -1));
		Assertions.assertThrows(IllegalArgumentException.class, () -> ParquetType.decimal(5, 6));
	}

	@Test
	public void testEqualsAndHashCode() {
		Assertions.assertEquals(ParquetType.decimal(12, 3), ParquetType.decimal(12, 3));
		Assertions.assertEquals(ParquetType.decimal(12, 3).hashCode(), ParquetType.decimal(12, 3).hashCode());
		Assertions.assertNotEquals(ParquetType.decimal(12, 3), ParquetType.decimal(12, 2));
		Assertions.assertNotEquals(ParquetType.INT32, ParquetType.INT64);
		Assertions.assertNotEquals(ParquetType.INT32, "INT32");
		Assertions.assertEquals(ParquetType.INT32, ParquetType.INT32);
		Assertions.assertEquals("TIMESTAMP_MICROS_UTC", ParquetType.TIMESTAMP_MICROS_UTC.toString());
	}

	@Test
	public void testSchemaAndColumn() {
		Assertions.assertThrows(IllegalArgumentException.class, () -> new ParquetColumn(null, ParquetType.INT32, true));
		Assertions.assertThrows(IllegalArgumentException.class, () -> new ParquetColumn("", ParquetType.INT32, true));
		Assertions.assertThrows(IllegalArgumentException.class, () -> new ParquetColumn("a", null, true));
		Assertions.assertThrows(IllegalArgumentException.class, () -> new ParquetSchema().withColumn((ParquetColumn) null));
		final ParquetSchema schema = new ParquetSchema().withColumn(new ParquetColumn("a", ParquetType.INT32, false)).withColumn("b", ParquetType.STRING);
		Assertions.assertEquals(2, schema.size());
		Assertions.assertEquals("a INT32 NOT NULL", schema.getColumn("a").toString());
		Assertions.assertEquals("b STRING", schema.getColumn("b").toString());
		Assertions.assertThrows(UnsupportedOperationException.class, () -> schema.getColumns().clear());
	}

	@Test
	public void testFormat() {
		final ParquetFormat format = new ParquetFormat();
		Assertions.assertEquals(ParquetCompression.SNAPPY, format.getCompression());
		Assertions.assertTrue(format.isDictionaryEncoding());
		Assertions.assertEquals(ParquetFormat.DEFAULT_PAGE_SIZE, format.getPageSize());
		Assertions.assertEquals(ParquetFormat.DEFAULT_ROW_GROUP_SIZE, format.getRowGroupSize());
		Assertions.assertEquals(ParquetFormat.DEFAULT_DICTIONARY_PAGE_SIZE, format.getDictionaryPageSize());
		Assertions.assertEquals(ParquetWriter.DEFAULT_CREATED_BY, format.getCreatedBy());
		Assertions.assertThrows(IllegalArgumentException.class, () -> format.setRowGroupSize(0));
		Assertions.assertThrows(IllegalArgumentException.class, () -> format.setRowGroupSize(ParquetFormat.MAX_ROW_GROUP_SIZE + 1));
		Assertions.assertThrows(IllegalArgumentException.class, () -> format.setPageSize(0));
		Assertions.assertThrows(IllegalArgumentException.class, () -> format.setDictionaryPageSize(0));
		Assertions.assertThrows(IllegalArgumentException.class, () -> format.setKeyValueMetadata(null, "x"));
		format.setCreatedBy(null);
		Assertions.assertNull(format.getCreatedBy());
		Assertions.assertEquals(CompressionCodecName.ZSTD, ParquetCompression.ZSTD.getCodec());
	}

	/** Codec ids of the Parquet specification. */
	private static final class CompressionCodecName {
		static final int ZSTD = 6;
	}
}
