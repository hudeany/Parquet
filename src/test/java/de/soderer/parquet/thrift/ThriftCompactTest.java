package de.soderer.parquet.thrift;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import de.soderer.parquet.metadata.ColumnChunk;
import de.soderer.parquet.metadata.ColumnMetaData;
import de.soderer.parquet.metadata.CompressionCodec;
import de.soderer.parquet.metadata.ConvertedType;
import de.soderer.parquet.metadata.Encoding;
import de.soderer.parquet.metadata.FieldRepetitionType;
import de.soderer.parquet.metadata.FileMetaData;
import de.soderer.parquet.metadata.KeyValue;
import de.soderer.parquet.metadata.LogicalType;
import de.soderer.parquet.metadata.PageHeader;
import de.soderer.parquet.metadata.PageType;
import de.soderer.parquet.metadata.PhysicalType;
import de.soderer.parquet.metadata.RowGroup;
import de.soderer.parquet.metadata.SchemaElement;
import de.soderer.parquet.metadata.Statistics;

@SuppressWarnings("static-method")
public class ThriftCompactTest {
	@Test
	public void testPrimitiveRoundTrip() throws Exception {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		final ThriftCompactWriter writer = new ThriftCompactWriter(output);
		writer.writeStructBegin();
		writer.writeI32Field(1, -1);
		writer.writeI64Field(2, Long.MIN_VALUE);
		writer.writeBoolField(3, true);
		writer.writeBoolField(4, false);
		writer.writeStringField(20, "äöü€");
		writer.writeI8Field(21, (byte) -5);
		writer.writeFieldBegin(22, ThriftType.LIST);
		writer.writeListBegin(ThriftType.I32, 20);
		for (int i = 0; i < 20; i++) {
			writer.writeI32(i * 1000);
		}
		writer.writeStructEnd();

		final ThriftCompactReader reader = new ThriftCompactReader(output.toByteArray());
		reader.readStructBegin();
		Assertions.assertTrue(reader.readFieldBegin());
		Assertions.assertEquals(1, reader.getFieldId());
		Assertions.assertEquals(-1, reader.readI32());
		Assertions.assertTrue(reader.readFieldBegin());
		Assertions.assertEquals(Long.MIN_VALUE, reader.readI64());
		Assertions.assertTrue(reader.readFieldBegin());
		Assertions.assertTrue(reader.readBool());
		Assertions.assertTrue(reader.readFieldBegin());
		Assertions.assertFalse(reader.readBool());
		Assertions.assertTrue(reader.readFieldBegin());
		// Field id delta greater than 15 needs the long form
		Assertions.assertEquals(20, reader.getFieldId());
		Assertions.assertEquals("äöü€", reader.readString());
		Assertions.assertTrue(reader.readFieldBegin());
		Assertions.assertEquals(-5, reader.readI8());
		Assertions.assertTrue(reader.readFieldBegin());
		Assertions.assertEquals(20, reader.readListBegin());
		for (int i = 0; i < 20; i++) {
			Assertions.assertEquals(i * 1000, reader.readI32());
		}
		Assertions.assertFalse(reader.readFieldBegin());
		reader.readStructEnd();
		Assertions.assertEquals(output.size(), reader.getPosition());
	}

	@Test
	public void testSkipUnknownFields() throws Exception {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		final ThriftCompactWriter writer = new ThriftCompactWriter(output);
		writer.writeStructBegin();
		writer.writeStringField(4, "column");
		// Unknown nested struct with a list of structs, as written by newer Parquet versions
		writer.writeFieldBegin(30, ThriftType.STRUCT);
		writer.writeStructBegin();
		writer.writeFieldBegin(1, ThriftType.LIST);
		writer.writeListBegin(ThriftType.STRUCT, 2);
		for (int i = 0; i < 2; i++) {
			writer.writeStructBegin();
			writer.writeBoolField(1, true);
			writer.writeBinaryField(2, new byte[] { 1, 2, 3 });
			writer.writeStructEnd();
		}
		writer.writeStructEnd();
		writer.writeStructEnd();

		final SchemaElement schemaElement = SchemaElement.read(new ThriftCompactReader(output.toByteArray()));
		Assertions.assertEquals("column", schemaElement.name);
	}

	@Test
	public void testSkipAllTypes() throws Exception {
		// Struct with fields of all types, built by hand, read as unknown fields
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		final ThriftCompactWriter writer = new ThriftCompactWriter(output);
		writer.writeStructBegin();
		writer.writeBoolField(1, true);
		writer.writeI8Field(2, (byte) 7);
		writer.writeFieldBegin(3, ThriftType.I16);
		writer.writeI32(-300);
		writer.writeI32Field(4, 123456);
		writer.writeI64Field(5, -123456789012L);
		writer.writeFieldBegin(6, ThriftType.DOUBLE);
		output.write(new byte[] { 0, 0, 0, 0, 0, 0, (byte) 0xF0, 0x3F });
		writer.writeBinaryField(7, new byte[] { 1, 2, 3 });
		// List of booleans (one byte each)
		writer.writeFieldBegin(8, ThriftType.LIST);
		writer.writeListBegin(ThriftType.BOOLEAN_TRUE, 2);
		output.write(1);
		output.write(2);
		// Set of strings with more than 14 elements (long list header)
		writer.writeFieldBegin(9, ThriftType.SET);
		writer.writeListBegin(ThriftType.BINARY, 20);
		for (int i = 0; i < 20; i++) {
			writer.writeString("element" + i);
		}
		// Map of i32 to struct, and an empty map
		writer.writeFieldBegin(10, ThriftType.MAP);
		output.write(2);
		output.write(ThriftType.I32 << 4 | ThriftType.STRUCT);
		for (int i = 0; i < 2; i++) {
			writer.writeI32(i);
			writer.writeStructBegin();
			writer.writeI32Field(1, i);
			writer.writeStructEnd();
		}
		writer.writeFieldBegin(11, ThriftType.MAP);
		output.write(0);
		writer.writeStringField(12, "end");
		writer.writeStructEnd();

		final ThriftCompactReader reader = new ThriftCompactReader(output.toByteArray());
		reader.readStructBegin();
		String end = null;
		while (reader.readFieldBegin()) {
			if (reader.getFieldId() == 6) {
				Assertions.assertEquals(1.0, reader.readDouble());
			} else if (reader.getFieldId() == 12) {
				end = reader.readString();
			} else {
				reader.skip(reader.getFieldType());
			}
		}
		reader.readStructEnd();
		Assertions.assertEquals("end", end);
		Assertions.assertEquals(output.size(), reader.getPosition());

		// Boolean list elements read with readBool
		final ThriftCompactReader listReader = new ThriftCompactReader(new byte[] { 0x21, 1, 2 });
		Assertions.assertEquals(2, listReader.readListBegin());
		Assertions.assertTrue(listReader.readBool());
		Assertions.assertFalse(listReader.readBool());

		Assertions.assertThrows(IOException.class, () -> new ThriftCompactReader(new byte[] { 0 }).skip(13));
		Assertions.assertThrows(IllegalArgumentException.class, () -> new ThriftCompactReader(new byte[2], 1, 5));
		// Varint without end
		Assertions.assertThrows(IOException.class, () -> new ThriftCompactReader(new byte[] { (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80 }).readI32());
		Assertions.assertThrows(IOException.class, () -> new ThriftCompactReader(new byte[] { (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80 }).readI64());
		// Map size beyond the data
		Assertions.assertThrows(IOException.class, () -> new ThriftCompactReader(new byte[] { 0x7F }).skip(ThriftType.MAP));
		// Double beyond the data
		Assertions.assertThrows(IOException.class, () -> new ThriftCompactReader(new byte[] { 1, 2 }).readDouble());
	}

	@Test
	public void testMissingRequiredFields() throws Exception {
		// Empty structs: required fields are missing
		final byte[] emptyStruct = { 0 };
		Assertions.assertThrows(IOException.class, () -> SchemaElement.read(new ThriftCompactReader(emptyStruct)));
		Assertions.assertThrows(IOException.class, () -> KeyValue.read(new ThriftCompactReader(emptyStruct)));
		Assertions.assertThrows(IOException.class, () -> ColumnMetaData.read(new ThriftCompactReader(emptyStruct)));
		Assertions.assertThrows(IOException.class, () -> FileMetaData.read(new ThriftCompactReader(emptyStruct)));
		Assertions.assertEquals(0, RowGroup.read(new ThriftCompactReader(emptyStruct)).numRows);
	}

	@Test
	public void testAllMetadataFields() throws Exception {
		final SchemaElement schemaElement = new SchemaElement();
		schemaElement.name = "c";
		schemaElement.type = PhysicalType.INT32;
		schemaElement.typeLength = 4;
		schemaElement.repetitionType = FieldRepetitionType.REQUIRED;
		schemaElement.numChildren = 0;
		schemaElement.convertedType = ConvertedType.INT_32;
		schemaElement.scale = 1;
		schemaElement.precision = 2;
		schemaElement.fieldId = 99;
		final LogicalType integerType = LogicalType.of(LogicalType.INTEGER);
		integerType.bitWidth = 16;
		integerType.signed = true;
		schemaElement.logicalType = integerType;
		ByteArrayOutputStream output = new ByteArrayOutputStream();
		schemaElement.write(new ThriftCompactWriter(output));
		final SchemaElement readSchemaElement = SchemaElement.read(new ThriftCompactReader(output.toByteArray()));
		Assertions.assertEquals(99, readSchemaElement.fieldId);
		Assertions.assertEquals(16, readSchemaElement.logicalType.bitWidth);
		Assertions.assertTrue(readSchemaElement.logicalType.signed);
		Assertions.assertEquals(2, readSchemaElement.precision);

		final ColumnMetaData columnMetaData = new ColumnMetaData();
		columnMetaData.type = PhysicalType.INT32;
		columnMetaData.pathInSchema.add("c");
		columnMetaData.keyValueMetadata = new java.util.ArrayList<>();
		columnMetaData.keyValueMetadata.add(new KeyValue("k", null));
		columnMetaData.indexPageOffset = 7L;
		columnMetaData.dictionaryPageOffset = 4L;
		columnMetaData.statistics = new Statistics();
		columnMetaData.statistics.min = new byte[] { 1 };
		columnMetaData.statistics.max = new byte[] { 2 };
		columnMetaData.statistics.distinctCount = 5L;
		final ColumnChunk columnChunk = new ColumnChunk();
		columnChunk.filePath = "other.parquet";
		columnChunk.metaData = columnMetaData;
		final RowGroup rowGroup = new RowGroup();
		rowGroup.columns.add(columnChunk);
		rowGroup.fileOffset = 4L;
		rowGroup.totalCompressedSize = 10L;
		output = new ByteArrayOutputStream();
		rowGroup.write(new ThriftCompactWriter(output));
		final RowGroup readRowGroup = RowGroup.read(new ThriftCompactReader(output.toByteArray()));
		final ColumnChunk readColumnChunk = readRowGroup.columns.get(0);
		Assertions.assertEquals("other.parquet", readColumnChunk.filePath);
		Assertions.assertEquals(7L, readColumnChunk.metaData.indexPageOffset);
		Assertions.assertEquals(4L, readColumnChunk.metaData.dictionaryPageOffset);
		Assertions.assertNull(readColumnChunk.metaData.keyValueMetadata.get(0).value);
		Assertions.assertEquals(5L, readColumnChunk.metaData.statistics.distinctCount);
		Assertions.assertArrayEquals(new byte[] { 1 }, readColumnChunk.metaData.statistics.min);
		Assertions.assertEquals(10L, readRowGroup.totalCompressedSize);

		final PageHeader dictionaryPageHeader = new PageHeader();
		dictionaryPageHeader.type = PageType.DICTIONARY_PAGE;
		dictionaryPageHeader.numValues = 3;
		dictionaryPageHeader.dictionarySorted = true;
		dictionaryPageHeader.crc = 42;
		output = new ByteArrayOutputStream();
		dictionaryPageHeader.write(new ThriftCompactWriter(output));
		final PageHeader readDictionaryPageHeader = PageHeader.read(new ThriftCompactReader(output.toByteArray()));
		Assertions.assertEquals(3, readDictionaryPageHeader.numValues);
		Assertions.assertTrue(readDictionaryPageHeader.dictionarySorted);
		Assertions.assertEquals(42, readDictionaryPageHeader.crc);

		final PageHeader dataPageHeader = new PageHeader();
		dataPageHeader.type = PageType.DATA_PAGE;
		dataPageHeader.statistics = new Statistics();
		dataPageHeader.statistics.nullCount = 1L;
		output = new ByteArrayOutputStream();
		dataPageHeader.write(new ThriftCompactWriter(output));
		Assertions.assertEquals(1L, PageHeader.read(new ThriftCompactReader(output.toByteArray())).statistics.nullCount);

		final PageHeader dataPageHeaderV2 = new PageHeader();
		dataPageHeaderV2.type = PageType.DATA_PAGE_V2;
		dataPageHeaderV2.statistics = new Statistics();
		output = new ByteArrayOutputStream();
		dataPageHeaderV2.write(new ThriftCompactWriter(output));
		Assertions.assertNotNull(PageHeader.read(new ThriftCompactReader(output.toByteArray())).statistics);

		final PageHeader indexPageHeader = new PageHeader();
		indexPageHeader.type = PageType.INDEX_PAGE;
		Assertions.assertThrows(IOException.class, () -> indexPageHeader.write(new ThriftCompactWriter(new ByteArrayOutputStream())));

		// Negative page size
		final PageHeader invalidPageHeader = new PageHeader();
		invalidPageHeader.type = PageType.DATA_PAGE;
		invalidPageHeader.compressedPageSize = -1;
		final ByteArrayOutputStream invalidOutput = new ByteArrayOutputStream();
		invalidPageHeader.write(new ThriftCompactWriter(invalidOutput));
		Assertions.assertThrows(IOException.class, () -> PageHeader.read(new ThriftCompactReader(invalidOutput.toByteArray())));

		// Logical types of all kinds survive a round trip, unknown union members are kept as kind
		for (final LogicalType logicalType : new LogicalType[] { LogicalType.time(true, LogicalType.UNIT_NANOS), LogicalType.of(LogicalType.JSON), LogicalType.of(99) }) {
			output = new ByteArrayOutputStream();
			logicalType.write(new ThriftCompactWriter(output));
			final LogicalType readLogicalType = LogicalType.read(new ThriftCompactReader(output.toByteArray()));
			Assertions.assertEquals(logicalType.kind, readLogicalType.kind);
			Assertions.assertEquals(logicalType.unit, readLogicalType.unit);
		}

		// Names of enum values
		Assertions.assertEquals("ZSTD", CompressionCodec.getName(CompressionCodec.ZSTD));
		Assertions.assertEquals("UNKNOWN(99)", CompressionCodec.getName(99));
		Assertions.assertEquals("RLE_DICTIONARY", Encoding.getName(Encoding.RLE_DICTIONARY));
		Assertions.assertEquals("UNKNOWN(1)", Encoding.getName(1));
		Assertions.assertEquals("INT96", PhysicalType.getName(PhysicalType.INT96));
		Assertions.assertEquals("DATA_PAGE_V2", PageType.getName(PageType.DATA_PAGE_V2));
		Assertions.assertEquals("UINT_64", ConvertedType.getName(ConvertedType.UINT_64));
		Assertions.assertEquals("REPEATED", FieldRepetitionType.getName(FieldRepetitionType.REPEATED));
		for (int value = -1; value < 30; value++) {
			Assertions.assertNotNull(CompressionCodec.getName(value));
			Assertions.assertNotNull(ConvertedType.getName(value));
			Assertions.assertNotNull(Encoding.getName(value));
			Assertions.assertNotNull(FieldRepetitionType.getName(value));
			Assertions.assertNotNull(PageType.getName(value));
			Assertions.assertNotNull(PhysicalType.getName(value));
		}
	}

	@Test
	public void testUnusualLogicalTypes() throws Exception {
		// Union member which is no struct, unknown fields within DECIMAL, TIME and INTEGER, TIME unit which is no struct
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		final ThriftCompactWriter writer = new ThriftCompactWriter(output);
		writer.writeStructBegin();
		writer.writeI32Field(1, 5);
		writer.writeStructEnd();
		Assertions.assertEquals(1, LogicalType.read(new ThriftCompactReader(output.toByteArray())).kind);

		for (final int kind : new int[] { LogicalType.DECIMAL, LogicalType.TIME, LogicalType.INTEGER }) {
			final ByteArrayOutputStream unionOutput = new ByteArrayOutputStream();
			final ThriftCompactWriter unionWriter = new ThriftCompactWriter(unionOutput);
			unionWriter.writeStructBegin();
			unionWriter.writeFieldBegin(kind, ThriftType.STRUCT);
			unionWriter.writeStructBegin();
			unionWriter.writeI32Field(2, 7);
			unionWriter.writeI32Field(9, 1);
			unionWriter.writeStructEnd();
			unionWriter.writeStructEnd();
			final LogicalType logicalType = LogicalType.read(new ThriftCompactReader(unionOutput.toByteArray()));
			Assertions.assertEquals(kind, logicalType.kind);
		}

		// Statistics and key value metadata of FileMetaData and ColumnMetaData with unknown fields are skipped
		final ByteArrayOutputStream statisticsOutput = new ByteArrayOutputStream();
		final ThriftCompactWriter statisticsWriter = new ThriftCompactWriter(statisticsOutput);
		statisticsWriter.writeStructBegin();
		statisticsWriter.writeBoolField(7, true);
		statisticsWriter.writeStructEnd();
		Assertions.assertNull(Statistics.read(new ThriftCompactReader(statisticsOutput.toByteArray())).nullCount);
		Assertions.assertNull(ColumnChunk.read(new ThriftCompactReader(statisticsOutput.toByteArray())).metaData);
		Assertions.assertThrows(IOException.class, () -> KeyValue.read(new ThriftCompactReader(statisticsOutput.toByteArray())));
	}

	@Test
	public void testFileMetaDataRoundTrip() throws Exception {
		final FileMetaData fileMetaData = new FileMetaData();
		fileMetaData.numRows = 12345678901L;
		fileMetaData.createdBy = "test";

		final SchemaElement root = new SchemaElement();
		root.name = "schema";
		root.numChildren = 1;
		fileMetaData.schema.add(root);

		final SchemaElement column = new SchemaElement();
		column.name = "amount";
		column.type = PhysicalType.FIXED_LEN_BYTE_ARRAY;
		column.typeLength = 13;
		column.repetitionType = FieldRepetitionType.OPTIONAL;
		column.convertedType = ConvertedType.DECIMAL;
		column.precision = 30;
		column.scale = 5;
		column.logicalType = LogicalType.decimal(30, 5);
		fileMetaData.schema.add(column);

		final ColumnMetaData columnMetaData = new ColumnMetaData();
		columnMetaData.type = PhysicalType.FIXED_LEN_BYTE_ARRAY;
		columnMetaData.encodings.add(Encoding.PLAIN);
		columnMetaData.encodings.add(Encoding.RLE);
		columnMetaData.pathInSchema.add("amount");
		columnMetaData.codec = CompressionCodec.GZIP;
		columnMetaData.numValues = 42;
		columnMetaData.totalUncompressedSize = 1000;
		columnMetaData.totalCompressedSize = 500;
		columnMetaData.dataPageOffset = 4;
		columnMetaData.statistics = new Statistics();
		columnMetaData.statistics.nullCount = 7L;
		columnMetaData.statistics.minValue = new byte[] { 1 };
		columnMetaData.statistics.maxValue = new byte[] { 2 };

		final ColumnChunk columnChunk = new ColumnChunk();
		columnChunk.fileOffset = 4;
		columnChunk.metaData = columnMetaData;

		final RowGroup rowGroup = new RowGroup();
		rowGroup.columns.add(columnChunk);
		rowGroup.numRows = 42;
		rowGroup.totalByteSize = 1000;
		rowGroup.ordinal = 0;
		fileMetaData.rowGroups.add(rowGroup);

		fileMetaData.keyValueMetadata = new java.util.ArrayList<>();
		fileMetaData.keyValueMetadata.add(new KeyValue("key", "value"));
		fileMetaData.columnOrders = new java.util.ArrayList<>();
		fileMetaData.columnOrders.add(FileMetaData.COLUMN_ORDER_TYPE_DEFINED);

		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		fileMetaData.write(new ThriftCompactWriter(output));

		final FileMetaData readFileMetaData = FileMetaData.read(new ThriftCompactReader(output.toByteArray()));
		Assertions.assertEquals(12345678901L, readFileMetaData.numRows);
		Assertions.assertEquals("test", readFileMetaData.createdBy);
		Assertions.assertEquals(2, readFileMetaData.schema.size());
		final SchemaElement readColumn = readFileMetaData.schema.get(1);
		Assertions.assertEquals("amount", readColumn.name);
		Assertions.assertEquals(13, readColumn.typeLength);
		Assertions.assertEquals(LogicalType.DECIMAL, readColumn.logicalType.kind);
		Assertions.assertEquals(30, readColumn.logicalType.precision);
		Assertions.assertEquals(5, readColumn.logicalType.scale);
		final ColumnMetaData readColumnMetaData = readFileMetaData.rowGroups.get(0).columns.get(0).metaData;
		Assertions.assertEquals(CompressionCodec.GZIP, readColumnMetaData.codec);
		Assertions.assertEquals(2, readColumnMetaData.encodings.size());
		Assertions.assertEquals(7L, readColumnMetaData.statistics.nullCount);
		Assertions.assertArrayEquals(new byte[] { 2 }, readColumnMetaData.statistics.maxValue);
		Assertions.assertEquals("value", readFileMetaData.keyValueMetadata.get(0).value);
		Assertions.assertEquals(FileMetaData.COLUMN_ORDER_TYPE_DEFINED, readFileMetaData.columnOrders.get(0));
	}

	@Test
	public void testTimestampLogicalTypeRoundTrip() throws Exception {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		LogicalType.timestamp(true, LogicalType.UNIT_MICROS).write(new ThriftCompactWriter(output));
		final LogicalType logicalType = LogicalType.read(new ThriftCompactReader(output.toByteArray()));
		Assertions.assertEquals(LogicalType.TIMESTAMP, logicalType.kind);
		Assertions.assertTrue(logicalType.adjustedToUtc);
		Assertions.assertEquals(LogicalType.UNIT_MICROS, logicalType.unit);
	}

	@Test
	public void testPageHeaderRoundTrip() throws Exception {
		final PageHeader pageHeader = new PageHeader();
		pageHeader.type = PageType.DATA_PAGE_V2;
		pageHeader.uncompressedPageSize = 100;
		pageHeader.compressedPageSize = 80;
		pageHeader.numValues = 10;
		pageHeader.numNulls = 2;
		pageHeader.numRows = 10;
		pageHeader.encoding = Encoding.DELTA_BINARY_PACKED;
		pageHeader.definitionLevelsByteLength = 3;
		pageHeader.compressed = false;

		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		pageHeader.write(new ThriftCompactWriter(output));
		final PageHeader readPageHeader = PageHeader.read(new ThriftCompactReader(output.toByteArray()));
		Assertions.assertEquals(PageType.DATA_PAGE_V2, readPageHeader.type);
		Assertions.assertEquals(80, readPageHeader.compressedPageSize);
		Assertions.assertEquals(2, readPageHeader.numNulls);
		Assertions.assertEquals(Encoding.DELTA_BINARY_PACKED, readPageHeader.encoding);
		Assertions.assertEquals(3, readPageHeader.definitionLevelsByteLength);
		Assertions.assertFalse(readPageHeader.compressed);
	}

	@Test
	public void testInvalidData() {
		// Truncated data
		Assertions.assertThrows(IOException.class, () -> FileMetaData.read(new ThriftCompactReader(new byte[] { 0x15 })));
		// List claims more elements than bytes are available
		Assertions.assertThrows(IOException.class, () -> {
			final ThriftCompactReader reader = new ThriftCompactReader(new byte[] { (byte) 0xF5, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x07 });
			reader.readListBegin();
		});
		// Binary length beyond the data
		Assertions.assertThrows(IOException.class, () -> new ThriftCompactReader(new byte[] { 0x7F, 0x01 }).readBinary());
		// Deeply nested structs
		final byte[] nested = new byte[200];
		java.util.Arrays.fill(nested, (byte) 0x1C);
		Assertions.assertThrows(IOException.class, () -> new ThriftCompactReader(nested).skip(ThriftType.STRUCT));
	}
}
