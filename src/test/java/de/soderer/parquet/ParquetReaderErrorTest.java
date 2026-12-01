package de.soderer.parquet;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import de.soderer.parquet.encoding.RleBitPackingHybridEncoder;
import de.soderer.parquet.metadata.ColumnChunk;
import de.soderer.parquet.metadata.ColumnMetaData;
import de.soderer.parquet.metadata.CompressionCodec;
import de.soderer.parquet.metadata.Encoding;
import de.soderer.parquet.metadata.FieldRepetitionType;
import de.soderer.parquet.metadata.FileMetaData;
import de.soderer.parquet.metadata.PageHeader;
import de.soderer.parquet.metadata.PageType;
import de.soderer.parquet.metadata.PhysicalType;
import de.soderer.parquet.metadata.RowGroup;
import de.soderer.parquet.metadata.SchemaElement;
import de.soderer.parquet.thrift.ThriftCompactWriter;

/**
 * Reads handmade files with invalid or unusual pages and metadata.
 */
@SuppressWarnings("static-method")
public class ParquetReaderErrorTest {
	/**
	 * Builds a file with one column and one row group, whose column chunk consists of the given bytes.
	 */
	private static byte[] buildFile(final int physicalType, final Integer typeLength, final boolean nullable, final long rowCount, final byte[] chunk, final Consumer<FileMetaData> modifier) throws IOException {
		final FileMetaData fileMetaData = new FileMetaData();
		final SchemaElement root = new SchemaElement();
		root.name = "schema";
		root.numChildren = 1;
		fileMetaData.schema.add(root);
		final SchemaElement column = new SchemaElement();
		column.name = "c";
		column.type = physicalType;
		column.typeLength = typeLength;
		column.repetitionType = nullable ? FieldRepetitionType.OPTIONAL : FieldRepetitionType.REQUIRED;
		fileMetaData.schema.add(column);

		final ColumnMetaData metaData = new ColumnMetaData();
		metaData.type = physicalType;
		metaData.pathInSchema.add("c");
		metaData.codec = CompressionCodec.UNCOMPRESSED;
		metaData.numValues = rowCount;
		metaData.totalCompressedSize = chunk.length;
		metaData.totalUncompressedSize = chunk.length;
		metaData.dataPageOffset = 4;
		final ColumnChunk columnChunk = new ColumnChunk();
		columnChunk.fileOffset = 4;
		columnChunk.metaData = metaData;
		final RowGroup rowGroup = new RowGroup();
		rowGroup.columns.add(columnChunk);
		rowGroup.numRows = rowCount;
		fileMetaData.rowGroups.add(rowGroup);
		fileMetaData.numRows = rowCount;
		if (modifier != null) {
			modifier.accept(fileMetaData);
		}

		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		output.write("PAR1".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
		output.write(chunk);
		final ByteArrayOutputStream footer = new ByteArrayOutputStream();
		fileMetaData.write(new ThriftCompactWriter(footer));
		footer.writeTo(output);
		output.write(PlainEncoding.int32ToBytes(footer.size()));
		output.write("PAR1".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
		return output.toByteArray();
	}

	private static byte[] page(final int pageType, final int valueCount, final int encoding, final byte[] body) throws IOException {
		final PageHeader pageHeader = new PageHeader();
		pageHeader.type = pageType;
		pageHeader.numValues = valueCount;
		pageHeader.encoding = encoding;
		pageHeader.uncompressedPageSize = body.length;
		pageHeader.compressedPageSize = body.length;
		return page(pageHeader, body);
	}

	private static byte[] page(final PageHeader pageHeader, final byte[] body) throws IOException {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		pageHeader.write(new ThriftCompactWriter(output));
		output.write(body);
		return output.toByteArray();
	}

	private static byte[] concat(final byte[]... parts) {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		for (final byte[] part : parts) {
			output.write(part, 0, part.length);
		}
		return output.toByteArray();
	}

	private static byte[] int32s(final int... values) {
		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		for (final int value : values) {
			PlainEncoding.writeInt32(output, value);
		}
		return output.toByteArray();
	}

	private static List<Object> readColumn(final byte[] file) throws Exception {
		final List<Object> values = new ArrayList<>();
		try (ParquetReader reader = new ParquetReader(file)) {
			List<Object> row;
			while ((row = reader.readNextRow()) != null) {
				values.add(row.get(0));
			}
		}
		return values;
	}

	private static void assertInvalid(final byte[] file) {
		Assertions.assertThrows(ParquetDataException.class, () -> readColumn(file));
	}

	private static byte[] requiredInt32File(final long rowCount, final byte[]... pages) throws IOException {
		return buildFile(PhysicalType.INT32, null, false, rowCount, concat(pages), null);
	}

	@Test
	public void testValidHandmadeFile() throws Exception {
		Assertions.assertEquals(Arrays.asList(1, 2), readColumn(requiredInt32File(2, page(PageType.DATA_PAGE, 2, Encoding.PLAIN, int32s(1, 2)))));

		// Index pages and empty data pages are skipped
		final ByteArrayOutputStream indexPage = new ByteArrayOutputStream();
		final ThriftCompactWriter writer = new ThriftCompactWriter(indexPage);
		writer.writeStructBegin();
		writer.writeI32Field(1, PageType.INDEX_PAGE);
		writer.writeI32Field(2, 0);
		writer.writeI32Field(3, 0);
		writer.writeStructEnd();
		Assertions.assertEquals(Arrays.asList(1, 2), readColumn(requiredInt32File(2, indexPage.toByteArray(), page(PageType.DATA_PAGE, 0, Encoding.PLAIN, new byte[0]), page(PageType.DATA_PAGE, 2, Encoding.PLAIN, int32s(1, 2)))));

		// Dictionary page and dictionary encoded data page (PLAIN_DICTIONARY of old writers)
		final byte[] indices = concat(new byte[] { 1 }, RleBitPackingHybridEncoder.encode(new int[] { 1, 0, 1 }, 3, 1));
		Assertions.assertEquals(Arrays.asList(20, 10, 20), readColumn(requiredInt32File(3, page(PageType.DICTIONARY_PAGE, 2, Encoding.PLAIN_DICTIONARY, int32s(10, 20)), page(PageType.DATA_PAGE, 3, Encoding.PLAIN_DICTIONARY, indices))));

		// Data page V2, uncompressed values
		final PageHeader pageHeaderV2 = new PageHeader();
		pageHeaderV2.type = PageType.DATA_PAGE_V2;
		pageHeaderV2.numValues = 2;
		pageHeaderV2.numRows = 2;
		pageHeaderV2.encoding = Encoding.PLAIN;
		pageHeaderV2.compressed = false;
		pageHeaderV2.uncompressedPageSize = 8;
		pageHeaderV2.compressedPageSize = 8;
		Assertions.assertEquals(Arrays.asList(5, 6), readColumn(requiredInt32File(2, page(pageHeaderV2, int32s(5, 6)))));
	}

	@Test
	public void testInvalidPages() throws Exception {
		// Page header damaged
		assertInvalid(requiredInt32File(2, new byte[] { (byte) 0xFF, (byte) 0xFF, (byte) 0xFF }));
		// Column chunk ends too early
		assertInvalid(requiredInt32File(2, page(PageType.DATA_PAGE, 1, Encoding.PLAIN, int32s(1))));
		// More values in the page than rows
		assertInvalid(requiredInt32File(2, page(PageType.DATA_PAGE, 3, Encoding.PLAIN, int32s(1, 2, 3))));
		// Negative value count
		assertInvalid(requiredInt32File(2, page(PageType.DATA_PAGE, -1, Encoding.PLAIN, int32s(1, 2))));
		// Too few bytes for the values
		assertInvalid(requiredInt32File(2, page(PageType.DATA_PAGE, 2, Encoding.PLAIN, int32s(1))));
		// Page exceeds the column chunk
		final PageHeader tooLong = new PageHeader();
		tooLong.type = PageType.DATA_PAGE;
		tooLong.numValues = 2;
		tooLong.compressedPageSize = 100;
		tooLong.uncompressedPageSize = 100;
		assertInvalid(requiredInt32File(2, page(tooLong, int32s(1, 2))));
		// Page too large
		final PageHeader tooLarge = new PageHeader();
		tooLarge.type = PageType.DATA_PAGE;
		tooLarge.numValues = 2;
		tooLarge.compressedPageSize = 8;
		tooLarge.uncompressedPageSize = Integer.MAX_VALUE;
		assertInvalid(requiredInt32File(2, page(tooLarge, int32s(1, 2))));
		// Unsupported encodings
		assertInvalid(requiredInt32File(2, page(PageType.DATA_PAGE, 2, Encoding.BIT_PACKED, int32s(1, 2))));
		assertInvalid(requiredInt32File(2, page(PageType.DATA_PAGE, 2, Encoding.RLE, int32s(1, 2))));
		assertInvalid(requiredInt32File(2, page(PageType.DATA_PAGE, 2, Encoding.DELTA_LENGTH_BYTE_ARRAY, int32s(1, 2))));
		assertInvalid(requiredInt32File(2, page(PageType.DATA_PAGE, 2, Encoding.DELTA_BYTE_ARRAY, int32s(1, 2))));
		assertInvalid(buildFile(PhysicalType.BYTE_ARRAY, null, false, 2, page(PageType.DATA_PAGE, 2, Encoding.DELTA_BINARY_PACKED, int32s(1, 2)), null));
		assertInvalid(buildFile(PhysicalType.BOOLEAN, null, false, 2, page(PageType.DATA_PAGE, 2, Encoding.BYTE_STREAM_SPLIT, int32s(1, 2)), null));
		// Damaged DELTA_BINARY_PACKED data
		assertInvalid(requiredInt32File(2, page(PageType.DATA_PAGE, 2, Encoding.DELTA_BINARY_PACKED, new byte[] { 1 })));
	}

	@Test
	public void testInvalidDictionaryPages() throws Exception {
		final byte[] indices = concat(new byte[] { 1 }, RleBitPackingHybridEncoder.encode(new int[] { 1, 0 }, 2, 1));
		// Dictionary encoded page without dictionary
		assertInvalid(requiredInt32File(2, page(PageType.DATA_PAGE, 2, Encoding.RLE_DICTIONARY, indices)));
		// Unsupported dictionary encoding
		assertInvalid(requiredInt32File(2, page(PageType.DICTIONARY_PAGE, 2, Encoding.RLE, int32s(10, 20)), page(PageType.DATA_PAGE, 2, Encoding.RLE_DICTIONARY, indices)));
		// Negative dictionary size
		assertInvalid(requiredInt32File(2, page(PageType.DICTIONARY_PAGE, -1, Encoding.PLAIN, int32s(10, 20)), page(PageType.DATA_PAGE, 2, Encoding.RLE_DICTIONARY, indices)));
		// Index beyond the dictionary
		assertInvalid(requiredInt32File(2, page(PageType.DICTIONARY_PAGE, 1, Encoding.PLAIN, int32s(10)), page(PageType.DATA_PAGE, 2, Encoding.RLE_DICTIONARY, indices)));
		// Missing bit width
		assertInvalid(requiredInt32File(2, page(PageType.DICTIONARY_PAGE, 2, Encoding.PLAIN, int32s(10, 20)), page(PageType.DATA_PAGE, 2, Encoding.RLE_DICTIONARY, new byte[0])));
	}

	@Test
	public void testInvalidDefinitionLevels() throws Exception {
		final byte[] levels = RleBitPackingHybridEncoder.encode(new int[] { 1, 0 }, 2, 1);
		final byte[] validBody = concat(int32s(levels.length), levels, int32s(7));
		Assertions.assertEquals(Arrays.asList(7, null), readColumn(buildFile(PhysicalType.INT32, null, true, 2, page(PageType.DATA_PAGE, 2, Encoding.PLAIN, validBody), null)));

		// Unsupported level encoding
		final PageHeader bitPacked = new PageHeader();
		bitPacked.type = PageType.DATA_PAGE;
		bitPacked.numValues = 2;
		bitPacked.encoding = Encoding.PLAIN;
		bitPacked.definitionLevelEncoding = Encoding.BIT_PACKED;
		bitPacked.uncompressedPageSize = validBody.length;
		bitPacked.compressedPageSize = validBody.length;
		assertInvalid(buildFile(PhysicalType.INT32, null, true, 2, page(bitPacked, validBody), null));
		// Missing levels
		assertInvalid(buildFile(PhysicalType.INT32, null, true, 2, page(PageType.DATA_PAGE, 2, Encoding.PLAIN, new byte[] { 1 }), null));
		// Invalid levels length
		assertInvalid(buildFile(PhysicalType.INT32, null, true, 2, page(PageType.DATA_PAGE, 2, Encoding.PLAIN, concat(int32s(100), levels)), null));
		assertInvalid(buildFile(PhysicalType.INT32, null, true, 2, page(PageType.DATA_PAGE, 2, Encoding.PLAIN, concat(int32s(-1), levels)), null));
		// Definition level 2 is invalid for a flat column
		final byte[] invalidLevel = { 4, 2 };
		assertInvalid(buildFile(PhysicalType.INT32, null, true, 2, page(PageType.DATA_PAGE, 2, Encoding.PLAIN, concat(int32s(2), invalidLevel)), null));

		// Data page V2 with invalid level lengths
		final PageHeader pageHeaderV2 = new PageHeader();
		pageHeaderV2.type = PageType.DATA_PAGE_V2;
		pageHeaderV2.numValues = 2;
		pageHeaderV2.encoding = Encoding.PLAIN;
		pageHeaderV2.definitionLevelsByteLength = 50;
		pageHeaderV2.uncompressedPageSize = 8;
		pageHeaderV2.compressedPageSize = 8;
		assertInvalid(buildFile(PhysicalType.INT32, null, true, 2, page(pageHeaderV2, int32s(1, 2)), null));
		pageHeaderV2.definitionLevelsByteLength = -1;
		assertInvalid(buildFile(PhysicalType.INT32, null, true, 2, page(pageHeaderV2, int32s(1, 2)), null));
	}

	@Test
	public void testInvalidValues() throws Exception {
		// Negative byte array length
		assertInvalid(buildFile(PhysicalType.BYTE_ARRAY, null, false, 1, page(PageType.DATA_PAGE, 1, Encoding.PLAIN, int32s(-5)), null));
		// Byte array longer than the page
		assertInvalid(buildFile(PhysicalType.BYTE_ARRAY, null, false, 1, page(PageType.DATA_PAGE, 1, Encoding.PLAIN, int32s(50)), null));
		// Fixed length byte array without length
		assertInvalid(buildFile(PhysicalType.FIXED_LEN_BYTE_ARRAY, 0, false, 1, page(PageType.DATA_PAGE, 1, Encoding.PLAIN, int32s(1)), null));
		// RLE encoded booleans: missing and invalid length
		assertInvalid(buildFile(PhysicalType.BOOLEAN, null, false, 1, page(PageType.DATA_PAGE, 1, Encoding.RLE, new byte[] { 1 }), null));
		assertInvalid(buildFile(PhysicalType.BOOLEAN, null, false, 1, page(PageType.DATA_PAGE, 1, Encoding.RLE, int32s(100)), null));
		Assertions.assertEquals(Arrays.asList(true, true), readColumn(buildFile(PhysicalType.BOOLEAN, null, false, 2, page(PageType.DATA_PAGE, 2, Encoding.RLE, concat(int32s(2), new byte[] { 4, 1 })), null)));
		// Invalid date value for the logical type
		final byte[] invalidTime = buildFile(PhysicalType.INT32, null, false, 1, page(PageType.DATA_PAGE, 1, Encoding.PLAIN, int32s(-1)), fileMetaData -> {
			fileMetaData.schema.get(1).logicalType = de.soderer.parquet.metadata.LogicalType.time(false, de.soderer.parquet.metadata.LogicalType.UNIT_MILLIS);
		});
		assertInvalid(invalidTime);
		// BYTE_STREAM_SPLIT with too few bytes
		assertInvalid(requiredInt32File(2, page(PageType.DATA_PAGE, 2, Encoding.BYTE_STREAM_SPLIT, int32s(1))));
		// DELTA_LENGTH_BYTE_ARRAY with lengths beyond the data
		final byte[] deltaLengths = { (byte) 0x80, 0x01, 0x04, 0x01, 0x14 };
		assertInvalid(buildFile(PhysicalType.BYTE_ARRAY, null, false, 1, page(PageType.DATA_PAGE, 1, Encoding.DELTA_LENGTH_BYTE_ARRAY, deltaLengths), null));
		// DELTA_BYTE_ARRAY with a prefix longer than the previous value
		final byte[] prefixLengths = { (byte) 0x80, 0x01, 0x04, 0x01, 0x02 };
		final byte[] suffixLengths = { (byte) 0x80, 0x01, 0x04, 0x01, 0x00 };
		assertInvalid(buildFile(PhysicalType.BYTE_ARRAY, null, false, 1, page(PageType.DATA_PAGE, 1, Encoding.DELTA_BYTE_ARRAY, concat(prefixLengths, suffixLengths)), null));
		// DELTA_BYTE_ARRAY for fixed length byte arrays with a wrong length
		final byte[] noPrefix = { (byte) 0x80, 0x01, 0x04, 0x01, 0x00 };
		final byte[] suffixLength2 = { (byte) 0x80, 0x01, 0x04, 0x01, 0x04 };
		assertInvalid(buildFile(PhysicalType.FIXED_LEN_BYTE_ARRAY, 3, false, 1, page(PageType.DATA_PAGE, 1, Encoding.DELTA_BYTE_ARRAY, concat(noPrefix, suffixLength2, new byte[] { 1, 2 })), null));
		// Unknown physical type in a page: INT96 values with DELTA encoding
		assertInvalid(buildFile(PhysicalType.INT96, null, false, 1, page(PageType.DATA_PAGE, 1, Encoding.BYTE_STREAM_SPLIT, new byte[12]), null));
	}

	@Test
	public void testInvalidMetadata() throws Exception {
		final byte[] validPage = page(PageType.DATA_PAGE, 2, Encoding.PLAIN, int32s(1, 2));
		// Column chunk in an external file
		assertInvalid(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.rowGroups.get(0).columns.get(0).filePath = "other.parquet"));
		// Encrypted column without metadata
		assertInvalid(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.rowGroups.get(0).columns.get(0).metaData = null));
		// Unsupported compression
		assertInvalid(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.rowGroups.get(0).columns.get(0).metaData.codec = CompressionCodec.BROTLI));
		// Value count does not match the row count
		assertInvalid(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.rowGroups.get(0).columns.get(0).metaData.numValues = 5));
		// Column chunk outside of the file
		assertInvalid(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.rowGroups.get(0).columns.get(0).metaData.dataPageOffset = 100_000));
		assertInvalid(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.rowGroups.get(0).columns.get(0).metaData.dataPageOffset = 0));
		assertInvalid(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.rowGroups.get(0).columns.get(0).metaData.totalCompressedSize = -1));
		// An invalid dictionary offset of 0 (written by some writers) is ignored
		Assertions.assertEquals(Arrays.asList(1, 2), readColumn(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.rowGroups.get(0).columns.get(0).metaData.dictionaryPageOffset = 0L)));
		// Empty row groups are skipped
		Assertions.assertEquals(Arrays.asList(1, 2), readColumn(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> {
			final RowGroup emptyRowGroup = new RowGroup();
			emptyRowGroup.columns.add(fileMetaData.rowGroups.get(0).columns.get(0));
			fileMetaData.rowGroups.add(0, emptyRowGroup);
		})));

		// Schema errors are reported when the reader is created
		Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.schema.get(1).repetitionType = FieldRepetitionType.REPEATED)));
		Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.schema.get(1).type = null)));
		Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.schema.get(0).numChildren = 2)));
		Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.schema.get(0).numChildren = null)));
		Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.rowGroups.get(0).columns.clear())));
		Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.rowGroups.get(0).numRows = -1)));
		Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(buildFile(99, null, false, 2, validPage, null)));
		Assertions.assertThrows(ParquetDataException.class, () -> new ParquetReader(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> {
			final SchemaElement duplicate = new SchemaElement();
			duplicate.name = "c";
			duplicate.type = PhysicalType.INT32;
			fileMetaData.schema.add(duplicate);
			fileMetaData.schema.get(0).numChildren = 2;
		})));
		// Missing repetition type means nullable
		try (ParquetReader reader = new ParquetReader(buildFile(PhysicalType.INT32, null, false, 2, validPage, fileMetaData -> fileMetaData.schema.get(1).repetitionType = null))) {
			Assertions.assertTrue(reader.getSchema().getColumn("c").isNullable());
		}
		// No key value metadata
		try (ParquetReader reader = new ParquetReader(buildFile(PhysicalType.INT32, null, false, 2, validPage, null))) {
			Assertions.assertTrue(reader.getKeyValueMetadata().isEmpty());
			Assertions.assertThrows(IllegalArgumentException.class, () -> reader.setColumns(new ArrayList<>()));
			Assertions.assertThrows(IllegalArgumentException.class, () -> reader.setColumns(null));
		}
	}

	@Test
	public void testChannelInput() throws Exception {
		final byte[] file = requiredInt32File(2, page(PageType.DATA_PAGE, 2, Encoding.PLAIN, int32s(1, 2)));
		final InMemoryChannel channel = new InMemoryChannel(file);
		try (ParquetReader reader = new ParquetReader(channel)) {
			Assertions.assertEquals(2, reader.readAll().size());
		}
		Assertions.assertFalse(channel.isOpen());

		// Data which is shorter than its size claims
		final InMemoryChannel shortChannel = new InMemoryChannel(file) {
			@Override
			public long size() {
				return super.size() + 100;
			}
		};
		Assertions.assertThrows(Exception.class, () -> new ParquetReader(shortChannel));

		Assertions.assertThrows(IOException.class, () -> ParquetInput.of(file).read(file.length - 2, 10));
		Assertions.assertThrows(IOException.class, () -> ParquetInput.of(new InMemoryChannel(file)).read(file.length - 2, 10));
	}

	/**
	 * Channel on a byte array, which is not a FileChannel.
	 */
	private static class InMemoryChannel implements SeekableByteChannel {
		private final byte[] data;
		private int position = 0;
		private boolean open = true;

		InMemoryChannel(final byte[] data) {
			this.data = data;
		}

		@Override
		public int read(final ByteBuffer target) {
			if (position >= data.length) {
				return -1;
			}
			final int length = Math.min(target.remaining(), data.length - position);
			target.put(data, position, length);
			position += length;
			return length;
		}

		@Override
		public int write(final ByteBuffer source) {
			throw new UnsupportedOperationException();
		}

		@Override
		public long position() {
			return position;
		}

		@Override
		public SeekableByteChannel position(final long newPosition) {
			position = (int) newPosition;
			return this;
		}

		@Override
		public long size() {
			return data.length;
		}

		@Override
		public SeekableByteChannel truncate(final long size) {
			throw new UnsupportedOperationException();
		}

		@Override
		public boolean isOpen() {
			return open;
		}

		@Override
		public void close() {
			open = false;
		}
	}
}
