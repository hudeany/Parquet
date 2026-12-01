package de.soderer.parquet;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import de.soderer.parquet.compression.CompressionUtilities;
import de.soderer.parquet.encoding.RleBitPackingHybridEncoder;
import de.soderer.parquet.metadata.ColumnChunk;
import de.soderer.parquet.metadata.ColumnMetaData;
import de.soderer.parquet.metadata.Encoding;
import de.soderer.parquet.metadata.PageHeader;
import de.soderer.parquet.metadata.PageType;
import de.soderer.parquet.metadata.PhysicalType;
import de.soderer.parquet.thrift.ThriftCompactWriter;

/**
 * Buffers the values of one column for the current row group and creates its column chunk: data pages of format
 * version 1 with RLE encoded definition levels for nullable columns.
 *
 * <p>
 * Values are dictionary encoded (dictionary page plus RLE_DICTIONARY data pages), until the dictionary exceeds its
 * size limit. Then the remaining pages of the column chunk are written PLAIN encoded. Booleans are always PLAIN.
 * </p>
 */
final class ColumnChunkWriter {
	private final ParquetColumn column;
	private final int physicalType;
	private final int codec;
	private final int pageSize;
	private final boolean dictionaryEnabled;
	private final int dictionaryPageSizeLimit;

	// Current page
	private final ByteArrayOutputStream pageValues = new ByteArrayOutputStream();
	private int[] pageDefinitionLevels = new int[1024];
	private int[] pageDictionaryIndices = new int[1024];
	private int pageValueCount = 0;
	private int pageNonNullCount = 0;
	private int booleanBits = 0;
	private int booleanBitCount = 0;

	// Dictionary of the current column chunk
	private final Map<Object, Integer> dictionaryIndices = new HashMap<>();
	private final List<Object> dictionaryValues = new ArrayList<>();
	private long dictionaryByteSize = 0;
	private boolean dictionaryFallback = false;
	private boolean chunkUsesDictionary = false;
	private boolean chunkUsesPlain = false;

	// Current column chunk
	private final ByteArrayOutputStream chunkData = new ByteArrayOutputStream();
	private long chunkUncompressedSize = 0;
	private long chunkValueCount = 0;
	private ColumnStatistics statistics;

	ColumnChunkWriter(final ParquetColumn column, final ParquetFormat parquetFormat) {
		this.column = column;
		physicalType = column.getType().getPhysicalType();
		codec = parquetFormat.getCompression().getCodec();
		pageSize = parquetFormat.getPageSize();
		dictionaryEnabled = parquetFormat.isDictionaryEncoding() && physicalType != PhysicalType.BOOLEAN;
		dictionaryPageSizeLimit = parquetFormat.getDictionaryPageSize();
		statistics = new ColumnStatistics(column.getType());
	}

	private boolean isDictionaryActive() {
		return dictionaryEnabled && !dictionaryFallback;
	}

	/**
	 * Adds a value in internal representation (see {@link ValueConverter}), or null.
	 */
	void addValue(final Object value) throws IOException {
		Integer dictionaryIndex = null;
		if (value != null && isDictionaryActive()) {
			final Object key = value instanceof byte[] ? new BytesKey((byte[]) value) : value;
			dictionaryIndex = dictionaryIndices.get(key);
			if (dictionaryIndex == null) {
				final long valueSize = getPlainSize(value);
				if (dictionaryByteSize + valueSize > dictionaryPageSizeLimit) {
					// Dictionary is full: the current page is finished dictionary encoded, all further pages are PLAIN
					finishPage();
					dictionaryFallback = true;
				} else {
					dictionaryIndex = dictionaryValues.size();
					dictionaryIndices.put(key, dictionaryIndex);
					dictionaryValues.add(value);
					dictionaryByteSize += valueSize;
				}
			}
		}

		if (column.isNullable()) {
			if (pageValueCount == pageDefinitionLevels.length) {
				pageDefinitionLevels = Arrays.copyOf(pageDefinitionLevels, pageDefinitionLevels.length * 2);
			}
			pageDefinitionLevels[pageValueCount] = value == null ? 0 : 1;
		}
		pageValueCount++;

		if (value == null) {
			statistics.addNull();
		} else {
			statistics.addValue(value);
			if (dictionaryIndex != null) {
				if (pageNonNullCount == pageDictionaryIndices.length) {
					pageDictionaryIndices = Arrays.copyOf(pageDictionaryIndices, pageDictionaryIndices.length * 2);
				}
				pageDictionaryIndices[pageNonNullCount] = dictionaryIndex;
			} else {
				writePlainValue(pageValues, value);
			}
			pageNonNullCount++;
		}

		if (getCurrentPageSize() >= pageSize) {
			finishPage();
		}
	}

	private long getPlainSize(final Object value) {
		switch (physicalType) {
			case PhysicalType.INT32:
			case PhysicalType.FLOAT:
				return 4;
			case PhysicalType.INT64:
			case PhysicalType.DOUBLE:
				return 8;
			case PhysicalType.BYTE_ARRAY:
				return 4L + ((byte[]) value).length;
			default:
				return ((byte[]) value).length;
		}
	}

	private void writePlainValue(final ByteArrayOutputStream output, final Object value) throws IOException {
		switch (physicalType) {
			case PhysicalType.BOOLEAN:
				if ((Boolean) value) {
					booleanBits |= 1 << booleanBitCount;
				}
				booleanBitCount++;
				if (booleanBitCount == 8) {
					output.write(booleanBits);
					booleanBits = 0;
					booleanBitCount = 0;
				}
				break;
			case PhysicalType.INT32:
				PlainEncoding.writeInt32(output, (Integer) value);
				break;
			case PhysicalType.INT64:
				PlainEncoding.writeInt64(output, (Long) value);
				break;
			case PhysicalType.FLOAT:
				PlainEncoding.writeInt32(output, Float.floatToRawIntBits((Float) value));
				break;
			case PhysicalType.DOUBLE:
				PlainEncoding.writeInt64(output, Double.doubleToRawLongBits((Double) value));
				break;
			case PhysicalType.BYTE_ARRAY:
				PlainEncoding.writeByteArray(output, (byte[]) value);
				break;
			case PhysicalType.FIXED_LEN_BYTE_ARRAY:
				output.write((byte[]) value, 0, ((byte[]) value).length);
				break;
			default:
				throw new IOException("Unsupported physical type: " + PhysicalType.getName(physicalType));
		}
	}

	private int getDictionaryBitWidth() {
		return Math.max(1, RleBitPackingHybridEncoder.getBitWidth(Math.max(0, dictionaryValues.size() - 1)));
	}

	private long getCurrentPageSize() {
		// Definition levels need about one bit per value, dictionary indices about their bit width
		long size = pageValues.size() + (column.isNullable() ? pageValueCount / 8 : 0);
		if (isDictionaryActive()) {
			size += (long) pageNonNullCount * getDictionaryBitWidth() / 8;
		}
		return size;
	}

	/**
	 * Returns the uncompressed size of the buffered data of the current row group, including the dictionary.
	 */
	long getBufferedSize() {
		return chunkUncompressedSize + getCurrentPageSize() + dictionaryByteSize;
	}

	private void finishPage() throws IOException {
		if (pageValueCount == 0) {
			return;
		}

		final ByteArrayOutputStream pageBody = new ByteArrayOutputStream(pageValues.size() + 64);
		if (column.isNullable()) {
			final byte[] definitionLevels = RleBitPackingHybridEncoder.encode(pageDefinitionLevels, pageValueCount, 1);
			PlainEncoding.writeInt32(pageBody, definitionLevels.length);
			pageBody.write(definitionLevels, 0, definitionLevels.length);
		}

		if (isDictionaryActive() && !chunkUsesDictionary && pageNonNullCount > 0 && !isDictionaryBeneficial()) {
			// The first page shows, that the values hardly repeat: write them PLAIN and drop the dictionary
			for (int i = 0; i < pageNonNullCount; i++) {
				writePlainValue(pageValues, dictionaryValues.get(pageDictionaryIndices[i]));
			}
			dictionaryFallback = true;
			dictionaryIndices.clear();
			dictionaryValues.clear();
			dictionaryByteSize = 0;
		}

		final int encoding;
		if (isDictionaryActive() && !dictionaryValues.isEmpty()) {
			// A page with nulls only is written PLAIN (it has no values)
			final int bitWidth = getDictionaryBitWidth();
			pageBody.write(bitWidth);
			final byte[] indices = RleBitPackingHybridEncoder.encode(pageDictionaryIndices, pageNonNullCount, bitWidth);
			pageBody.write(indices, 0, indices.length);
			encoding = Encoding.RLE_DICTIONARY;
			chunkUsesDictionary = true;
		} else {
			if (booleanBitCount > 0) {
				pageValues.write(booleanBits);
				booleanBits = 0;
				booleanBitCount = 0;
			}
			pageValues.writeTo(pageBody);
			encoding = Encoding.PLAIN;
			chunkUsesPlain = true;
		}

		final PageHeader pageHeader = new PageHeader();
		pageHeader.type = PageType.DATA_PAGE;
		pageHeader.numValues = pageValueCount;
		pageHeader.encoding = encoding;
		pageHeader.definitionLevelEncoding = Encoding.RLE;
		pageHeader.repetitionLevelEncoding = Encoding.RLE;
		chunkUncompressedSize += writePage(chunkData, pageHeader, pageBody.toByteArray());
		chunkValueCount += pageValueCount;

		pageValues.reset();
		pageValueCount = 0;
		pageNonNullCount = 0;
	}

	/**
	 * Returns whether dictionary encoding makes the first page of the column chunk smaller than PLAIN encoding.
	 */
	private boolean isDictionaryBeneficial() {
		long plainSize = 0;
		for (int i = 0; i < pageNonNullCount; i++) {
			plainSize += getPlainSize(dictionaryValues.get(pageDictionaryIndices[i]));
		}
		final long dictionaryEncodedSize = dictionaryByteSize + 1 + ((long) pageNonNullCount * getDictionaryBitWidth() + 7) / 8;
		return dictionaryEncodedSize < plainSize;
	}

	/**
	 * Compresses and writes a page with its header.
	 *
	 * @return the uncompressed size of header and page
	 */
	private long writePage(final ByteArrayOutputStream output, final PageHeader pageHeader, final byte[] uncompressedPage) throws IOException {
		final byte[] compressedPage = CompressionUtilities.compress(codec, uncompressedPage);
		pageHeader.uncompressedPageSize = uncompressedPage.length;
		pageHeader.compressedPageSize = compressedPage.length;

		final ByteArrayOutputStream headerBytes = new ByteArrayOutputStream(64);
		pageHeader.write(new ThriftCompactWriter(headerBytes));
		headerBytes.writeTo(output);
		output.write(compressedPage, 0, compressedPage.length);
		return headerBytes.size() + uncompressedPage.length;
	}

	/**
	 * Finishes the current page, writes the column chunk to the output and resets this writer for the next row group.
	 *
	 * @param outputStream the file output
	 * @param fileOffset the current position in the file
	 * @return the metadata of the written column chunk
	 */
	ColumnChunk writeChunk(final OutputStream outputStream, final long fileOffset) throws IOException {
		finishPage();

		final ColumnMetaData metaData = new ColumnMetaData();
		long uncompressedSize = chunkUncompressedSize;
		long compressedSize = chunkData.size();
		long dataPageOffset = fileOffset;

		if (chunkUsesDictionary) {
			// The dictionary page precedes the data pages
			final ByteArrayOutputStream dictionaryPageValues = new ByteArrayOutputStream((int) Math.min(Integer.MAX_VALUE, dictionaryByteSize));
			for (final Object dictionaryValue : dictionaryValues) {
				writePlainValue(dictionaryPageValues, dictionaryValue);
			}
			final PageHeader dictionaryPageHeader = new PageHeader();
			dictionaryPageHeader.type = PageType.DICTIONARY_PAGE;
			dictionaryPageHeader.numValues = dictionaryValues.size();
			dictionaryPageHeader.encoding = Encoding.PLAIN;
			final ByteArrayOutputStream dictionaryPage = new ByteArrayOutputStream();
			uncompressedSize += writePage(dictionaryPage, dictionaryPageHeader, dictionaryPageValues.toByteArray());
			compressedSize += dictionaryPage.size();
			dictionaryPage.writeTo(outputStream);
			metaData.dictionaryPageOffset = fileOffset;
			dataPageOffset = fileOffset + dictionaryPage.size();
		}

		metaData.type = physicalType;
		final List<Integer> encodings = new ArrayList<>();
		if (chunkUsesPlain || chunkUsesDictionary) {
			// PLAIN is also the encoding of the dictionary page
			encodings.add(Encoding.PLAIN);
		}
		if (column.isNullable()) {
			encodings.add(Encoding.RLE);
		}
		if (chunkUsesDictionary) {
			encodings.add(Encoding.RLE_DICTIONARY);
		}
		metaData.encodings = encodings;
		metaData.pathInSchema.add(column.getName());
		metaData.codec = codec;
		metaData.numValues = chunkValueCount;
		metaData.totalUncompressedSize = uncompressedSize;
		metaData.totalCompressedSize = compressedSize;
		metaData.dataPageOffset = dataPageOffset;
		metaData.statistics = statistics.toStatistics();

		final ColumnChunk columnChunk = new ColumnChunk();
		columnChunk.fileOffset = fileOffset;
		columnChunk.metaData = metaData;

		chunkData.writeTo(outputStream);

		chunkData.reset();
		chunkUncompressedSize = 0;
		chunkValueCount = 0;
		statistics = new ColumnStatistics(column.getType());
		dictionaryIndices.clear();
		dictionaryValues.clear();
		dictionaryByteSize = 0;
		dictionaryFallback = false;
		chunkUsesDictionary = false;
		chunkUsesPlain = false;

		return columnChunk;
	}

	/**
	 * Key for byte arrays in the dictionary, comparing their content.
	 */
	private static final class BytesKey {
		private final byte[] bytes;
		private final int hash;

		BytesKey(final byte[] bytes) {
			this.bytes = bytes;
			hash = Arrays.hashCode(bytes);
		}

		@Override
		public boolean equals(final Object other) {
			return other instanceof BytesKey && Arrays.equals(bytes, ((BytesKey) other).bytes);
		}

		@Override
		public int hashCode() {
			return hash;
		}
	}
}
