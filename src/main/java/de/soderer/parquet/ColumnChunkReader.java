package de.soderer.parquet;

import java.io.IOException;

import de.soderer.parquet.compression.CompressionUtilities;
import de.soderer.parquet.encoding.DeltaBinaryPackedDecoder;
import de.soderer.parquet.encoding.RleBitPackingHybridDecoder;
import de.soderer.parquet.metadata.CompressionCodec;
import de.soderer.parquet.metadata.Encoding;
import de.soderer.parquet.metadata.PageHeader;
import de.soderer.parquet.metadata.PageType;
import de.soderer.parquet.metadata.PhysicalType;
import de.soderer.parquet.thrift.ThriftCompactReader;

/**
 * Reads the values of one column chunk page by page. Only one decoded page is held in memory.
 *
 * <p>
 * Supports data pages of format version 1 and 2, PLAIN and dictionary encoded values and RLE encoded booleans.
 * </p>
 */
final class ColumnChunkReader {
	/** Maximum uncompressed size of a page, to prevent huge allocations caused by damaged files. */
	static final int MAX_PAGE_SIZE = 512 * 1024 * 1024;
	/** Maximum number of values of a page, to prevent huge allocations caused by damaged files. */
	static final int MAX_PAGE_VALUES = 1 << 27;

	private final ParquetColumn column;
	private final ParquetType type;
	private final int physicalType;
	private final int typeLength;
	private final int codec;
	private final byte[] chunk;
	private int position = 0;
	private long remainingValues;

	private Object[] dictionary = null;
	private Object[] pageValues = null;
	private int pageIndex = 0;

	/**
	 * Creates the reader.
	 *
	 * @param column the column (with the type as read from the file)
	 * @param codec the compression codec of the column chunk
	 * @param chunk the complete data of the column chunk (all pages with their headers)
	 * @param valueCount the number of values of the column chunk (including nulls)
	 */
	ColumnChunkReader(final ParquetColumn column, final int codec, final byte[] chunk, final long valueCount) {
		this.column = column;
		type = column.getType();
		physicalType = type.getPhysicalType();
		typeLength = type.getTypeLength() == null ? 0 : type.getTypeLength();
		this.codec = codec;
		this.chunk = chunk;
		remainingValues = valueCount;
	}

	/**
	 * Returns the next value as Java value, or null.
	 */
	Object next() throws ParquetDataException {
		while (pageValues == null || pageIndex >= pageValues.length) {
			readNextPage();
		}
		final Object value = pageValues[pageIndex];
		// Release the reference early, values of large pages are not needed anymore
		pageValues[pageIndex++] = null;
		return value;
	}

	private ParquetDataException createException(final String message, final Throwable cause) {
		return new ParquetDataException("Invalid data in column '" + column.getName() + "': " + message, column.getName(), -1, cause);
	}

	private void readNextPage() throws ParquetDataException {
		if (position >= chunk.length || remainingValues <= 0) {
			throw createException("Column chunk ends before all values were read", null);
		}

		final PageHeader pageHeader;
		try {
			final ThriftCompactReader reader = new ThriftCompactReader(chunk, position, chunk.length - position);
			pageHeader = PageHeader.read(reader);
			position = reader.getPosition();
		} catch (final IOException e) {
			throw createException("Invalid page header: " + e.getMessage(), e);
		}

		if (pageHeader.compressedPageSize > chunk.length - position) {
			throw createException("Page exceeds the column chunk", null);
		} else if (pageHeader.uncompressedPageSize > MAX_PAGE_SIZE) {
			throw createException("Page size " + pageHeader.uncompressedPageSize + " exceeds the maximum page size " + MAX_PAGE_SIZE, null);
		}
		final int pageStart = position;
		position += pageHeader.compressedPageSize;

		try {
			switch (pageHeader.type) {
				case PageType.DICTIONARY_PAGE:
					readDictionaryPage(pageHeader, pageStart);
					break;
				case PageType.DATA_PAGE:
					readDataPageV1(pageHeader, pageStart);
					break;
				case PageType.DATA_PAGE_V2:
					readDataPageV2(pageHeader, pageStart);
					break;
				default:
					// Index pages and unknown page types are skipped
					break;
			}
		} catch (final IOException | RuntimeException e) {
			throw createException(e.getMessage(), e);
		}
	}

	private void checkValueCount(final int valueCount) throws ParquetDataException {
		if (valueCount < 0 || valueCount > MAX_PAGE_VALUES) {
			throw createException("Invalid number of values in page: " + valueCount, null);
		} else if (valueCount > remainingValues) {
			throw createException("Page contains more values than the column chunk", null);
		}
	}

	private void readDictionaryPage(final PageHeader pageHeader, final int pageStart) throws IOException, ParquetDataException {
		if (pageHeader.numValues < 0 || pageHeader.numValues > MAX_PAGE_VALUES) {
			throw createException("Invalid number of dictionary values: " + pageHeader.numValues, null);
		} else if (pageHeader.encoding != Encoding.PLAIN && pageHeader.encoding != Encoding.PLAIN_DICTIONARY) {
			throw createException("Unsupported dictionary encoding: " + Encoding.getName(pageHeader.encoding), null);
		}

		final byte[] data = CompressionUtilities.decompress(codec, chunk, pageStart, pageHeader.compressedPageSize, pageHeader.uncompressedPageSize);
		dictionary = decodePlain(data, 0, data.length, pageHeader.numValues);
	}

	private void readDataPageV1(final PageHeader pageHeader, final int pageStart) throws IOException, ParquetDataException {
		checkValueCount(pageHeader.numValues);
		final byte[] data = CompressionUtilities.decompress(codec, chunk, pageStart, pageHeader.compressedPageSize, pageHeader.uncompressedPageSize);

		int dataPosition = 0;
		int[] definitionLevels = null;
		if (column.isNullable()) {
			if (pageHeader.definitionLevelEncoding != Encoding.RLE) {
				throw createException("Unsupported definition level encoding: " + Encoding.getName(pageHeader.definitionLevelEncoding), null);
			} else if (data.length < 4) {
				throw createException("Missing definition levels", null);
			}
			final int levelsLength = readInt32(data, 0);
			if (levelsLength < 0 || levelsLength > data.length - 4) {
				throw createException("Invalid length of definition levels: " + levelsLength, null);
			}
			definitionLevels = RleBitPackingHybridDecoder.decode(data, 4, levelsLength, 1, pageHeader.numValues);
			dataPosition = 4 + levelsLength;
		}

		setPageValues(pageHeader, definitionLevels, data, dataPosition, data.length - dataPosition);
	}

	private void readDataPageV2(final PageHeader pageHeader, final int pageStart) throws IOException, ParquetDataException {
		checkValueCount(pageHeader.numValues);
		final int levelsLength = pageHeader.repetitionLevelsByteLength + pageHeader.definitionLevelsByteLength;
		if (pageHeader.repetitionLevelsByteLength < 0 || pageHeader.definitionLevelsByteLength < 0 || levelsLength > pageHeader.compressedPageSize || levelsLength > pageHeader.uncompressedPageSize) {
			throw createException("Invalid length of levels", null);
		}

		// Levels are never compressed, they precede the (optionally compressed) values
		int[] definitionLevels = null;
		if (column.isNullable()) {
			definitionLevels = RleBitPackingHybridDecoder.decode(chunk, pageStart + pageHeader.repetitionLevelsByteLength, pageHeader.definitionLevelsByteLength, 1, pageHeader.numValues);
		}

		final int valuesStart = pageStart + levelsLength;
		final int compressedValuesLength = pageHeader.compressedPageSize - levelsLength;
		final int uncompressedValuesLength = pageHeader.uncompressedPageSize - levelsLength;
		final byte[] values;
		if (pageHeader.compressed && codec != CompressionCodec.UNCOMPRESSED) {
			values = CompressionUtilities.decompress(codec, chunk, valuesStart, compressedValuesLength, uncompressedValuesLength);
		} else {
			values = CompressionUtilities.decompress(CompressionCodec.UNCOMPRESSED, chunk, valuesStart, compressedValuesLength, compressedValuesLength);
		}

		setPageValues(pageHeader, definitionLevels, values, 0, values.length);
	}

	private void setPageValues(final PageHeader pageHeader, final int[] definitionLevels, final byte[] data, final int offset, final int length) throws IOException, ParquetDataException {
		final int valueCount = pageHeader.numValues;
		int nonNullCount = valueCount;
		if (definitionLevels != null) {
			nonNullCount = 0;
			for (final int definitionLevel : definitionLevels) {
				if (definitionLevel == 1) {
					nonNullCount++;
				} else if (definitionLevel != 0) {
					throw createException("Invalid definition level: " + definitionLevel, null);
				}
			}
		}

		final Object[] nonNullValues = decodeValues(pageHeader.encoding, data, offset, length, nonNullCount);

		final Object[] values;
		if (definitionLevels == null) {
			values = nonNullValues;
		} else {
			values = new Object[valueCount];
			int nonNullIndex = 0;
			for (int i = 0; i < valueCount; i++) {
				if (definitionLevels[i] == 1) {
					values[i] = nonNullValues[nonNullIndex++];
				}
			}
		}

		pageValues = values;
		pageIndex = 0;
		remainingValues -= valueCount;
	}

	private Object[] decodeValues(final int encoding, final byte[] data, final int offset, final int length, final int count) throws IOException, ParquetDataException {
		switch (encoding) {
			case Encoding.PLAIN:
				return decodePlain(data, offset, length, count);
			case Encoding.PLAIN_DICTIONARY:
			case Encoding.RLE_DICTIONARY:
				return decodeDictionaryIndices(data, offset, length, count);
			case Encoding.RLE:
				if (physicalType != PhysicalType.BOOLEAN) {
					throw createException("Encoding RLE is only supported for booleans", null);
				}
				return decodeRleBooleans(data, offset, length, count);
			case Encoding.DELTA_BINARY_PACKED:
				return decodeDeltaBinaryPacked(data, offset, length, count);
			case Encoding.DELTA_LENGTH_BYTE_ARRAY:
				if (physicalType != PhysicalType.BYTE_ARRAY) {
					throw createException("Encoding DELTA_LENGTH_BYTE_ARRAY is only supported for BYTE_ARRAY", null);
				}
				final byte[][] byteArrays = decodeDeltaLengthByteArrays(data, offset, length, count);
				final Object[] byteArrayValues = new Object[count];
				for (int i = 0; i < count; i++) {
					byteArrayValues[i] = toJava(byteArrays[i]);
				}
				return byteArrayValues;
			case Encoding.DELTA_BYTE_ARRAY:
				return decodeDeltaByteArrays(data, offset, length, count);
			case Encoding.BYTE_STREAM_SPLIT:
				return decodeByteStreamSplit(data, offset, length, count);
			default:
				throw createException("Unsupported encoding: " + Encoding.getName(encoding), null);
		}
	}

	private Object[] decodeDictionaryIndices(final byte[] data, final int offset, final int length, final int count) throws IOException, ParquetDataException {
		if (dictionary == null) {
			throw createException("Dictionary encoded page without dictionary", null);
		}

		final Object[] values = new Object[count];
		if (count == 0) {
			return values;
		} else if (length < 1) {
			throw createException("Missing bit width of dictionary indices", null);
		}
		final int bitWidth = data[offset] & 0xFF;
		final int[] indices = RleBitPackingHybridDecoder.decode(data, offset + 1, length - 1, bitWidth, count);
		for (int i = 0; i < count; i++) {
			final int index = indices[i];
			if (index < 0 || index >= dictionary.length) {
				throw createException("Invalid dictionary index: " + index, null);
			}
			final Object value = dictionary[index];
			// byte[] values are mutable, so each read value gets its own copy
			values[i] = value instanceof byte[] ? ((byte[]) value).clone() : value;
		}
		return values;
	}

	private Object[] decodeDeltaBinaryPacked(final byte[] data, final int offset, final int length, final int count) throws IOException, ParquetDataException {
		if (physicalType != PhysicalType.INT32 && physicalType != PhysicalType.INT64) {
			throw createException("Encoding DELTA_BINARY_PACKED is only supported for INT32 and INT64", null);
		}
		final long[] decodedValues = DeltaBinaryPackedDecoder.decode(data, offset, length, count).getValues();
		final Object[] values = new Object[count];
		for (int i = 0; i < count; i++) {
			values[i] = toJava(physicalType == PhysicalType.INT32 ? (Object) Integer.valueOf((int) decodedValues[i]) : (Object) Long.valueOf(decodedValues[i]));
		}
		return values;
	}

	/**
	 * Decodes DELTA_LENGTH_BYTE_ARRAY: the DELTA_BINARY_PACKED lengths of all values, followed by their bytes.
	 */
	private byte[][] decodeDeltaLengthByteArrays(final byte[] data, final int offset, final int length, final int count) throws IOException, ParquetDataException {
		final DeltaBinaryPackedDecoder lengths = DeltaBinaryPackedDecoder.decode(data, offset, length, count);
		final int end = offset + length;
		int dataPosition = lengths.getEndPosition();
		final byte[][] values = new byte[count][];
		for (int i = 0; i < count; i++) {
			final long valueLength = lengths.getValues()[i];
			if (valueLength < 0 || valueLength > end - dataPosition) {
				throw createException("Invalid length of byte array: " + valueLength, null);
			}
			values[i] = java.util.Arrays.copyOfRange(data, dataPosition, dataPosition + (int) valueLength);
			dataPosition += (int) valueLength;
		}
		return values;
	}

	/**
	 * Decodes DELTA_BYTE_ARRAY: DELTA_BINARY_PACKED prefix lengths, followed by the suffixes as
	 * DELTA_LENGTH_BYTE_ARRAY. Each value is the prefix of the previous value plus its suffix.
	 */
	private Object[] decodeDeltaByteArrays(final byte[] data, final int offset, final int length, final int count) throws IOException, ParquetDataException {
		if (physicalType != PhysicalType.BYTE_ARRAY && physicalType != PhysicalType.FIXED_LEN_BYTE_ARRAY) {
			throw createException("Encoding DELTA_BYTE_ARRAY is only supported for BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY", null);
		}
		final DeltaBinaryPackedDecoder prefixLengths = DeltaBinaryPackedDecoder.decode(data, offset, length, count);
		final int suffixesStart = prefixLengths.getEndPosition();
		final byte[][] suffixes = decodeDeltaLengthByteArrays(data, suffixesStart, offset + length - suffixesStart, count);

		final Object[] values = new Object[count];
		byte[] previousValue = new byte[0];
		for (int i = 0; i < count; i++) {
			final long prefixLength = prefixLengths.getValues()[i];
			if (prefixLength < 0 || prefixLength > previousValue.length) {
				throw createException("Invalid prefix length: " + prefixLength, null);
			}
			final byte[] value = new byte[(int) prefixLength + suffixes[i].length];
			System.arraycopy(previousValue, 0, value, 0, (int) prefixLength);
			System.arraycopy(suffixes[i], 0, value, (int) prefixLength, suffixes[i].length);
			if (physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY && value.length != typeLength) {
				throw createException("Invalid length of fixed length byte array: " + value.length, null);
			}
			previousValue = value;
			values[i] = toJava(value.clone());
		}
		return values;
	}

	/**
	 * Decodes BYTE_STREAM_SPLIT: byte k of all values is stored in stream k.
	 */
	private Object[] decodeByteStreamSplit(final byte[] data, final int offset, final int length, final int count) throws ParquetDataException {
		final int valueSize;
		switch (physicalType) {
			case PhysicalType.INT32:
			case PhysicalType.FLOAT:
				valueSize = 4;
				break;
			case PhysicalType.INT64:
			case PhysicalType.DOUBLE:
				valueSize = 8;
				break;
			case PhysicalType.FIXED_LEN_BYTE_ARRAY:
				valueSize = typeLength;
				break;
			default:
				throw createException("Encoding BYTE_STREAM_SPLIT is not supported for " + PhysicalType.getName(physicalType), null);
		}
		if (valueSize <= 0) {
			throw createException("Invalid value size for BYTE_STREAM_SPLIT: " + valueSize, null);
		}
		checkLength((long) valueSize * count, length);

		// Reassemble the values in PLAIN layout and decode them as PLAIN
		final byte[] plain = new byte[valueSize * count];
		for (int i = 0; i < count; i++) {
			for (int k = 0; k < valueSize; k++) {
				plain[i * valueSize + k] = data[offset + k * count + i];
			}
		}
		return decodePlain(plain, 0, plain.length, count);
	}

	private Object[] decodeRleBooleans(final byte[] data, final int offset, final int length, final int count) throws IOException, ParquetDataException {
		if (length < 4) {
			throw createException("Missing length of RLE encoded booleans", null);
		}
		final int rleLength = readInt32(data, offset);
		if (rleLength < 0 || rleLength > length - 4) {
			throw createException("Invalid length of RLE encoded booleans: " + rleLength, null);
		}
		final int[] bits = RleBitPackingHybridDecoder.decode(data, offset + 4, rleLength, 1, count);
		final Object[] values = new Object[count];
		for (int i = 0; i < count; i++) {
			values[i] = Boolean.valueOf(bits[i] != 0);
		}
		return values;
	}

	/**
	 * Decodes PLAIN encoded values and converts them into Java values.
	 */
	private Object[] decodePlain(final byte[] data, final int offset, final int length, final int count) throws ParquetDataException {
		final Object[] values = new Object[count];
		final int end = offset + length;
		int dataPosition = offset;
		switch (physicalType) {
			case PhysicalType.BOOLEAN:
				checkLength(((long) count + 7) / 8, end - dataPosition);
				for (int i = 0; i < count; i++) {
					values[i] = Boolean.valueOf(((data[dataPosition + i / 8] >>> (i % 8)) & 1) != 0);
				}
				return values;
			case PhysicalType.INT32:
				checkLength(4L * count, end - dataPosition);
				for (int i = 0; i < count; i++) {
					values[i] = toJava(Integer.valueOf(readInt32(data, dataPosition)));
					dataPosition += 4;
				}
				return values;
			case PhysicalType.INT64:
				checkLength(8L * count, end - dataPosition);
				for (int i = 0; i < count; i++) {
					values[i] = toJava(Long.valueOf(readInt64(data, dataPosition)));
					dataPosition += 8;
				}
				return values;
			case PhysicalType.INT96:
				checkLength(12L * count, end - dataPosition);
				for (int i = 0; i < count; i++) {
					values[i] = toJava(java.util.Arrays.copyOfRange(data, dataPosition, dataPosition + 12));
					dataPosition += 12;
				}
				return values;
			case PhysicalType.FLOAT:
				checkLength(4L * count, end - dataPosition);
				for (int i = 0; i < count; i++) {
					values[i] = toJava(Float.valueOf(Float.intBitsToFloat(readInt32(data, dataPosition))));
					dataPosition += 4;
				}
				return values;
			case PhysicalType.DOUBLE:
				checkLength(8L * count, end - dataPosition);
				for (int i = 0; i < count; i++) {
					values[i] = toJava(Double.valueOf(Double.longBitsToDouble(readInt64(data, dataPosition))));
					dataPosition += 8;
				}
				return values;
			case PhysicalType.BYTE_ARRAY:
				for (int i = 0; i < count; i++) {
					checkLength(4, end - dataPosition);
					final int valueLength = readInt32(data, dataPosition);
					dataPosition += 4;
					if (valueLength < 0) {
						throw createException("Invalid length of byte array: " + valueLength, null);
					}
					checkLength(valueLength, end - dataPosition);
					values[i] = toJava(java.util.Arrays.copyOfRange(data, dataPosition, dataPosition + valueLength));
					dataPosition += valueLength;
				}
				return values;
			case PhysicalType.FIXED_LEN_BYTE_ARRAY:
				if (typeLength <= 0) {
					throw createException("Invalid length of fixed length byte array: " + typeLength, null);
				}
				checkLength((long) typeLength * count, end - dataPosition);
				for (int i = 0; i < count; i++) {
					values[i] = toJava(java.util.Arrays.copyOfRange(data, dataPosition, dataPosition + typeLength));
					dataPosition += typeLength;
				}
				return values;
			default:
				throw createException("Unsupported physical type: " + PhysicalType.getName(physicalType), null);
		}
	}

	private Object toJava(final Object internalValue) throws ParquetDataException {
		try {
			return ValueConverter.toJavaValue(type, internalValue);
		} catch (final RuntimeException e) {
			throw createException("Invalid value for type " + type + ": " + e.getMessage(), e);
		}
	}

	private void checkLength(final long needed, final int available) throws ParquetDataException {
		if (needed > available) {
			throw createException("Unexpected end of page data", null);
		}
	}

	private static int readInt32(final byte[] data, final int position) {
		return (data[position] & 0xFF) | (data[position + 1] & 0xFF) << 8 | (data[position + 2] & 0xFF) << 16 | (data[position + 3] & 0xFF) << 24;
	}

	private static long readInt64(final byte[] data, final int position) {
		long value = 0;
		for (int i = 0; i < 8; i++) {
			value |= (data[position + i] & 0xFFL) << (8 * i);
		}
		return value;
	}
}
