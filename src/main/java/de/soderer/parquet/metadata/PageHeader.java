package de.soderer.parquet.metadata;

import java.io.IOException;

import de.soderer.parquet.thrift.ThriftCompactReader;
import de.soderer.parquet.thrift.ThriftCompactWriter;
import de.soderer.parquet.thrift.ThriftType;

/**
 * Header of a page, written directly before the page data (Thrift struct "PageHeader").
 *
 * <p>
 * Contains the nested structs "DataPageHeader", "DictionaryPageHeader" and "DataPageHeaderV2" as flat fields, as
 * exactly one of them is present depending on the page type.
 * </p>
 */
public class PageHeader {
	/** Page type (field 1, see {@link PageType}). */
	public int type;
	/** Uncompressed size of the page data without header (field 2). */
	public int uncompressedPageSize;
	/** Compressed size of the page data without header (field 3). */
	public int compressedPageSize;
	/** CRC32 of the page data (field 4), or null. */
	public Integer crc;

	/** DATA_PAGE / DATA_PAGE_V2 / DICTIONARY_PAGE: number of values including nulls. */
	public int numValues;
	/** DATA_PAGE / DATA_PAGE_V2 / DICTIONARY_PAGE: encoding of the values (see {@link Encoding}). */
	public int encoding;
	/** DATA_PAGE: encoding of the definition levels (see {@link Encoding}). */
	public int definitionLevelEncoding = Encoding.RLE;
	/** DATA_PAGE: encoding of the repetition levels (see {@link Encoding}). */
	public int repetitionLevelEncoding = Encoding.RLE;
	/** DATA_PAGE / DATA_PAGE_V2: statistics of the page, or null. */
	public Statistics statistics;
	/** DICTIONARY_PAGE: whether the dictionary is sorted, or null. */
	public Boolean dictionarySorted;
	/** DATA_PAGE_V2: number of null values. */
	public int numNulls;
	/** DATA_PAGE_V2: number of rows. */
	public int numRows;
	/** DATA_PAGE_V2: length of the (never compressed) definition levels. */
	public int definitionLevelsByteLength;
	/** DATA_PAGE_V2: length of the (never compressed) repetition levels. */
	public int repetitionLevelsByteLength;
	/** DATA_PAGE_V2: whether the values are compressed. */
	public boolean compressed = true;

	/**
	 * Creates an empty struct.
	 */
	public PageHeader() {
		// Empty
	}

	/**
	 * Writes this struct.
	 *
	 * @param writer the Thrift writer
	 * @throws IOException if the output cannot be written or the page type cannot be written
	 */
	public void write(final ThriftCompactWriter writer) throws IOException {
		writer.writeStructBegin();
		writer.writeI32Field(1, type);
		writer.writeI32Field(2, uncompressedPageSize);
		writer.writeI32Field(3, compressedPageSize);
		if (crc != null) {
			writer.writeI32Field(4, crc);
		}
		switch (type) {
			case PageType.DATA_PAGE:
				writer.writeFieldBegin(5, ThriftType.STRUCT);
				writer.writeStructBegin();
				writer.writeI32Field(1, numValues);
				writer.writeI32Field(2, encoding);
				writer.writeI32Field(3, definitionLevelEncoding);
				writer.writeI32Field(4, repetitionLevelEncoding);
				if (statistics != null) {
					writer.writeFieldBegin(5, ThriftType.STRUCT);
					statistics.write(writer);
				}
				writer.writeStructEnd();
				break;
			case PageType.DICTIONARY_PAGE:
				writer.writeFieldBegin(7, ThriftType.STRUCT);
				writer.writeStructBegin();
				writer.writeI32Field(1, numValues);
				writer.writeI32Field(2, encoding);
				if (dictionarySorted != null) {
					writer.writeBoolField(3, dictionarySorted);
				}
				writer.writeStructEnd();
				break;
			case PageType.DATA_PAGE_V2:
				writer.writeFieldBegin(8, ThriftType.STRUCT);
				writer.writeStructBegin();
				writer.writeI32Field(1, numValues);
				writer.writeI32Field(2, numNulls);
				writer.writeI32Field(3, numRows);
				writer.writeI32Field(4, encoding);
				writer.writeI32Field(5, definitionLevelsByteLength);
				writer.writeI32Field(6, repetitionLevelsByteLength);
				writer.writeBoolField(7, compressed);
				if (statistics != null) {
					writer.writeFieldBegin(8, ThriftType.STRUCT);
					statistics.write(writer);
				}
				writer.writeStructEnd();
				break;
			default:
				throw new IOException("Unsupported page type for writing: " + PageType.getName(type));
		}
		writer.writeStructEnd();
	}

	/**
	 * Reads this struct.
	 *
	 * @param reader the Thrift reader
	 * @return the read struct
	 * @throws IOException if the data is invalid
	 */
	public static PageHeader read(final ThriftCompactReader reader) throws IOException {
		final PageHeader pageHeader = new PageHeader();
		reader.readStructBegin();
		while (reader.readFieldBegin()) {
			switch (reader.getFieldId()) {
				case 1:
					pageHeader.type = reader.readI32();
					break;
				case 2:
					pageHeader.uncompressedPageSize = reader.readI32();
					break;
				case 3:
					pageHeader.compressedPageSize = reader.readI32();
					break;
				case 4:
					pageHeader.crc = reader.readI32();
					break;
				case 5:
					readDataPageHeader(reader, pageHeader);
					break;
				case 7:
					readDictionaryPageHeader(reader, pageHeader);
					break;
				case 8:
					readDataPageHeaderV2(reader, pageHeader);
					break;
				default:
					reader.skip(reader.getFieldType());
			}
		}
		reader.readStructEnd();

		if (pageHeader.uncompressedPageSize < 0 || pageHeader.compressedPageSize < 0) {
			throw new IOException("Invalid page size in PageHeader");
		}
		return pageHeader;
	}

	private static void readDataPageHeader(final ThriftCompactReader reader, final PageHeader pageHeader) throws IOException {
		reader.readStructBegin();
		while (reader.readFieldBegin()) {
			switch (reader.getFieldId()) {
				case 1:
					pageHeader.numValues = reader.readI32();
					break;
				case 2:
					pageHeader.encoding = reader.readI32();
					break;
				case 3:
					pageHeader.definitionLevelEncoding = reader.readI32();
					break;
				case 4:
					pageHeader.repetitionLevelEncoding = reader.readI32();
					break;
				case 5:
					pageHeader.statistics = Statistics.read(reader);
					break;
				default:
					reader.skip(reader.getFieldType());
			}
		}
		reader.readStructEnd();
	}

	private static void readDictionaryPageHeader(final ThriftCompactReader reader, final PageHeader pageHeader) throws IOException {
		reader.readStructBegin();
		while (reader.readFieldBegin()) {
			switch (reader.getFieldId()) {
				case 1:
					pageHeader.numValues = reader.readI32();
					break;
				case 2:
					pageHeader.encoding = reader.readI32();
					break;
				case 3:
					pageHeader.dictionarySorted = reader.readBool();
					break;
				default:
					reader.skip(reader.getFieldType());
			}
		}
		reader.readStructEnd();
	}

	private static void readDataPageHeaderV2(final ThriftCompactReader reader, final PageHeader pageHeader) throws IOException {
		reader.readStructBegin();
		while (reader.readFieldBegin()) {
			switch (reader.getFieldId()) {
				case 1:
					pageHeader.numValues = reader.readI32();
					break;
				case 2:
					pageHeader.numNulls = reader.readI32();
					break;
				case 3:
					pageHeader.numRows = reader.readI32();
					break;
				case 4:
					pageHeader.encoding = reader.readI32();
					break;
				case 5:
					pageHeader.definitionLevelsByteLength = reader.readI32();
					break;
				case 6:
					pageHeader.repetitionLevelsByteLength = reader.readI32();
					break;
				case 7:
					pageHeader.compressed = reader.readBool();
					break;
				case 8:
					pageHeader.statistics = Statistics.read(reader);
					break;
				default:
					reader.skip(reader.getFieldType());
			}
		}
		reader.readStructEnd();
	}
}
