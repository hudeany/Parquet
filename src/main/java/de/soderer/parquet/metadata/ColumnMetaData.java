package de.soderer.parquet.metadata;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import de.soderer.parquet.thrift.ThriftCompactReader;
import de.soderer.parquet.thrift.ThriftCompactWriter;
import de.soderer.parquet.thrift.ThriftType;

/**
 * Metadata of a column chunk (Thrift struct "ColumnMetaData").
 */
public class ColumnMetaData {
	/** Physical type (field 1, see {@link PhysicalType}). */
	public int type;
	/** All encodings used in this column chunk (field 2, see {@link Encoding}). */
	public List<Integer> encodings = new ArrayList<>();
	/** Path of the column in the schema (field 3). */
	public List<String> pathInSchema = new ArrayList<>();
	/** Compression codec (field 4, see {@link CompressionCodec}). */
	public int codec;
	/** Number of values including nulls (field 5). */
	public long numValues;
	/** Size of all pages including headers, uncompressed (field 6). */
	public long totalUncompressedSize;
	/** Size of all pages including headers, compressed (field 7). */
	public long totalCompressedSize;
	/** Additional metadata (field 8), or null. */
	public List<KeyValue> keyValueMetadata;
	/** File offset of the first data page (field 9). */
	public long dataPageOffset;
	/** File offset of the index page (field 10), or null. */
	public Long indexPageOffset;
	/** File offset of the dictionary page (field 11), or null. */
	public Long dictionaryPageOffset;
	/** Statistics of this column chunk (field 12), or null. */
	public Statistics statistics;

	/**
	 * Creates an empty struct.
	 */
	public ColumnMetaData() {
		// Empty
	}

	/**
	 * Writes this struct.
	 *
	 * @param writer the Thrift writer
	 * @throws IOException if the output cannot be written
	 */
	public void write(final ThriftCompactWriter writer) throws IOException {
		writer.writeStructBegin();
		writer.writeI32Field(1, type);
		writer.writeFieldBegin(2, ThriftType.LIST);
		writer.writeListBegin(ThriftType.I32, encodings.size());
		for (final Integer encoding : encodings) {
			writer.writeI32(encoding);
		}
		writer.writeFieldBegin(3, ThriftType.LIST);
		writer.writeListBegin(ThriftType.BINARY, pathInSchema.size());
		for (final String pathPart : pathInSchema) {
			writer.writeString(pathPart);
		}
		writer.writeI32Field(4, codec);
		writer.writeI64Field(5, numValues);
		writer.writeI64Field(6, totalUncompressedSize);
		writer.writeI64Field(7, totalCompressedSize);
		if (keyValueMetadata != null) {
			writer.writeFieldBegin(8, ThriftType.LIST);
			writer.writeListBegin(ThriftType.STRUCT, keyValueMetadata.size());
			for (final KeyValue keyValue : keyValueMetadata) {
				keyValue.write(writer);
			}
		}
		writer.writeI64Field(9, dataPageOffset);
		if (indexPageOffset != null) {
			writer.writeI64Field(10, indexPageOffset);
		}
		if (dictionaryPageOffset != null) {
			writer.writeI64Field(11, dictionaryPageOffset);
		}
		if (statistics != null) {
			writer.writeFieldBegin(12, ThriftType.STRUCT);
			statistics.write(writer);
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
	public static ColumnMetaData read(final ThriftCompactReader reader) throws IOException {
		final ColumnMetaData columnMetaData = new ColumnMetaData();
		boolean typeFound = false;
		boolean dataPageOffsetFound = false;
		reader.readStructBegin();
		while (reader.readFieldBegin()) {
			switch (reader.getFieldId()) {
				case 1:
					columnMetaData.type = reader.readI32();
					typeFound = true;
					break;
				case 2:
					final int encodingsSize = reader.readListBegin();
					for (int i = 0; i < encodingsSize; i++) {
						columnMetaData.encodings.add(reader.readI32());
					}
					break;
				case 3:
					final int pathSize = reader.readListBegin();
					for (int i = 0; i < pathSize; i++) {
						columnMetaData.pathInSchema.add(reader.readString());
					}
					break;
				case 4:
					columnMetaData.codec = reader.readI32();
					break;
				case 5:
					columnMetaData.numValues = reader.readI64();
					break;
				case 6:
					columnMetaData.totalUncompressedSize = reader.readI64();
					break;
				case 7:
					columnMetaData.totalCompressedSize = reader.readI64();
					break;
				case 8:
					final int keyValueSize = reader.readListBegin();
					columnMetaData.keyValueMetadata = new ArrayList<>();
					for (int i = 0; i < keyValueSize; i++) {
						columnMetaData.keyValueMetadata.add(KeyValue.read(reader));
					}
					break;
				case 9:
					columnMetaData.dataPageOffset = reader.readI64();
					dataPageOffsetFound = true;
					break;
				case 10:
					columnMetaData.indexPageOffset = reader.readI64();
					break;
				case 11:
					columnMetaData.dictionaryPageOffset = reader.readI64();
					break;
				case 12:
					columnMetaData.statistics = Statistics.read(reader);
					break;
				default:
					reader.skip(reader.getFieldType());
			}
		}
		reader.readStructEnd();

		if (!typeFound || !dataPageOffsetFound || columnMetaData.pathInSchema.isEmpty()) {
			throw new IOException("Missing required fields in ColumnMetaData");
		}
		return columnMetaData;
	}
}
