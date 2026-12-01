package de.soderer.parquet.metadata;

import java.io.IOException;

import de.soderer.parquet.thrift.ThriftCompactReader;
import de.soderer.parquet.thrift.ThriftCompactWriter;
import de.soderer.parquet.thrift.ThriftType;

/**
 * Column chunk of a row group (Thrift struct "ColumnChunk").
 */
public class ColumnChunk {
	/** Path of an external file containing the data (field 1), or null if the data is in this file. */
	public String filePath;
	/** Deprecated file offset of the column chunk (field 2). */
	public long fileOffset;
	/** Metadata of the column chunk (field 3), or null if encrypted. */
	public ColumnMetaData metaData;

	/**
	 * Creates an empty struct.
	 */
	public ColumnChunk() {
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
		if (filePath != null) {
			writer.writeStringField(1, filePath);
		}
		writer.writeI64Field(2, fileOffset);
		if (metaData != null) {
			writer.writeFieldBegin(3, ThriftType.STRUCT);
			metaData.write(writer);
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
	public static ColumnChunk read(final ThriftCompactReader reader) throws IOException {
		final ColumnChunk columnChunk = new ColumnChunk();
		reader.readStructBegin();
		while (reader.readFieldBegin()) {
			switch (reader.getFieldId()) {
				case 1:
					columnChunk.filePath = reader.readString();
					break;
				case 2:
					columnChunk.fileOffset = reader.readI64();
					break;
				case 3:
					columnChunk.metaData = ColumnMetaData.read(reader);
					break;
				default:
					reader.skip(reader.getFieldType());
			}
		}
		reader.readStructEnd();
		return columnChunk;
	}
}
