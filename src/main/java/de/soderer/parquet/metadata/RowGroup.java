package de.soderer.parquet.metadata;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import de.soderer.parquet.thrift.ThriftCompactReader;
import de.soderer.parquet.thrift.ThriftCompactWriter;
import de.soderer.parquet.thrift.ThriftType;

/**
 * Row group, a horizontal partition of the data with one column chunk per column (Thrift struct "RowGroup").
 */
public class RowGroup {
	/** Column chunks in the order of the schema leaves (field 1). */
	public List<ColumnChunk> columns = new ArrayList<>();
	/** Total uncompressed size of the column data (field 2). */
	public long totalByteSize;
	/** Number of rows (field 3). */
	public long numRows;
	/** File offset of the first page of the row group (field 5), or null. */
	public Long fileOffset;
	/** Total compressed size of the column chunks (field 6), or null. */
	public Long totalCompressedSize;
	/** Ordinal of the row group in the file (field 7), or null. */
	public Short ordinal;

	/**
	 * Creates an empty struct.
	 */
	public RowGroup() {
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
		writer.writeFieldBegin(1, ThriftType.LIST);
		writer.writeListBegin(ThriftType.STRUCT, columns.size());
		for (final ColumnChunk columnChunk : columns) {
			columnChunk.write(writer);
		}
		writer.writeI64Field(2, totalByteSize);
		writer.writeI64Field(3, numRows);
		if (fileOffset != null) {
			writer.writeI64Field(5, fileOffset);
		}
		if (totalCompressedSize != null) {
			writer.writeI64Field(6, totalCompressedSize);
		}
		if (ordinal != null) {
			writer.writeFieldBegin(7, ThriftType.I16);
			writer.writeI32(ordinal);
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
	public static RowGroup read(final ThriftCompactReader reader) throws IOException {
		final RowGroup rowGroup = new RowGroup();
		reader.readStructBegin();
		while (reader.readFieldBegin()) {
			switch (reader.getFieldId()) {
				case 1:
					final int size = reader.readListBegin();
					for (int i = 0; i < size; i++) {
						rowGroup.columns.add(ColumnChunk.read(reader));
					}
					break;
				case 2:
					rowGroup.totalByteSize = reader.readI64();
					break;
				case 3:
					rowGroup.numRows = reader.readI64();
					break;
				case 5:
					rowGroup.fileOffset = reader.readI64();
					break;
				case 6:
					rowGroup.totalCompressedSize = reader.readI64();
					break;
				case 7:
					rowGroup.ordinal = reader.readI16();
					break;
				default:
					reader.skip(reader.getFieldType());
			}
		}
		reader.readStructEnd();
		return rowGroup;
	}
}
