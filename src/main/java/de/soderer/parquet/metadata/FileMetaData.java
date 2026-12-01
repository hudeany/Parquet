package de.soderer.parquet.metadata;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import de.soderer.parquet.thrift.ThriftCompactReader;
import de.soderer.parquet.thrift.ThriftCompactWriter;
import de.soderer.parquet.thrift.ThriftType;

/**
 * Metadata of a Parquet file, stored in the footer (Thrift struct "FileMetaData").
 */
public class FileMetaData {
	/** Column order "TYPE_ORDER": the sort order defined by the column type (member 1 of union ColumnOrder). */
	public static final int COLUMN_ORDER_TYPE_DEFINED = 1;

	/** Version of the file format (field 1). */
	public int version = 1;
	/** Flattened schema tree in depth first order, the first element is the root (field 2). */
	public List<SchemaElement> schema = new ArrayList<>();
	/** Number of rows (field 3). */
	public long numRows;
	/** Row groups (field 4). */
	public List<RowGroup> rowGroups = new ArrayList<>();
	/** Additional metadata (field 5), or null. */
	public List<KeyValue> keyValueMetadata;
	/** Name and version of the writing application (field 6), or null. */
	public String createdBy;
	/** Sort orders of the leaf columns as member ids of the union ColumnOrder (field 7), or null. */
	public List<Integer> columnOrders;
	/** Whether the file is encrypted with a plaintext footer (field 8 is present). */
	public boolean hasEncryptionAlgorithm;

	/**
	 * Creates an empty struct.
	 */
	public FileMetaData() {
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
		writer.writeI32Field(1, version);
		writer.writeFieldBegin(2, ThriftType.LIST);
		writer.writeListBegin(ThriftType.STRUCT, schema.size());
		for (final SchemaElement schemaElement : schema) {
			schemaElement.write(writer);
		}
		writer.writeI64Field(3, numRows);
		writer.writeFieldBegin(4, ThriftType.LIST);
		writer.writeListBegin(ThriftType.STRUCT, rowGroups.size());
		for (final RowGroup rowGroup : rowGroups) {
			rowGroup.write(writer);
		}
		if (keyValueMetadata != null) {
			writer.writeFieldBegin(5, ThriftType.LIST);
			writer.writeListBegin(ThriftType.STRUCT, keyValueMetadata.size());
			for (final KeyValue keyValue : keyValueMetadata) {
				keyValue.write(writer);
			}
		}
		if (createdBy != null) {
			writer.writeStringField(6, createdBy);
		}
		if (columnOrders != null) {
			writer.writeFieldBegin(7, ThriftType.LIST);
			writer.writeListBegin(ThriftType.STRUCT, columnOrders.size());
			for (final Integer columnOrder : columnOrders) {
				// Union ColumnOrder with an empty struct as member
				writer.writeStructBegin();
				writer.writeFieldBegin(columnOrder, ThriftType.STRUCT);
				writer.writeStructBegin();
				writer.writeStructEnd();
				writer.writeStructEnd();
			}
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
	public static FileMetaData read(final ThriftCompactReader reader) throws IOException {
		final FileMetaData fileMetaData = new FileMetaData();
		reader.readStructBegin();
		while (reader.readFieldBegin()) {
			switch (reader.getFieldId()) {
				case 1:
					fileMetaData.version = reader.readI32();
					break;
				case 2:
					final int schemaSize = reader.readListBegin();
					for (int i = 0; i < schemaSize; i++) {
						fileMetaData.schema.add(SchemaElement.read(reader));
					}
					break;
				case 3:
					fileMetaData.numRows = reader.readI64();
					break;
				case 4:
					final int rowGroupsSize = reader.readListBegin();
					for (int i = 0; i < rowGroupsSize; i++) {
						fileMetaData.rowGroups.add(RowGroup.read(reader));
					}
					break;
				case 5:
					final int keyValueSize = reader.readListBegin();
					fileMetaData.keyValueMetadata = new ArrayList<>();
					for (int i = 0; i < keyValueSize; i++) {
						fileMetaData.keyValueMetadata.add(KeyValue.read(reader));
					}
					break;
				case 6:
					fileMetaData.createdBy = reader.readString();
					break;
				case 7:
					final int columnOrdersSize = reader.readListBegin();
					fileMetaData.columnOrders = new ArrayList<>();
					for (int i = 0; i < columnOrdersSize; i++) {
						int memberId = 0;
						reader.readStructBegin();
						while (reader.readFieldBegin()) {
							memberId = reader.getFieldId();
							reader.skip(reader.getFieldType());
						}
						reader.readStructEnd();
						fileMetaData.columnOrders.add(memberId);
					}
					break;
				case 8:
					fileMetaData.hasEncryptionAlgorithm = true;
					reader.skip(reader.getFieldType());
					break;
				default:
					reader.skip(reader.getFieldType());
			}
		}
		reader.readStructEnd();

		if (fileMetaData.schema.isEmpty()) {
			throw new IOException("Missing schema in FileMetaData");
		}
		return fileMetaData;
	}
}
