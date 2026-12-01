package de.soderer.parquet.metadata;

import java.io.IOException;

import de.soderer.parquet.thrift.ThriftCompactReader;
import de.soderer.parquet.thrift.ThriftCompactWriter;
import de.soderer.parquet.thrift.ThriftType;

/**
 * Element of the flattened schema tree (Thrift struct "SchemaElement").
 *
 * <p>
 * The first element is the root group, whose numChildren is the number of top level columns. Leaf elements have a
 * physical type.
 * </p>
 */
public class SchemaElement {
	/** Physical type of a leaf (field 1, see {@link PhysicalType}), or null for groups. */
	public Integer type;
	/** Length of a FIXED_LEN_BYTE_ARRAY (field 2), or null. */
	public Integer typeLength;
	/** Repetition (field 3, see {@link FieldRepetitionType}), or null for the root element. */
	public Integer repetitionType;
	/** Name of the column or group (field 4). */
	public String name;
	/** Number of children of a group (field 5), or null for leaves. */
	public Integer numChildren;
	/** Legacy logical type (field 6, see {@link ConvertedType}), or null. */
	public Integer convertedType;
	/** Legacy decimal scale (field 7), or null. */
	public Integer scale;
	/** Legacy decimal precision (field 8), or null. */
	public Integer precision;
	/** Field id of the original schema (field 9), or null. */
	public Integer fieldId;
	/** Logical type (field 10), or null. */
	public LogicalType logicalType;

	/**
	 * Creates an empty struct.
	 */
	public SchemaElement() {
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
		if (type != null) {
			writer.writeI32Field(1, type);
		}
		if (typeLength != null) {
			writer.writeI32Field(2, typeLength);
		}
		if (repetitionType != null) {
			writer.writeI32Field(3, repetitionType);
		}
		writer.writeStringField(4, name);
		if (numChildren != null) {
			writer.writeI32Field(5, numChildren);
		}
		if (convertedType != null) {
			writer.writeI32Field(6, convertedType);
		}
		if (scale != null) {
			writer.writeI32Field(7, scale);
		}
		if (precision != null) {
			writer.writeI32Field(8, precision);
		}
		if (fieldId != null) {
			writer.writeI32Field(9, fieldId);
		}
		if (logicalType != null) {
			writer.writeFieldBegin(10, ThriftType.STRUCT);
			logicalType.write(writer);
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
	public static SchemaElement read(final ThriftCompactReader reader) throws IOException {
		final SchemaElement schemaElement = new SchemaElement();
		reader.readStructBegin();
		while (reader.readFieldBegin()) {
			switch (reader.getFieldId()) {
				case 1:
					schemaElement.type = reader.readI32();
					break;
				case 2:
					schemaElement.typeLength = reader.readI32();
					break;
				case 3:
					schemaElement.repetitionType = reader.readI32();
					break;
				case 4:
					schemaElement.name = reader.readString();
					break;
				case 5:
					schemaElement.numChildren = reader.readI32();
					break;
				case 6:
					schemaElement.convertedType = reader.readI32();
					break;
				case 7:
					schemaElement.scale = reader.readI32();
					break;
				case 8:
					schemaElement.precision = reader.readI32();
					break;
				case 9:
					schemaElement.fieldId = reader.readI32();
					break;
				case 10:
					schemaElement.logicalType = LogicalType.read(reader);
					break;
				default:
					reader.skip(reader.getFieldType());
			}
		}
		reader.readStructEnd();

		if (schemaElement.name == null) {
			throw new IOException("Missing required field 'name' in SchemaElement");
		}
		return schemaElement;
	}
}
