package de.soderer.parquet.metadata;

import java.io.IOException;

import de.soderer.parquet.thrift.ThriftCompactReader;
import de.soderer.parquet.thrift.ThriftCompactWriter;

/**
 * Key value pair of additional metadata (Thrift struct "KeyValue").
 */
public class KeyValue {
	/** Key (field 1). */
	public String key;
	/** Value (field 2), or null. */
	public String value;

	/**
	 * Creates an empty key value pair.
	 */
	public KeyValue() {
		// Empty
	}

	/**
	 * Creates a key value pair.
	 *
	 * @param key the key
	 * @param value the value, or null
	 */
	public KeyValue(final String key, final String value) {
		this.key = key;
		this.value = value;
	}

	/**
	 * Writes this struct.
	 *
	 * @param writer the Thrift writer
	 * @throws IOException if the output cannot be written
	 */
	public void write(final ThriftCompactWriter writer) throws IOException {
		writer.writeStructBegin();
		writer.writeStringField(1, key);
		if (value != null) {
			writer.writeStringField(2, value);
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
	public static KeyValue read(final ThriftCompactReader reader) throws IOException {
		final KeyValue keyValue = new KeyValue();
		reader.readStructBegin();
		while (reader.readFieldBegin()) {
			switch (reader.getFieldId()) {
				case 1:
					keyValue.key = reader.readString();
					break;
				case 2:
					keyValue.value = reader.readString();
					break;
				default:
					reader.skip(reader.getFieldType());
			}
		}
		reader.readStructEnd();

		if (keyValue.key == null) {
			throw new IOException("Missing required field 'key' in KeyValue");
		}
		return keyValue;
	}
}
