package de.soderer.parquet.thrift;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Writer for the Thrift Compact Protocol, as used for the metadata of Parquet files.
 *
 * <p>
 * Only the parts of the protocol needed by Parquet are supported: structs, lists, binaries and the integer and
 * boolean types. Fields must be written in ascending field id order within each struct.
 * </p>
 */
public class ThriftCompactWriter {
	private final OutputStream outputStream;
	private final Deque<Integer> lastFieldIdStack = new ArrayDeque<>();
	private int lastFieldId = 0;

	/**
	 * Creates the writer.
	 *
	 * @param outputStream the stream to write to (not closed by this writer)
	 */
	public ThriftCompactWriter(final OutputStream outputStream) {
		this.outputStream = outputStream;
	}

	/**
	 * Starts a struct. Must be followed by its fields and {@link #writeStructEnd()}.
	 */
	public void writeStructBegin() {
		lastFieldIdStack.push(lastFieldId);
		lastFieldId = 0;
	}

	/**
	 * Ends a struct by writing the stop marker.
	 *
	 * @throws IOException if the output cannot be written
	 */
	public void writeStructEnd() throws IOException {
		outputStream.write(ThriftType.STOP);
		lastFieldId = lastFieldIdStack.pop();
	}

	/**
	 * Writes the header of a field. Boolean fields must be written with {@link #writeBoolField(int, boolean)}.
	 *
	 * @param fieldId the field id
	 * @param thriftType the compact type of the field (see {@link ThriftType})
	 * @throws IOException if the output cannot be written
	 */
	public void writeFieldBegin(final int fieldId, final int thriftType) throws IOException {
		final int delta = fieldId - lastFieldId;
		if (delta > 0 && delta <= 15) {
			outputStream.write((delta << 4) | thriftType);
		} else {
			outputStream.write(thriftType);
			writeVarint(zigzag32(fieldId));
		}
		lastFieldId = fieldId;
	}

	/**
	 * Writes a boolean field (the value is part of the field header in the compact protocol).
	 *
	 * @param fieldId the field id
	 * @param value the value
	 * @throws IOException if the output cannot be written
	 */
	public void writeBoolField(final int fieldId, final boolean value) throws IOException {
		writeFieldBegin(fieldId, value ? ThriftType.BOOLEAN_TRUE : ThriftType.BOOLEAN_FALSE);
	}

	/**
	 * Writes an i8 (single byte) field.
	 *
	 * @param fieldId the field id
	 * @param value the value
	 * @throws IOException if the output cannot be written
	 */
	public void writeI8Field(final int fieldId, final byte value) throws IOException {
		writeFieldBegin(fieldId, ThriftType.BYTE);
		outputStream.write(value);
	}

	/**
	 * Writes an i32 field.
	 *
	 * @param fieldId the field id
	 * @param value the value
	 * @throws IOException if the output cannot be written
	 */
	public void writeI32Field(final int fieldId, final int value) throws IOException {
		writeFieldBegin(fieldId, ThriftType.I32);
		writeI32(value);
	}

	/**
	 * Writes an i64 field.
	 *
	 * @param fieldId the field id
	 * @param value the value
	 * @throws IOException if the output cannot be written
	 */
	public void writeI64Field(final int fieldId, final long value) throws IOException {
		writeFieldBegin(fieldId, ThriftType.I64);
		writeI64(value);
	}

	/**
	 * Writes a binary field.
	 *
	 * @param fieldId the field id
	 * @param value the value
	 * @throws IOException if the output cannot be written
	 */
	public void writeBinaryField(final int fieldId, final byte[] value) throws IOException {
		writeFieldBegin(fieldId, ThriftType.BINARY);
		writeBinary(value);
	}

	/**
	 * Writes a string field (UTF-8 encoded binary).
	 *
	 * @param fieldId the field id
	 * @param value the value
	 * @throws IOException if the output cannot be written
	 */
	public void writeStringField(final int fieldId, final String value) throws IOException {
		writeBinaryField(fieldId, value.getBytes(StandardCharsets.UTF_8));
	}

	/**
	 * Writes the header of a list. Must be followed by exactly size elements.
	 *
	 * @param elementType the compact type of the elements (see {@link ThriftType})
	 * @param size the number of elements
	 * @throws IOException if the output cannot be written
	 */
	public void writeListBegin(final int elementType, final int size) throws IOException {
		if (size < 15) {
			outputStream.write((size << 4) | elementType);
		} else {
			outputStream.write(0xF0 | elementType);
			writeVarint(size);
		}
	}

	/**
	 * Writes an i32 value (e.g. a list element).
	 *
	 * @param value the value
	 * @throws IOException if the output cannot be written
	 */
	public void writeI32(final int value) throws IOException {
		writeVarint(zigzag32(value));
	}

	/**
	 * Writes an i64 value (e.g. a list element).
	 *
	 * @param value the value
	 * @throws IOException if the output cannot be written
	 */
	public void writeI64(final long value) throws IOException {
		writeVarint64(zigzag64(value));
	}

	/**
	 * Writes a binary value (e.g. a list element).
	 *
	 * @param value the value
	 * @throws IOException if the output cannot be written
	 */
	public void writeBinary(final byte[] value) throws IOException {
		writeVarint(value.length);
		outputStream.write(value);
	}

	/**
	 * Writes a string value (UTF-8 encoded binary, e.g. a list element).
	 *
	 * @param value the value
	 * @throws IOException if the output cannot be written
	 */
	public void writeString(final String value) throws IOException {
		writeBinary(value.getBytes(StandardCharsets.UTF_8));
	}

	private void writeVarint(final int value) throws IOException {
		int remaining = value;
		while ((remaining & ~0x7F) != 0) {
			outputStream.write((remaining & 0x7F) | 0x80);
			remaining >>>= 7;
		}
		outputStream.write(remaining);
	}

	private void writeVarint64(final long value) throws IOException {
		long remaining = value;
		while ((remaining & ~0x7FL) != 0) {
			outputStream.write((int) ((remaining & 0x7F) | 0x80));
			remaining >>>= 7;
		}
		outputStream.write((int) remaining);
	}

	private static int zigzag32(final int value) {
		return (value << 1) ^ (value >> 31);
	}

	private static long zigzag64(final long value) {
		return (value << 1) ^ (value >> 63);
	}
}
