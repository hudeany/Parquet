package de.soderer.parquet.thrift;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Reader for the Thrift Compact Protocol, as used for the metadata of Parquet files.
 *
 * <p>
 * Reads from a byte array (the footer or a page header is always read into memory first). All lengths and sizes are
 * checked against the remaining data, so damaged or malicious data causes an {@link IOException} instead of huge
 * allocations.
 * </p>
 *
 * <p>
 * Usage pattern for a struct:
 * </p>
 *
 * <pre>
 * reader.readStructBegin();
 * while (reader.readFieldBegin()) {
 * 	switch (reader.getFieldId()) {
 * 		case 1:
 * 			value = reader.readI32();
 * 			break;
 * 		default:
 * 			reader.skip(reader.getFieldType());
 * 	}
 * }
 * reader.readStructEnd();
 * </pre>
 */
public class ThriftCompactReader {
	/** Maximum nesting depth of structs and containers, to prevent stack overflows on malicious data. */
	public static final int MAX_NESTING_DEPTH = 64;

	private final byte[] data;
	private final int endPosition;
	private int position;

	private final Deque<Integer> lastFieldIdStack = new ArrayDeque<>();
	private int lastFieldId = 0;
	private int fieldId = 0;
	private int fieldType = ThriftType.STOP;
	private Boolean pendingBooleanFieldValue = null;
	private int listElementType = ThriftType.STOP;
	private int nestingDepth = 0;

	/**
	 * Creates the reader for the whole byte array.
	 *
	 * @param data the data
	 */
	public ThriftCompactReader(final byte[] data) {
		this(data, 0, data.length);
	}

	/**
	 * Creates the reader for a part of the byte array.
	 *
	 * @param data the data
	 * @param offset start position of the Thrift data
	 * @param length maximum length of the Thrift data
	 */
	public ThriftCompactReader(final byte[] data, final int offset, final int length) {
		if (offset < 0 || length < 0 || offset > data.length || length > data.length - offset) {
			throw new IllegalArgumentException("Invalid offset or length");
		}
		this.data = data;
		position = offset;
		endPosition = offset + length;
	}

	/**
	 * Returns the current read position within the byte array.
	 *
	 * @return the position of the next byte to read
	 */
	public int getPosition() {
		return position;
	}

	/**
	 * Starts reading a struct.
	 *
	 * @throws IOException if the nesting depth is exceeded
	 */
	public void readStructBegin() throws IOException {
		increaseNestingDepth();
		lastFieldIdStack.push(lastFieldId);
		lastFieldId = 0;
	}

	/**
	 * Ends reading a struct. Must be called after {@link #readFieldBegin()} returned false.
	 */
	public void readStructEnd() {
		lastFieldId = lastFieldIdStack.pop();
		nestingDepth--;
	}

	/**
	 * Reads the next field header of the current struct.
	 *
	 * @return true if a field follows (see {@link #getFieldId()} and {@link #getFieldType()}), false at the end of the struct
	 * @throws IOException if the data is invalid or ends unexpectedly
	 */
	public boolean readFieldBegin() throws IOException {
		final int header = readByte() & 0xFF;
		final int type = header & 0x0F;
		if (type == ThriftType.STOP) {
			fieldType = ThriftType.STOP;
			return false;
		}

		final int delta = header >>> 4;
		if (delta == 0) {
			fieldId = unzigzag32(readVarint32());
		} else {
			fieldId = lastFieldId + delta;
		}
		lastFieldId = fieldId;
		fieldType = type;

		if (type == ThriftType.BOOLEAN_TRUE) {
			pendingBooleanFieldValue = Boolean.TRUE;
		} else if (type == ThriftType.BOOLEAN_FALSE) {
			pendingBooleanFieldValue = Boolean.FALSE;
		} else {
			pendingBooleanFieldValue = null;
		}
		return true;
	}

	/**
	 * Returns the id of the field read by {@link #readFieldBegin()}.
	 *
	 * @return the field id
	 */
	public int getFieldId() {
		return fieldId;
	}

	/**
	 * Returns the compact type of the field read by {@link #readFieldBegin()}.
	 *
	 * @return the compact type (see {@link ThriftType})
	 */
	public int getFieldType() {
		return fieldType;
	}

	/**
	 * Reads a boolean value. For a boolean field the value is taken from the field header, within a list one byte is read.
	 *
	 * @return the value
	 * @throws IOException if the data is invalid or ends unexpectedly
	 */
	public boolean readBool() throws IOException {
		if (pendingBooleanFieldValue != null) {
			final boolean value = pendingBooleanFieldValue;
			pendingBooleanFieldValue = null;
			return value;
		} else {
			// List elements: 1 is true, everything else (0 or 2) false
			return readByte() == ThriftType.BOOLEAN_TRUE;
		}
	}

	/**
	 * Reads a single byte value (i8).
	 *
	 * @return the value
	 * @throws IOException if the data ends unexpectedly
	 */
	public byte readI8() throws IOException {
		return readByte();
	}

	/**
	 * Reads an i16 value.
	 *
	 * @return the value
	 * @throws IOException if the data is invalid or ends unexpectedly
	 */
	public short readI16() throws IOException {
		return (short) unzigzag32(readVarint32());
	}

	/**
	 * Reads an i32 value.
	 *
	 * @return the value
	 * @throws IOException if the data is invalid or ends unexpectedly
	 */
	public int readI32() throws IOException {
		return unzigzag32(readVarint32());
	}

	/**
	 * Reads an i64 value.
	 *
	 * @return the value
	 * @throws IOException if the data is invalid or ends unexpectedly
	 */
	public long readI64() throws IOException {
		return unzigzag64(readVarint64());
	}

	/**
	 * Reads a double value.
	 *
	 * @return the value
	 * @throws IOException if the data ends unexpectedly
	 */
	public double readDouble() throws IOException {
		checkAvailable(8);
		long bits = 0;
		for (int i = 0; i < 8; i++) {
			bits |= (data[position + i] & 0xFFL) << (8 * i);
		}
		position += 8;
		return Double.longBitsToDouble(bits);
	}

	/**
	 * Reads a binary value.
	 *
	 * @return the value
	 * @throws IOException if the data is invalid or ends unexpectedly
	 */
	public byte[] readBinary() throws IOException {
		final int length = readVarint32();
		if (length < 0) {
			throw new IOException("Invalid binary length: " + Integer.toUnsignedString(length));
		}
		checkAvailable(length);
		final byte[] value = new byte[length];
		System.arraycopy(data, position, value, 0, length);
		position += length;
		return value;
	}

	/**
	 * Reads a string value (UTF-8 encoded binary).
	 *
	 * @return the value
	 * @throws IOException if the data is invalid or ends unexpectedly
	 */
	public String readString() throws IOException {
		return new String(readBinary(), StandardCharsets.UTF_8);
	}

	/**
	 * Reads the header of a list (or set). The element type is available via {@link #getListElementType()}.
	 *
	 * @return the number of elements
	 * @throws IOException if the data is invalid or ends unexpectedly
	 */
	public int readListBegin() throws IOException {
		final int header = readByte() & 0xFF;
		listElementType = header & 0x0F;
		int size = header >>> 4;
		if (size == 15) {
			size = readVarint32();
		}
		// Each element needs at least one byte (except empty structs, which need at least the stop byte)
		if (size < 0 || size > endPosition - position) {
			throw new IOException("Invalid list size: " + Integer.toUnsignedString(size));
		}
		return size;
	}

	/**
	 * Returns the element type of the list read by {@link #readListBegin()}.
	 *
	 * @return the compact type of the elements (see {@link ThriftType})
	 */
	public int getListElementType() {
		return listElementType;
	}

	/**
	 * Skips a value of the given type, including nested structs and containers.
	 *
	 * @param thriftType the compact type of the value (see {@link ThriftType})
	 * @throws IOException if the data is invalid or ends unexpectedly
	 */
	public void skip(final int thriftType) throws IOException {
		switch (thriftType) {
			case ThriftType.BOOLEAN_TRUE:
			case ThriftType.BOOLEAN_FALSE:
				readBool();
				break;
			case ThriftType.BYTE:
				readByte();
				break;
			case ThriftType.I16:
			case ThriftType.I32:
				readVarint32();
				break;
			case ThriftType.I64:
				readVarint64();
				break;
			case ThriftType.DOUBLE:
				checkAvailable(8);
				position += 8;
				break;
			case ThriftType.BINARY:
				readBinary();
				break;
			case ThriftType.LIST:
			case ThriftType.SET:
				increaseNestingDepth();
				final int size = readListBegin();
				final int elementType = listElementType;
				for (int i = 0; i < size; i++) {
					skipElement(elementType);
				}
				nestingDepth--;
				break;
			case ThriftType.MAP:
				increaseNestingDepth();
				final int mapSize = readVarint32();
				if (mapSize < 0 || mapSize > endPosition - position) {
					throw new IOException("Invalid map size: " + Integer.toUnsignedString(mapSize));
				}
				if (mapSize > 0) {
					final int keyValueTypes = readByte() & 0xFF;
					for (int i = 0; i < mapSize; i++) {
						skipElement(keyValueTypes >>> 4);
						skipElement(keyValueTypes & 0x0F);
					}
				}
				nestingDepth--;
				break;
			case ThriftType.STRUCT:
				readStructBegin();
				while (readFieldBegin()) {
					skip(fieldType);
				}
				readStructEnd();
				break;
			default:
				throw new IOException("Invalid Thrift type: " + thriftType);
		}
	}

	private void skipElement(final int elementType) throws IOException {
		if (elementType == ThriftType.BOOLEAN_TRUE || elementType == ThriftType.BOOLEAN_FALSE) {
			// Booleans within containers are a single byte
			readByte();
		} else {
			skip(elementType);
		}
	}

	private void increaseNestingDepth() throws IOException {
		nestingDepth++;
		if (nestingDepth > MAX_NESTING_DEPTH) {
			throw new IOException("Thrift data is nested too deeply");
		}
	}

	private byte readByte() throws IOException {
		checkAvailable(1);
		return data[position++];
	}

	private void checkAvailable(final int length) throws IOException {
		if (length > endPosition - position) {
			throw new IOException("Unexpected end of Thrift data");
		}
	}

	private int readVarint32() throws IOException {
		int result = 0;
		for (int shift = 0; shift < 35; shift += 7) {
			final int nextByte = readByte();
			result |= (nextByte & 0x7F) << shift;
			if ((nextByte & 0x80) == 0) {
				return result;
			}
		}
		throw new IOException("Invalid varint32");
	}

	private long readVarint64() throws IOException {
		long result = 0;
		for (int shift = 0; shift < 70; shift += 7) {
			final int nextByte = readByte();
			result |= (long) (nextByte & 0x7F) << shift;
			if ((nextByte & 0x80) == 0) {
				return result;
			}
		}
		throw new IOException("Invalid varint64");
	}

	private static int unzigzag32(final int value) {
		return (value >>> 1) ^ -(value & 1);
	}

	private static long unzigzag64(final long value) {
		return (value >>> 1) ^ -(value & 1);
	}
}
