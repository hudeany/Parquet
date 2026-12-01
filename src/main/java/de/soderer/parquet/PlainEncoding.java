package de.soderer.parquet;

import java.io.ByteArrayOutputStream;

/**
 * Helpers for the PLAIN encoding: little endian numbers and length prefixed byte arrays.
 */
final class PlainEncoding {
	private PlainEncoding() {
		// Static methods only
	}

	static void writeInt32(final ByteArrayOutputStream output, final int value) {
		output.write(value & 0xFF);
		output.write((value >>> 8) & 0xFF);
		output.write((value >>> 16) & 0xFF);
		output.write((value >>> 24) & 0xFF);
	}

	static void writeInt64(final ByteArrayOutputStream output, final long value) {
		for (int i = 0; i < 8; i++) {
			output.write((int) ((value >>> (8 * i)) & 0xFF));
		}
	}

	static void writeByteArray(final ByteArrayOutputStream output, final byte[] value) {
		writeInt32(output, value.length);
		output.write(value, 0, value.length);
	}

	static byte[] int32ToBytes(final int value) {
		return new byte[] { (byte) value, (byte) (value >>> 8), (byte) (value >>> 16), (byte) (value >>> 24) };
	}

	static byte[] int64ToBytes(final long value) {
		final byte[] bytes = new byte[8];
		for (int i = 0; i < 8; i++) {
			bytes[i] = (byte) (value >>> (8 * i));
		}
		return bytes;
	}
}
