package de.soderer.parquet.encoding;

import java.io.ByteArrayOutputStream;

/**
 * Encoder for the Parquet "RLE / bit packing hybrid" encoding, used for definition and repetition levels and for
 * dictionary indices.
 *
 * <p>
 * Runs of at least 8 equal values are written as RLE runs, all other values as bit packed groups of 8 values. The
 * last bit packed group is padded with zeros, the reader knows the number of values from the page header.
 * </p>
 */
public final class RleBitPackingHybridEncoder {
	private RleBitPackingHybridEncoder() {
		// Static methods only
	}

	/**
	 * Encodes values.
	 *
	 * @param values the values, each must fit into bitWidth bits
	 * @param count the number of values to encode from the start of the array
	 * @param bitWidth the bit width of the values (0 to 32)
	 * @return the encoded data without length prefix
	 */
	public static byte[] encode(final int[] values, final int count, final int bitWidth) {
		if (bitWidth < 0 || bitWidth > 32) {
			throw new IllegalArgumentException("Invalid bit width: " + bitWidth);
		} else if (count < 0 || count > values.length) {
			throw new IllegalArgumentException("Invalid count: " + count);
		}

		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		final int[] literals = new int[Math.max(8, count + 8)];
		int literalCount = 0;

		int index = 0;
		while (index < count) {
			final int value = values[index];
			int runLength = 1;
			while (index + runLength < count && values[index + runLength] == value) {
				runLength++;
			}

			if (runLength >= 8) {
				// Bit packed groups must be complete, so fill up the open group with values of the run first
				if (literalCount % 8 != 0) {
					final int padding = 8 - (literalCount % 8);
					for (int i = 0; i < padding; i++) {
						literals[literalCount++] = value;
					}
					runLength -= padding;
					index += padding;
				}

				if (runLength >= 8) {
					writeBitPacked(output, literals, literalCount, bitWidth);
					literalCount = 0;
					writeRleRun(output, value, runLength, bitWidth);
				} else {
					for (int i = 0; i < runLength; i++) {
						literals[literalCount++] = value;
					}
				}
			} else {
				for (int i = 0; i < runLength; i++) {
					literals[literalCount++] = value;
				}
			}
			index += runLength;
		}
		writeBitPacked(output, literals, literalCount, bitWidth);

		return output.toByteArray();
	}

	/**
	 * Returns the number of bits needed to store values up to maxValue.
	 *
	 * @param maxValue the maximum value (not negative)
	 * @return the bit width
	 */
	public static int getBitWidth(final int maxValue) {
		return 32 - Integer.numberOfLeadingZeros(maxValue);
	}

	private static void writeRleRun(final ByteArrayOutputStream output, final int value, final int runLength, final int bitWidth) {
		writeUnsignedVarint(output, runLength << 1);
		final int byteWidth = (bitWidth + 7) / 8;
		for (int i = 0; i < byteWidth; i++) {
			output.write((value >>> (8 * i)) & 0xFF);
		}
	}

	private static void writeBitPacked(final ByteArrayOutputStream output, final int[] literals, final int literalCount, final int bitWidth) {
		if (literalCount == 0) {
			return;
		}

		final int groupCount = (literalCount + 7) / 8;
		writeUnsignedVarint(output, (groupCount << 1) | 1);

		// Values are packed starting at the least significant bit of each byte
		long buffer = 0;
		int bitsInBuffer = 0;
		final long mask = bitWidth == 32 ? 0xFFFFFFFFL : (1L << bitWidth) - 1;
		for (int i = 0; i < groupCount * 8; i++) {
			final long value = i < literalCount ? literals[i] & mask : 0;
			buffer |= value << bitsInBuffer;
			bitsInBuffer += bitWidth;
			while (bitsInBuffer >= 8) {
				output.write((int) (buffer & 0xFF));
				buffer >>>= 8;
				bitsInBuffer -= 8;
			}
		}
		// groupCount * 8 * bitWidth is always a multiple of 8, so no bits remain
	}

	private static void writeUnsignedVarint(final ByteArrayOutputStream output, final int value) {
		int remaining = value;
		while ((remaining & ~0x7F) != 0) {
			output.write((remaining & 0x7F) | 0x80);
			remaining >>>= 7;
		}
		output.write(remaining);
	}
}
