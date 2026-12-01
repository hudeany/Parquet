package de.soderer.parquet.encoding;

import java.io.IOException;

/**
 * Decoder for the Parquet encoding DELTA_BINARY_PACKED of INT32 and INT64 values, which is also used for the
 * lengths of DELTA_LENGTH_BYTE_ARRAY and DELTA_BYTE_ARRAY.
 *
 * <p>
 * Layout: header (block size, miniblocks per block, total value count, first value), then blocks of minimum delta,
 * bit widths of the miniblocks and the bit packed deltas of the miniblocks.
 * </p>
 */
public final class DeltaBinaryPackedDecoder {
	private static final int MAX_BLOCK_SIZE = 1 << 20;

	private final long[] values;
	private final int endPosition;

	private DeltaBinaryPackedDecoder(final long[] values, final int endPosition) {
		this.values = values;
		this.endPosition = endPosition;
	}

	/**
	 * Returns the decoded values. INT32 values are the lower 32 bits (arithmetic wraps around like in the writer).
	 *
	 * @return the values
	 */
	public long[] getValues() {
		return values;
	}

	/**
	 * Returns the position directly after the encoded data.
	 *
	 * @return the end position
	 */
	public int getEndPosition() {
		return endPosition;
	}

	/**
	 * Decodes values.
	 *
	 * @param data the encoded data
	 * @param offset start of the encoded data
	 * @param length maximum length of the encoded data
	 * @param count the number of values to decode (the encoded data may contain more)
	 * @return the decoder with the values and the end position
	 * @throws IOException if the data is invalid or contains fewer values than requested
	 */
	public static DeltaBinaryPackedDecoder decode(final byte[] data, final int offset, final int length, final int count) throws IOException {
		if (offset < 0 || length < 0 || offset > data.length || length > data.length - offset) {
			throw new IOException("Invalid offset or length");
		} else if (count < 0) {
			throw new IOException("Invalid value count: " + count);
		}

		final int end = offset + length;
		final int[] position = { offset };
		final long blockSize = readUnsignedVarint(data, position, end);
		final long miniBlocksPerBlock = readUnsignedVarint(data, position, end);
		final long totalValueCount = readUnsignedVarint(data, position, end);
		final long firstValue = readZigZagVarint(data, position, end);

		if (blockSize <= 0 || blockSize > MAX_BLOCK_SIZE || blockSize % 128 != 0) {
			throw new IOException("Invalid DELTA_BINARY_PACKED block size: " + blockSize);
		} else if (miniBlocksPerBlock <= 0 || blockSize % miniBlocksPerBlock != 0 || (blockSize / miniBlocksPerBlock) % 32 != 0) {
			throw new IOException("Invalid DELTA_BINARY_PACKED miniblock count: " + miniBlocksPerBlock);
		} else if (totalValueCount < count) {
			throw new IOException("DELTA_BINARY_PACKED data contains " + totalValueCount + " values, but " + count + " are needed");
		}

		final long[] values = new long[count];
		if (count == 0) {
			return new DeltaBinaryPackedDecoder(values, skipRemainingBlocks(data, position, end, totalValueCount, (int) blockSize, (int) miniBlocksPerBlock));
		}

		final int valuesPerMiniBlock = (int) (blockSize / miniBlocksPerBlock);
		values[0] = firstValue;
		int valueIndex = 1;
		long previousValue = firstValue;
		while (valueIndex < count) {
			final long minDelta = readZigZagVarint(data, position, end);
			if (miniBlocksPerBlock > end - position[0]) {
				throw new IOException("Unexpected end of DELTA_BINARY_PACKED data");
			}
			final int bitWidthsPosition = position[0];
			position[0] += (int) miniBlocksPerBlock;

			for (int miniBlock = 0; miniBlock < miniBlocksPerBlock && valueIndex < count; miniBlock++) {
				final int bitWidth = data[bitWidthsPosition + miniBlock] & 0xFF;
				if (bitWidth > 64) {
					throw new IOException("Invalid DELTA_BINARY_PACKED bit width: " + bitWidth);
				}
				final int miniBlockBytes = valuesPerMiniBlock / 8 * bitWidth;
				if (miniBlockBytes > end - position[0]) {
					throw new IOException("Unexpected end of DELTA_BINARY_PACKED data");
				}
				for (int i = 0; i < valuesPerMiniBlock && valueIndex < count; i++) {
					final long delta = readPacked(data, position[0], i, bitWidth);
					previousValue = previousValue + minDelta + delta;
					values[valueIndex++] = previousValue;
				}
				position[0] += miniBlockBytes;
			}
		}

		return new DeltaBinaryPackedDecoder(values, position[0]);
	}

	/**
	 * Skips blocks of values, which are not needed (only used, if no values are requested).
	 */
	private static int skipRemainingBlocks(final byte[] data, final int[] position, final int end, final long totalValueCount, final int blockSize, final int miniBlocksPerBlock) throws IOException {
		final int valuesPerMiniBlock = blockSize / miniBlocksPerBlock;
		long remaining = totalValueCount - 1;
		while (remaining > 0) {
			readZigZagVarint(data, position, end);
			if (miniBlocksPerBlock > end - position[0]) {
				throw new IOException("Unexpected end of DELTA_BINARY_PACKED data");
			}
			final int bitWidthsPosition = position[0];
			position[0] += miniBlocksPerBlock;
			for (int miniBlock = 0; miniBlock < miniBlocksPerBlock && remaining > 0; miniBlock++) {
				final int bitWidth = data[bitWidthsPosition + miniBlock] & 0xFF;
				position[0] += valuesPerMiniBlock / 8 * bitWidth;
				remaining -= valuesPerMiniBlock;
			}
			if (position[0] > end) {
				throw new IOException("Unexpected end of DELTA_BINARY_PACKED data");
			}
		}
		return position[0];
	}

	/**
	 * Reads the value with the given index of bit packed values (least significant bit first).
	 */
	private static long readPacked(final byte[] data, final int start, final int index, final int bitWidth) {
		long result = 0;
		int resultBits = 0;
		long bit = (long) index * bitWidth;
		while (resultBits < bitWidth) {
			final int byteIndex = start + (int) (bit >>> 3);
			final int bitInByte = (int) (bit & 7);
			final int take = Math.min(8 - bitInByte, bitWidth - resultBits);
			final long chunk = ((data[byteIndex] & 0xFF) >>> bitInByte) & ((1 << take) - 1);
			result |= chunk << resultBits;
			resultBits += take;
			bit += take;
		}
		return result;
	}

	private static long readUnsignedVarint(final byte[] data, final int[] position, final int end) throws IOException {
		long result = 0;
		for (int shift = 0; shift < 64; shift += 7) {
			if (position[0] >= end) {
				throw new IOException("Unexpected end of DELTA_BINARY_PACKED data");
			}
			final int nextByte = data[position[0]++] & 0xFF;
			result |= (long) (nextByte & 0x7F) << shift;
			if ((nextByte & 0x80) == 0) {
				return result;
			}
		}
		throw new IOException("Invalid varint in DELTA_BINARY_PACKED data");
	}

	private static long readZigZagVarint(final byte[] data, final int[] position, final int end) throws IOException {
		final long value = readUnsignedVarint(data, position, end);
		return (value >>> 1) ^ -(value & 1);
	}
}
