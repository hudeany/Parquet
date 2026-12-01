package de.soderer.parquet.compression;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

/**
 * Pure Java implementation of the LZ4 block format (Parquet codec LZ4_RAW) and of the deprecated Hadoop framing of
 * LZ4 blocks (Parquet codec LZ4).
 */
public final class Lz4 {
	private static final int MIN_MATCH = 4;
	private static final int MAX_OFFSET = 65535;
	/** The last match must start at least 12 bytes before the end of the block. */
	private static final int MATCH_FIND_LIMIT = 12;
	/** The last 5 bytes of a block are always literals. */
	private static final int LAST_LITERALS = 5;
	private static final int HASH_TABLE_BITS = 14;

	private Lz4() {
		// Static methods only
	}

	/**
	 * Compresses data into an LZ4 block (without frame).
	 *
	 * @param data the uncompressed data
	 * @return the compressed block
	 */
	public static byte[] compress(final byte[] data) {
		final ByteArrayOutputStream output = new ByteArrayOutputStream(data.length / 2 + 16);
		final int end = data.length;
		int literalStart = 0;

		if (end >= MATCH_FIND_LIMIT + 1) {
			final int[] hashTable = new int[1 << HASH_TABLE_BITS];
			java.util.Arrays.fill(hashTable, -1);
			final int matchFindLimit = end - MATCH_FIND_LIMIT;
			final int matchEndLimit = end - LAST_LITERALS;
			int position = 0;
			while (position < matchFindLimit) {
				final int hash = hash(readInt(data, position));
				final int candidate = hashTable[hash];
				hashTable[hash] = position;
				if (candidate >= 0 && position - candidate <= MAX_OFFSET && readInt(data, candidate) == readInt(data, position)) {
					int matchLength = MIN_MATCH;
					while (position + matchLength < matchEndLimit && data[candidate + matchLength] == data[position + matchLength]) {
						matchLength++;
					}
					writeSequence(output, data, literalStart, position - literalStart, position - candidate, matchLength);
					position += matchLength;
					literalStart = position;
				} else {
					position++;
				}
			}
		}

		// The last sequence contains only literals
		writeSequence(output, data, literalStart, end - literalStart, 0, 0);
		return output.toByteArray();
	}

	private static void writeSequence(final ByteArrayOutputStream output, final byte[] data, final int literalStart, final int literalLength, final int offset, final int matchLength) {
		final int matchLengthCode = matchLength == 0 ? 0 : matchLength - MIN_MATCH;
		output.write((Math.min(literalLength, 15) << 4) | Math.min(matchLengthCode, 15));
		if (literalLength >= 15) {
			writeLengthExtension(output, literalLength - 15);
		}
		output.write(data, literalStart, literalLength);
		if (matchLength > 0) {
			output.write(offset & 0xFF);
			output.write(offset >>> 8);
			if (matchLengthCode >= 15) {
				writeLengthExtension(output, matchLengthCode - 15);
			}
		}
	}

	private static void writeLengthExtension(final ByteArrayOutputStream output, final int value) {
		int remaining = value;
		while (remaining >= 255) {
			output.write(255);
			remaining -= 255;
		}
		output.write(remaining);
	}

	private static int hash(final int value) {
		return (value * 0x9E3779B1) >>> (32 - HASH_TABLE_BITS);
	}

	private static int readInt(final byte[] data, final int position) {
		return (data[position] & 0xFF) | (data[position + 1] & 0xFF) << 8 | (data[position + 2] & 0xFF) << 16 | (data[position + 3] & 0xFF) << 24;
	}

	/**
	 * Decompresses an LZ4 block (without frame).
	 *
	 * @param data the compressed data
	 * @param offset start of the compressed block
	 * @param length length of the compressed block
	 * @param uncompressedLength the expected uncompressed length
	 * @return the uncompressed data
	 * @throws IOException if the data is invalid or its length does not match
	 */
	public static byte[] decompressBlock(final byte[] data, final int offset, final int length, final int uncompressedLength) throws IOException {
		final byte[] output = new byte[uncompressedLength];
		final int written = decompressBlock(data, offset, offset + length, output, 0);
		if (written != uncompressedLength) {
			throw new IOException("Invalid LZ4 data: uncompressed length " + written + " does not match the expected length " + uncompressedLength);
		}
		return output;
	}

	/**
	 * Decompresses an LZ4 block into the output.
	 *
	 * @return the number of written bytes
	 */
	private static int decompressBlock(final byte[] data, final int start, final int end, final byte[] output, final int outputStart) throws IOException {
		if (start < 0 || end > data.length || start > end) {
			throw new IOException("Invalid offset or length");
		}
		int position = start;
		int outputPosition = outputStart;
		if (position == end) {
			return 0;
		}
		while (true) {
			if (position >= end) {
				throw new IOException("Invalid LZ4 data: unexpected end of data");
			}
			final int token = data[position++] & 0xFF;

			int literalLength = token >>> 4;
			if (literalLength == 15) {
				int extension;
				do {
					if (position >= end) {
						throw new IOException("Invalid LZ4 data: unexpected end of literal length");
					}
					extension = data[position++] & 0xFF;
					literalLength += extension;
					if (literalLength < 0) {
						throw new IOException("Invalid LZ4 data: literal length too large");
					}
				} while (extension == 255);
			}
			if (literalLength > end - position || literalLength > output.length - outputPosition) {
				throw new IOException("Invalid LZ4 data: literals exceed the data");
			}
			System.arraycopy(data, position, output, outputPosition, literalLength);
			position += literalLength;
			outputPosition += literalLength;

			if (position == end) {
				// The last sequence has no match
				return outputPosition - outputStart;
			}

			if (2 > end - position) {
				throw new IOException("Invalid LZ4 data: unexpected end of offset");
			}
			final int matchOffset = (data[position] & 0xFF) | (data[position + 1] & 0xFF) << 8;
			position += 2;
			if (matchOffset == 0 || matchOffset > outputPosition - outputStart) {
				throw new IOException("Invalid LZ4 data: invalid match offset " + matchOffset);
			}

			int matchLength = token & 0x0F;
			if (matchLength == 15) {
				int extension;
				do {
					if (position >= end) {
						throw new IOException("Invalid LZ4 data: unexpected end of match length");
					}
					extension = data[position++] & 0xFF;
					matchLength += extension;
					if (matchLength < 0) {
						throw new IOException("Invalid LZ4 data: match length too large");
					}
				} while (extension == 255);
			}
			matchLength += MIN_MATCH;
			if (matchLength > output.length - outputPosition) {
				throw new IOException("Invalid LZ4 data: match exceeds the expected length");
			}
			final int source = outputPosition - matchOffset;
			if (matchOffset >= matchLength) {
				System.arraycopy(output, source, output, outputPosition, matchLength);
			} else {
				for (int i = 0; i < matchLength; i++) {
					output[outputPosition + i] = output[source + i];
				}
			}
			outputPosition += matchLength;
		}
	}

	/**
	 * Decompresses data of the deprecated Parquet codec LZ4: LZ4 blocks in Hadoop framing (each with big endian
	 * uncompressed and compressed length), or a plain LZ4 block as written by some older writers.
	 *
	 * @param data the compressed data
	 * @param offset start of the compressed data
	 * @param length length of the compressed data
	 * @param uncompressedLength the expected uncompressed length
	 * @return the uncompressed data
	 * @throws IOException if the data is invalid in both formats
	 */
	public static byte[] decompressHadoop(final byte[] data, final int offset, final int length, final int uncompressedLength) throws IOException {
		final byte[] output = new byte[uncompressedLength];
		try {
			int position = offset;
			final int end = offset + length;
			int outputPosition = 0;
			while (position < end) {
				if (8 > end - position) {
					throw new IOException("Invalid Hadoop LZ4 framing");
				}
				final long blockUncompressedLength = readBigEndianInt(data, position) & 0xFFFFFFFFL;
				final long blockCompressedLength = readBigEndianInt(data, position + 4) & 0xFFFFFFFFL;
				position += 8;
				if (blockCompressedLength > end - position || blockUncompressedLength > uncompressedLength - outputPosition) {
					throw new IOException("Invalid Hadoop LZ4 framing");
				}
				final int written = decompressBlock(data, position, position + (int) blockCompressedLength, output, outputPosition);
				if (written != blockUncompressedLength) {
					throw new IOException("Invalid Hadoop LZ4 framing");
				}
				position += (int) blockCompressedLength;
				outputPosition += written;
			}
			if (outputPosition != uncompressedLength) {
				throw new IOException("Invalid Hadoop LZ4 framing");
			}
			return output;
		} catch (@SuppressWarnings("unused") final IOException e) {
			// Fallback: a plain LZ4 block
			return decompressBlock(data, offset, length, uncompressedLength);
		}
	}

	private static int readBigEndianInt(final byte[] data, final int position) {
		return (data[position] & 0xFF) << 24 | (data[position + 1] & 0xFF) << 16 | (data[position + 2] & 0xFF) << 8 | (data[position + 3] & 0xFF);
	}
}
