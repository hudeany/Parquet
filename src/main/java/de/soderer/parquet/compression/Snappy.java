package de.soderer.parquet.compression;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

/**
 * Pure Java implementation of the Snappy block format (without the framing format), as used by Parquet.
 *
 * <p>
 * A block starts with the uncompressed length as varint, followed by literals and back references (copies).
 * The compressor works on fragments of 64 KB like the reference implementation, so all back references have an
 * offset below 65536.
 * </p>
 */
public final class Snappy {
	private static final int FRAGMENT_SIZE = 1 << 16;
	private static final int HASH_TABLE_BITS = 14;
	private static final int MIN_MATCH_LENGTH = 4;
	private static final int MAX_COPY_LENGTH = 64;

	private static final int TAG_LITERAL = 0;
	private static final int TAG_COPY_1_BYTE_OFFSET = 1;
	private static final int TAG_COPY_2_BYTE_OFFSET = 2;
	private static final int TAG_COPY_4_BYTE_OFFSET = 3;

	private Snappy() {
		// Static methods only
	}

	/**
	 * Compresses data.
	 *
	 * @param data the uncompressed data
	 * @return the compressed Snappy block
	 */
	public static byte[] compress(final byte[] data) {
		final ByteArrayOutputStream output = new ByteArrayOutputStream(data.length / 2 + 32);
		writeVarint(output, data.length);

		final int[] hashTable = new int[1 << HASH_TABLE_BITS];
		for (int fragmentStart = 0; fragmentStart < data.length; fragmentStart += FRAGMENT_SIZE) {
			final int fragmentEnd = Math.min(data.length, fragmentStart + FRAGMENT_SIZE);
			compressFragment(data, fragmentStart, fragmentEnd, hashTable, output);
		}
		return output.toByteArray();
	}

	private static void compressFragment(final byte[] data, final int start, final int end, final int[] hashTable, final ByteArrayOutputStream output) {
		// Hash table entries are positions relative to the fragment start plus one, 0 means empty
		java.util.Arrays.fill(hashTable, 0);

		int literalStart = start;
		int position = start;
		final int lastMatchStart = end - MIN_MATCH_LENGTH;
		while (position <= lastMatchStart) {
			final int hash = hash(readInt(data, position));
			final int candidateEntry = hashTable[hash];
			hashTable[hash] = position - start + 1;

			if (candidateEntry != 0) {
				final int candidate = start + candidateEntry - 1;
				if (readInt(data, candidate) == readInt(data, position)) {
					// Extend the match
					int matchLength = MIN_MATCH_LENGTH;
					while (position + matchLength < end && data[candidate + matchLength] == data[position + matchLength]) {
						matchLength++;
					}

					writeLiteral(output, data, literalStart, position - literalStart);
					writeCopy(output, position - candidate, matchLength);

					position += matchLength;
					literalStart = position;
					continue;
				}
			}
			position++;
		}
		writeLiteral(output, data, literalStart, end - literalStart);
	}

	private static int hash(final int value) {
		return (value * 0x1E35A7BD) >>> (32 - HASH_TABLE_BITS);
	}

	private static int readInt(final byte[] data, final int position) {
		return (data[position] & 0xFF) | (data[position + 1] & 0xFF) << 8 | (data[position + 2] & 0xFF) << 16 | (data[position + 3] & 0xFF) << 24;
	}

	private static void writeLiteral(final ByteArrayOutputStream output, final byte[] data, final int offset, final int length) {
		if (length == 0) {
			return;
		}

		final int lengthMinusOne = length - 1;
		if (lengthMinusOne < 60) {
			output.write(lengthMinusOne << 2 | TAG_LITERAL);
		} else {
			// Tag 60 to 63: the length minus one follows in 1 to 4 bytes
			int byteCount = 1;
			while (byteCount < 4 && (lengthMinusOne >>> (8 * byteCount)) != 0) {
				byteCount++;
			}
			output.write((59 + byteCount) << 2 | TAG_LITERAL);
			for (int i = 0; i < byteCount; i++) {
				output.write((lengthMinusOne >>> (8 * i)) & 0xFF);
			}
		}
		output.write(data, offset, length);
	}

	private static void writeCopy(final ByteArrayOutputStream output, final int offset, final int length) {
		int remaining = length;
		// Long matches are split into copies of up to 64 bytes, the last copy keeps at least 4 bytes
		while (remaining >= 68) {
			writeCopy2ByteOffset(output, offset, MAX_COPY_LENGTH);
			remaining -= MAX_COPY_LENGTH;
		}
		if (remaining > MAX_COPY_LENGTH) {
			writeCopy2ByteOffset(output, offset, 60);
			remaining -= 60;
		}

		if (remaining < 12 && offset < 2048) {
			output.write((offset >>> 8) << 5 | (remaining - 4) << 2 | TAG_COPY_1_BYTE_OFFSET);
			output.write(offset & 0xFF);
		} else {
			writeCopy2ByteOffset(output, offset, remaining);
		}
	}

	private static void writeCopy2ByteOffset(final ByteArrayOutputStream output, final int offset, final int length) {
		output.write((length - 1) << 2 | TAG_COPY_2_BYTE_OFFSET);
		output.write(offset & 0xFF);
		output.write((offset >>> 8) & 0xFF);
	}

	private static void writeVarint(final ByteArrayOutputStream output, final int value) {
		int remaining = value;
		while ((remaining & ~0x7F) != 0) {
			output.write((remaining & 0x7F) | 0x80);
			remaining >>>= 7;
		}
		output.write(remaining);
	}

	/**
	 * Returns the uncompressed length stored at the start of a Snappy block.
	 *
	 * @param data the compressed data
	 * @param offset start of the compressed block
	 * @param length length of the compressed block
	 * @return the uncompressed length
	 * @throws IOException if the length is invalid
	 */
	public static int getUncompressedLength(final byte[] data, final int offset, final int length) throws IOException {
		final int end = offset + length;
		int result = 0;
		int position = offset;
		for (int shift = 0; shift < 32; shift += 7) {
			if (position >= end) {
				throw new IOException("Invalid Snappy data: unexpected end of length");
			}
			final int nextByte = data[position++] & 0xFF;
			result |= (nextByte & 0x7F) << shift;
			if ((nextByte & 0x80) == 0) {
				if (result < 0) {
					throw new IOException("Invalid Snappy data: uncompressed length too large");
				}
				return result;
			}
		}
		throw new IOException("Invalid Snappy data: invalid length");
	}

	/**
	 * Decompresses a Snappy block.
	 *
	 * @param data the compressed data
	 * @param offset start of the compressed block
	 * @param length length of the compressed block
	 * @param expectedLength the expected uncompressed length (e.g. from a page header), or -1 to take the length of the block
	 * @return the uncompressed data
	 * @throws IOException if the data is invalid or its length does not match the expected length
	 */
	public static byte[] decompress(final byte[] data, final int offset, final int length, final int expectedLength) throws IOException {
		if (offset < 0 || length < 0 || offset > data.length || length > data.length - offset) {
			throw new IOException("Invalid offset or length");
		}

		final int end = offset + length;
		final int uncompressedLength = getUncompressedLength(data, offset, length);
		if (expectedLength >= 0 && uncompressedLength != expectedLength) {
			throw new IOException("Invalid Snappy data: uncompressed length " + uncompressedLength + " does not match the expected length " + expectedLength);
		}
		int position = offset;
		while ((data[position++] & 0x80) != 0) {
			// Skip the length varint
		}

		final byte[] output = new byte[uncompressedLength];
		int outputPosition = 0;
		while (position < end) {
			final int tag = data[position++] & 0xFF;
			switch (tag & 0x03) {
				case TAG_LITERAL: {
					int literalLength = (tag >>> 2) + 1;
					if (literalLength > 60) {
						final int byteCount = literalLength - 60;
						if (byteCount > end - position) {
							throw new IOException("Invalid Snappy data: unexpected end of literal length");
						}
						long longLength = 0;
						for (int i = 0; i < byteCount; i++) {
							longLength |= (long) (data[position++] & 0xFF) << (8 * i);
						}
						longLength++;
						if (longLength > uncompressedLength - outputPosition) {
							throw new IOException("Invalid Snappy data: literal exceeds the uncompressed length");
						}
						literalLength = (int) longLength;
					}
					if (literalLength > end - position) {
						throw new IOException("Invalid Snappy data: unexpected end of literal");
					} else if (literalLength > uncompressedLength - outputPosition) {
						throw new IOException("Invalid Snappy data: literal exceeds the uncompressed length");
					}
					System.arraycopy(data, position, output, outputPosition, literalLength);
					position += literalLength;
					outputPosition += literalLength;
					break;
				}
				case TAG_COPY_1_BYTE_OFFSET: {
					if (position >= end) {
						throw new IOException("Invalid Snappy data: unexpected end of copy");
					}
					final int copyLength = ((tag >>> 2) & 0x07) + 4;
					final int copyOffset = (tag >>> 5) << 8 | (data[position++] & 0xFF);
					outputPosition = copy(output, outputPosition, copyOffset, copyLength);
					break;
				}
				case TAG_COPY_2_BYTE_OFFSET: {
					if (2 > end - position) {
						throw new IOException("Invalid Snappy data: unexpected end of copy");
					}
					final int copyLength = (tag >>> 2) + 1;
					final int copyOffset = (data[position] & 0xFF) | (data[position + 1] & 0xFF) << 8;
					position += 2;
					outputPosition = copy(output, outputPosition, copyOffset, copyLength);
					break;
				}
				case TAG_COPY_4_BYTE_OFFSET: {
					// Only written for offsets of 64 KB and more, which this compressor never creates (fragments of 64 KB)
					if (4 > end - position) {
						throw new IOException("Invalid Snappy data: unexpected end of copy");
					}
					final int copyLength = (tag >>> 2) + 1;
					final long copyOffset = (data[position] & 0xFFL) | (data[position + 1] & 0xFFL) << 8 | (data[position + 2] & 0xFFL) << 16 | (data[position + 3] & 0xFFL) << 24;
					position += 4;
					if (copyOffset > Integer.MAX_VALUE) {
						throw new IOException("Invalid Snappy data: copy offset too large");
					}
					outputPosition = copy(output, outputPosition, (int) copyOffset, copyLength);
					break;
				}
				default:
					break;
			}
		}

		if (outputPosition != uncompressedLength) {
			throw new IOException("Invalid Snappy data: uncompressed data is shorter than its declared length");
		}
		return output;
	}

	private static int copy(final byte[] output, final int outputPosition, final int copyOffset, final int copyLength) throws IOException {
		if (copyOffset == 0 || copyOffset > outputPosition) {
			throw new IOException("Invalid Snappy data: invalid copy offset " + copyOffset);
		} else if (copyLength > output.length - outputPosition) {
			throw new IOException("Invalid Snappy data: copy exceeds the uncompressed length");
		}

		final int source = outputPosition - copyOffset;
		if (copyOffset >= copyLength) {
			System.arraycopy(output, source, output, outputPosition, copyLength);
		} else {
			// Overlapping copy repeats the pattern, so it must be copied byte by byte
			for (int i = 0; i < copyLength; i++) {
				output[outputPosition + i] = output[source + i];
			}
		}
		return outputPosition + copyLength;
	}
}
