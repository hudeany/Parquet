package de.soderer.parquet.encoding;

import java.io.IOException;

/**
 * Decoder for the Parquet "RLE / bit packing hybrid" encoding, used for definition and repetition levels and for
 * dictionary indices.
 */
public final class RleBitPackingHybridDecoder {
	private RleBitPackingHybridDecoder() {
		// Static methods only
	}

	/**
	 * Decodes values.
	 *
	 * @param data the encoded data
	 * @param offset start of the encoded data (after a possible length prefix)
	 * @param length length of the encoded data
	 * @param bitWidth the bit width of the values (0 to 32)
	 * @param count the number of values to decode
	 * @return the decoded values
	 * @throws IOException if the data is invalid or contains fewer values than requested
	 */
	public static int[] decode(final byte[] data, final int offset, final int length, final int bitWidth, final int count) throws IOException {
		if (bitWidth < 0 || bitWidth > 32) {
			throw new IOException("Invalid bit width: " + bitWidth);
		} else if (count < 0) {
			throw new IOException("Invalid value count: " + count);
		} else if (offset < 0 || length < 0 || offset > data.length || length > data.length - offset) {
			throw new IOException("Invalid offset or length");
		}

		final int[] values = new int[count];
		final int end = offset + length;
		final int byteWidth = (bitWidth + 7) / 8;
		final long mask = bitWidth == 32 ? 0xFFFFFFFFL : (1L << bitWidth) - 1;
		int position = offset;
		int valueIndex = 0;

		while (valueIndex < count) {
			// Read the run header (unsigned varint)
			long header = 0;
			int shift = 0;
			while (true) {
				if (position >= end) {
					throw new IOException("Unexpected end of RLE / bit packed data");
				} else if (shift > 35) {
					throw new IOException("Invalid varint in RLE / bit packed data");
				}
				final int nextByte = data[position++] & 0xFF;
				header |= (long) (nextByte & 0x7F) << shift;
				shift += 7;
				if ((nextByte & 0x80) == 0) {
					break;
				}
			}

			if ((header & 1) == 0) {
				// RLE run
				final long runLength = header >>> 1;
				if (runLength == 0) {
					throw new IOException("Invalid empty RLE run");
				}
				if (byteWidth > end - position) {
					throw new IOException("Unexpected end of RLE / bit packed data");
				}
				int value = 0;
				for (int i = 0; i < byteWidth; i++) {
					value |= (data[position++] & 0xFF) << (8 * i);
				}
				final int valuesToSet = (int) Math.min(runLength, count - valueIndex);
				for (int i = 0; i < valuesToSet; i++) {
					values[valueIndex++] = value;
				}
			} else {
				// Bit packed groups of 8 values
				final long groupCount = header >>> 1;
				if (groupCount == 0) {
					throw new IOException("Invalid empty bit packed run");
				}
				final long byteCount = groupCount * bitWidth;
				if (byteCount > end - position) {
					throw new IOException("Unexpected end of RLE / bit packed data");
				}
				final int groupValues = (int) Math.min(groupCount * 8, count - valueIndex);
				long buffer = 0;
				int bitsInBuffer = 0;
				int bytePosition = position;
				for (int i = 0; i < groupValues; i++) {
					while (bitsInBuffer < bitWidth) {
						buffer |= (long) (data[bytePosition++] & 0xFF) << bitsInBuffer;
						bitsInBuffer += 8;
					}
					values[valueIndex++] = (int) (buffer & mask);
					buffer >>>= bitWidth;
					bitsInBuffer -= bitWidth;
				}
				position += (int) byteCount;
			}
		}

		return values;
	}
}
