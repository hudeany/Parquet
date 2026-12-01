package de.soderer.parquet.compression;

import java.io.IOException;

/**
 * Reads a Zstandard bitstream backwards: from the highest bit of the last byte (below the end marker bit) towards the
 * first byte. Bits beyond the start of the stream are read as zeros, {@link #isOverflow()} reports this.
 */
final class ZstdBackwardBitReader {
	private final byte[] data;
	private final int start;
	private final int end;
	/** Number of bits not yet read; bit i is bit (i % 8) of byte start + i / 8. */
	private long remainingBits;

	ZstdBackwardBitReader(final byte[] data, final int start, final int end) throws IOException {
		if (end <= start) {
			throw new IOException("Invalid ZSTD data: empty bitstream");
		}
		final int lastByte = data[end - 1] & 0xFF;
		if (lastByte == 0) {
			throw new IOException("Invalid ZSTD data: missing end marker of bitstream");
		}
		this.data = data;
		this.start = start;
		this.end = end;
		// The highest set bit of the last byte is the end marker
		remainingBits = 8L * (end - start - 1) + (31 - Integer.numberOfLeadingZeros(lastByte));
	}

	/**
	 * Reads up to 56 bits.
	 */
	long readBits(final int count) {
		final long value = peekBits(count);
		remainingBits -= count;
		return value;
	}

	/**
	 * Returns the next bits without consuming them. Missing bits at the start of the stream are zeros.
	 */
	long peekBits(final int count) {
		if (count == 0) {
			return 0;
		}
		final long from = remainingBits - count;
		if (from >= 0) {
			return extract(from, count);
		} else if (remainingBits <= 0) {
			return 0;
		} else {
			return extract(0, (int) remainingBits) << (int) -from;
		}
	}

	void skipBits(final int count) {
		remainingBits -= count;
	}

	/**
	 * Returns whether more bits were read than the stream contains.
	 */
	boolean isOverflow() {
		return remainingBits < 0;
	}

	/**
	 * Returns whether all bits were read exactly.
	 */
	boolean isFinished() {
		return remainingBits == 0;
	}

	private long extract(final long bitIndex, final int count) {
		final int firstByte = start + (int) (bitIndex >>> 3);
		final int shift = (int) (bitIndex & 7);
		long buffer = 0;
		final int byteCount = Math.min(8, end - firstByte);
		for (int i = 0; i < byteCount; i++) {
			buffer |= (data[firstByte + i] & 0xFFL) << (8 * i);
		}
		return (buffer >>> shift) & ((1L << count) - 1);
	}
}
