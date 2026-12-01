package de.soderer.parquet.compression;

import java.io.IOException;

/**
 * Finite state entropy (tANS) table of Zstandard, for decoding and encoding.
 */
final class ZstdFseTable {
	final int accuracyLog;
	/** Decoding: symbol of each state. */
	final int[] symbols;
	/** Decoding: number of bits to read for the next state. */
	final int[] numberOfBits;
	/** Decoding: base value of the next state. */
	final int[] baselines;
	/** Normalized counts (probabilities), -1 means "less than 1". */
	final short[] normalizedCounts;

	private ZstdFseTable(final int accuracyLog, final short[] normalizedCounts, final int[] symbols, final int[] numberOfBits, final int[] baselines) {
		this.accuracyLog = accuracyLog;
		this.normalizedCounts = normalizedCounts;
		this.symbols = symbols;
		this.numberOfBits = numberOfBits;
		this.baselines = baselines;
	}

	/**
	 * Creates the table of a single symbol (mode RLE).
	 */
	static ZstdFseTable createRle(final int symbol) {
		return new ZstdFseTable(0, null, new int[] { symbol }, new int[] { 0 }, new int[] { 0 });
	}

	/**
	 * Builds the decoding table from normalized counts.
	 */
	static ZstdFseTable build(final short[] normalizedCounts, final int symbolCount, final int accuracyLog) throws IOException {
		final int tableSize = 1 << accuracyLog;
		final int[] tableSymbols = spreadSymbols(normalizedCounts, symbolCount, accuracyLog);

		final int[] symbolNext = new int[symbolCount];
		for (int symbol = 0; symbol < symbolCount; symbol++) {
			symbolNext[symbol] = normalizedCounts[symbol] == -1 ? 1 : normalizedCounts[symbol];
		}

		final int[] numberOfBits = new int[tableSize];
		final int[] baselines = new int[tableSize];
		for (int state = 0; state < tableSize; state++) {
			final int symbol = tableSymbols[state];
			final int nextState = symbolNext[symbol]++;
			final int bits = accuracyLog - (31 - Integer.numberOfLeadingZeros(nextState));
			numberOfBits[state] = bits;
			baselines[state] = (nextState << bits) - tableSize;
		}
		final short[] counts = java.util.Arrays.copyOf(normalizedCounts, symbolCount);
		return new ZstdFseTable(accuracyLog, counts, tableSymbols, numberOfBits, baselines);
	}

	/**
	 * Spreads the symbols over the states like the reference implementation: symbols with probability "less than 1"
	 * at the end, all others in steps over the table.
	 */
	static int[] spreadSymbols(final short[] normalizedCounts, final int symbolCount, final int accuracyLog) throws IOException {
		final int tableSize = 1 << accuracyLog;
		final int[] tableSymbols = new int[tableSize];
		int highThreshold = tableSize - 1;
		int total = 0;
		for (int symbol = 0; symbol < symbolCount; symbol++) {
			if (normalizedCounts[symbol] == -1) {
				if (highThreshold < 0) {
					throw new IOException("Invalid ZSTD data: invalid FSE probabilities");
				}
				tableSymbols[highThreshold--] = symbol;
				total++;
			} else if (normalizedCounts[symbol] < -1) {
				throw new IOException("Invalid ZSTD data: invalid FSE probability");
			} else {
				total += normalizedCounts[symbol];
			}
		}
		if (total != tableSize) {
			throw new IOException("Invalid ZSTD data: FSE probabilities do not sum up to the table size");
		}

		final int step = (tableSize >>> 1) + (tableSize >>> 3) + 3;
		final int mask = tableSize - 1;
		int position = 0;
		for (int symbol = 0; symbol < symbolCount; symbol++) {
			for (int i = 0; i < normalizedCounts[symbol]; i++) {
				tableSymbols[position] = symbol;
				do {
					position = (position + step) & mask;
				} while (position > highThreshold);
			}
		}
		if (position != 0) {
			throw new IOException("Invalid ZSTD data: invalid FSE table");
		}
		return tableSymbols;
	}

	/**
	 * Reads an FSE table description (normalized counts) and builds the decoding table.
	 *
	 * @param data the data
	 * @param offset start of the table description
	 * @param end end of the available data
	 * @param maxSymbol maximum symbol value
	 * @param maxAccuracyLog maximum accuracy log
	 * @param consumedBytes receives the number of bytes of the table description at index 0
	 * @return the table
	 */
	static ZstdFseTable read(final byte[] data, final int offset, final int end, final int maxSymbol, final int maxAccuracyLog, final int[] consumedBytes) throws IOException {
		final ForwardBitReader reader = new ForwardBitReader(data, offset, end);
		final int accuracyLog = (int) reader.readBits(4) + 5;
		if (accuracyLog > maxAccuracyLog) {
			throw new IOException("Invalid ZSTD data: FSE accuracy log " + accuracyLog + " exceeds " + maxAccuracyLog);
		}

		final short[] normalizedCounts = new short[maxSymbol + 1];
		int remaining = (1 << accuracyLog) + 1;
		int threshold = 1 << accuracyLog;
		int bitCount = accuracyLog + 1;
		int symbol = 0;
		boolean previousZero = false;
		while (remaining > 1 && symbol <= maxSymbol) {
			if (previousZero) {
				// Repeat flags of 2 bits, value 3 means: 3 more zeros and another flag follows
				int zeroEnd = symbol;
				while (true) {
					final int repeat = (int) reader.readBits(2);
					zeroEnd += repeat;
					if (repeat != 3) {
						break;
					}
				}
				if (zeroEnd > maxSymbol) {
					throw new IOException("Invalid ZSTD data: too many FSE symbols");
				}
				symbol = zeroEnd;
			}

			final int max = (2 * threshold - 1) - remaining;
			int count;
			final int lowBits = (int) reader.peekBits(bitCount - 1);
			if (lowBits < max) {
				count = lowBits;
				reader.skipBits(bitCount - 1);
			} else {
				count = (int) reader.peekBits(bitCount) & (2 * threshold - 1);
				if (count >= threshold) {
					count -= max;
				}
				reader.skipBits(bitCount);
			}
			count--;
			remaining -= Math.abs(count);
			normalizedCounts[symbol++] = (short) count;
			previousZero = count == 0;
			while (remaining < threshold) {
				bitCount--;
				threshold >>>= 1;
			}
		}
		if (remaining != 1) {
			throw new IOException("Invalid ZSTD data: invalid FSE table description");
		} else if (reader.isOverflow()) {
			throw new IOException("Invalid ZSTD data: unexpected end of FSE table description");
		}

		consumedBytes[0] = reader.getConsumedBytes();
		return build(normalizedCounts, symbol, accuracyLog);
	}

	/**
	 * Reads a bitstream forwards (least significant bit first), as used by FSE table descriptions.
	 */
	private static final class ForwardBitReader {
		private final byte[] data;
		private final int offset;
		private final int end;
		private long bitPosition = 0;

		ForwardBitReader(final byte[] data, final int offset, final int end) {
			this.data = data;
			this.offset = offset;
			this.end = end;
		}

		long peekBits(final int count) {
			long value = 0;
			for (int i = 0; i < count; i++) {
				final long bit = bitPosition + i;
				final int byteIndex = offset + (int) (bit >>> 3);
				if (byteIndex < end && ((data[byteIndex] >>> (bit & 7)) & 1) != 0) {
					value |= 1L << i;
				}
			}
			return value;
		}

		long readBits(final int count) {
			final long value = peekBits(count);
			bitPosition += count;
			return value;
		}

		void skipBits(final int count) {
			bitPosition += count;
		}

		boolean isOverflow() {
			return bitPosition > 8L * (end - offset);
		}

		int getConsumedBytes() {
			return (int) ((bitPosition + 7) / 8);
		}
	}
}
