package de.soderer.parquet.compression;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

/**
 * Pure Java Zstandard compressor, creating standard frames (RFC 8878) which any Zstandard decoder can read.
 *
 * <p>
 * The compressor uses a fast LZ77 match search (like Snappy), Huffman coded literals and the predefined FSE tables
 * of Zstandard for the sequences. The compression ratio is between Snappy and the fastest level of the reference
 * implementation.
 * </p>
 */
public final class ZstdCompressor {
	private static final int HASH_TABLE_BITS = 16;
	private static final int MIN_MATCH_LENGTH = 4;
	/** The predefined offset table has codes up to 28, so offsets must stay below 2^28. */
	private static final int MAX_OFFSET = (1 << 28) - 4;

	private static final EncodingTable LITERAL_LENGTH_TABLE = new EncodingTable(ZstdDecompressor.PREDEFINED_LITERAL_LENGTH_COUNTS, 6);
	private static final EncodingTable MATCH_LENGTH_TABLE = new EncodingTable(ZstdDecompressor.PREDEFINED_MATCH_LENGTH_COUNTS, 6);
	private static final EncodingTable OFFSET_TABLE = new EncodingTable(ZstdDecompressor.PREDEFINED_OFFSET_COUNTS, 5);

	private ZstdCompressor() {
		// Static methods only
	}

	/**
	 * Compresses data into a single Zstandard frame.
	 *
	 * @param data the uncompressed data
	 * @return the compressed frame
	 */
	public static byte[] compress(final byte[] data) {
		final ByteArrayOutputStream output = new ByteArrayOutputStream(data.length / 2 + 32);
		writeFrameHeader(output, data.length);

		if (data.length == 0) {
			// One empty raw block as last block
			writeBlockHeader(output, true, 0, 0);
			return output.toByteArray();
		}

		final int[] hashTable = new int[1 << HASH_TABLE_BITS];
		java.util.Arrays.fill(hashTable, -1);
		for (int blockStart = 0; blockStart < data.length; blockStart += ZstdDecompressor.MAX_BLOCK_SIZE) {
			final int blockEnd = Math.min(data.length, blockStart + ZstdDecompressor.MAX_BLOCK_SIZE);
			final boolean lastBlock = blockEnd == data.length;
			writeBlock(output, data, blockStart, blockEnd, lastBlock, hashTable);
		}
		return output.toByteArray();
	}

	private static void writeFrameHeader(final ByteArrayOutputStream output, final int contentSize) {
		writeInt32(output, ZstdDecompressor.MAGIC);
		// Single segment frame: the window is the whole content, the content size is always present
		if (contentSize < 256) {
			output.write(0x20);
			output.write(contentSize);
		} else if (contentSize < 65536 + 256) {
			output.write(0x40 | 0x20);
			final int value = contentSize - 256;
			output.write(value & 0xFF);
			output.write(value >>> 8);
		} else {
			output.write(0x80 | 0x20);
			writeInt32(output, contentSize);
		}
	}

	private static void writeBlockHeader(final ByteArrayOutputStream output, final boolean lastBlock, final int blockType, final int blockSize) {
		final int header = (blockSize << 3) | (blockType << 1) | (lastBlock ? 1 : 0);
		output.write(header & 0xFF);
		output.write((header >>> 8) & 0xFF);
		output.write((header >>> 16) & 0xFF);
	}

	private static void writeBlock(final ByteArrayOutputStream output, final byte[] data, final int blockStart, final int blockEnd, final boolean lastBlock, final int[] hashTable) {
		final int blockSize = blockEnd - blockStart;

		boolean allEqual = true;
		for (int i = blockStart + 1; i < blockEnd && allEqual; i++) {
			allEqual = data[i] == data[blockStart];
		}
		if (allEqual) {
			writeBlockHeader(output, lastBlock, 1, blockSize);
			output.write(data[blockStart]);
			return;
		}

		final byte[] compressed = compressBlock(data, blockStart, blockEnd, hashTable);
		if (compressed != null && compressed.length < blockSize) {
			writeBlockHeader(output, lastBlock, 2, compressed.length);
			output.write(compressed, 0, compressed.length);
		} else {
			writeBlockHeader(output, lastBlock, 0, blockSize);
			output.write(data, blockStart, blockSize);
		}
	}

	/**
	 * Creates the content of a compressed block: raw literals section and sequences section.
	 *
	 * @return the block content, or null if it cannot be encoded
	 */
	private static byte[] compressBlock(final byte[] data, final int blockStart, final int blockEnd, final int[] hashTable) {
		// Find the sequences (literal length, offset, match length)
		final ByteArrayOutputStream literals = new ByteArrayOutputStream(blockEnd - blockStart);
		final int maxSequences = (blockEnd - blockStart) / MIN_MATCH_LENGTH + 1;
		final int[] literalLengths = new int[maxSequences];
		final int[] offsets = new int[maxSequences];
		final int[] matchLengths = new int[maxSequences];
		int sequenceCount = 0;

		int literalStart = blockStart;
		int position = blockStart;
		final int lastMatchStart = blockEnd - MIN_MATCH_LENGTH;
		while (position <= lastMatchStart) {
			final int hash = hash(readInt(data, position));
			final int candidate = hashTable[hash];
			hashTable[hash] = position;

			if (candidate >= 0 && candidate < position && position - candidate <= MAX_OFFSET && readInt(data, candidate) == readInt(data, position)) {
				int matchLength = MIN_MATCH_LENGTH;
				while (position + matchLength < blockEnd && data[candidate + matchLength] == data[position + matchLength]) {
					matchLength++;
				}

				literals.write(data, literalStart, position - literalStart);
				literalLengths[sequenceCount] = position - literalStart;
				offsets[sequenceCount] = position - candidate;
				matchLengths[sequenceCount] = matchLength;
				sequenceCount++;

				position += matchLength;
				literalStart = position;
				// Index a position within the match, which improves the finding of following matches
				if (position - 2 > candidate && position <= lastMatchStart) {
					hashTable[hash(readInt(data, position - 2))] = position - 2;
				}
			} else {
				position++;
			}
		}
		literals.write(data, literalStart, blockEnd - literalStart);

		final ByteArrayOutputStream block = new ByteArrayOutputStream(blockEnd - blockStart);
		final byte[] literalBytes = literals.toByteArray();
		if (!ZstdHuffmanEncoder.writeLiteralsSection(block, literalBytes)) {
			writeRawLiteralsSection(block, literalBytes);
		}
		writeSequencesSection(block, sequenceCount, literalLengths, offsets, matchLengths);
		return block.toByteArray();
	}

	static void writeRawLiteralsSection(final ByteArrayOutputStream output, final byte[] literals) {
		final int size = literals.length;
		if (size < 32) {
			output.write(size << 3);
		} else if (size < 4096) {
			output.write((size << 4) | (1 << 2));
			output.write(size >>> 4);
		} else {
			output.write(((size << 4) | (3 << 2)) & 0xFF);
			output.write((size >>> 4) & 0xFF);
			output.write((size >>> 12) & 0xFF);
		}
		output.write(literals, 0, size);
	}

	private static void writeSequencesSection(final ByteArrayOutputStream output, final int sequenceCount, final int[] literalLengths, final int[] offsets, final int[] matchLengths) {
		if (sequenceCount < 128) {
			output.write(sequenceCount);
		} else if (sequenceCount < 0x7F00) {
			output.write((sequenceCount >>> 8) + 128);
			output.write(sequenceCount & 0xFF);
		} else {
			output.write(255);
			output.write((sequenceCount - 0x7F00) & 0xFF);
			output.write((sequenceCount - 0x7F00) >>> 8);
		}
		if (sequenceCount == 0) {
			return;
		}

		final int[] literalLengthCodes = new int[sequenceCount];
		final int[] matchLengthCodes = new int[sequenceCount];
		final int[] offsetCodes = new int[sequenceCount];
		for (int i = 0; i < sequenceCount; i++) {
			literalLengthCodes[i] = findCode(ZstdDecompressor.LITERAL_LENGTH_BASELINES, literalLengths[i]);
			matchLengthCodes[i] = findCode(ZstdDecompressor.MATCH_LENGTH_BASELINES, matchLengths[i]);
			// Offset values 1 to 3 are repeated offsets, so new offsets are stored plus 3
			offsetCodes[i] = 31 - Integer.numberOfLeadingZeros(offsets[i] + 3);
		}

		// Per symbol type: RLE for a single code, an own FSE table for many sequences, else the predefined table
		final ByteArrayOutputStream tableDescriptions = new ByteArrayOutputStream();
		final int[] modes = new int[3];
		final EncodingTable literalLengthTable = selectTable(literalLengthCodes, sequenceCount, ZstdDecompressor.MAX_LITERAL_LENGTH_SYMBOL, 9, LITERAL_LENGTH_TABLE, tableDescriptions, modes, 0);
		final EncodingTable offsetTable = selectTable(offsetCodes, sequenceCount, ZstdDecompressor.MAX_OFFSET_SYMBOL, 8, OFFSET_TABLE, tableDescriptions, modes, 1);
		final EncodingTable matchLengthTable = selectTable(matchLengthCodes, sequenceCount, ZstdDecompressor.MAX_MATCH_LENGTH_SYMBOL, 9, MATCH_LENGTH_TABLE, tableDescriptions, modes, 2);
		output.write(modes[0] << 6 | modes[1] << 4 | modes[2] << 2);
		output.write(tableDescriptions.toByteArray(), 0, tableDescriptions.size());

		// The sequences are encoded in reverse order, the decoder reads the bitstream backwards
		final ForwardBitWriter writer = new ForwardBitWriter(output);
		final int last = sequenceCount - 1;
		int matchLengthState = matchLengthTable.initialState(matchLengthCodes[last]);
		int offsetState = offsetTable.initialState(offsetCodes[last]);
		int literalLengthState = literalLengthTable.initialState(literalLengthCodes[last]);
		writeExtraBits(writer, last, literalLengths, offsets, matchLengths, literalLengthCodes, offsetCodes, matchLengthCodes);

		for (int i = last - 1; i >= 0; i--) {
			offsetState = offsetTable.encode(writer, offsetState, offsetCodes[i]);
			matchLengthState = matchLengthTable.encode(writer, matchLengthState, matchLengthCodes[i]);
			literalLengthState = literalLengthTable.encode(writer, literalLengthState, literalLengthCodes[i]);
			writeExtraBits(writer, i, literalLengths, offsets, matchLengths, literalLengthCodes, offsetCodes, matchLengthCodes);
		}

		writer.addBits(matchLengthState, matchLengthTable.accuracyLog);
		writer.addBits(offsetState, offsetTable.accuracyLog);
		writer.addBits(literalLengthState, literalLengthTable.accuracyLog);
		writer.close();
	}

	/**
	 * Selects the compression mode of one symbol type and writes its table description.
	 */
	private static EncodingTable selectTable(final int[] codes, final int sequenceCount, final int maxSymbol, final int maxAccuracyLog, final EncodingTable predefinedTable, final ByteArrayOutputStream tableDescriptions, final int[] modes, final int modeIndex) {
		final int[] counts = new int[maxSymbol + 1];
		int usedMaxSymbol = 0;
		int distinct = 0;
		for (int i = 0; i < sequenceCount; i++) {
			if (counts[codes[i]]++ == 0) {
				distinct++;
			}
			usedMaxSymbol = Math.max(usedMaxSymbol, codes[i]);
		}

		if (distinct == 1 && sequenceCount > 2) {
			// RLE: a single symbol, no bits per sequence
			modes[modeIndex] = 1;
			tableDescriptions.write(usedMaxSymbol);
			final short[] normalizedCounts = new short[usedMaxSymbol + 1];
			normalizedCounts[usedMaxSymbol] = 1;
			return new EncodingTable(normalizedCounts, 0);
		} else if (sequenceCount >= 64 && distinct > 1) {
			// Own FSE table: accuracy log depending on the number of sequences and symbols
			int accuracyLog = Math.min(maxAccuracyLog, Math.max(5, 32 - Integer.numberOfLeadingZeros(sequenceCount - 1) - 2));
			accuracyLog = Math.max(accuracyLog, 32 - Integer.numberOfLeadingZeros(distinct) + 1);
			accuracyLog = Math.min(accuracyLog, maxAccuracyLog);
			final short[] normalizedCounts = ZstdHuffmanEncoder.normalizeCounts(counts, usedMaxSymbol, sequenceCount, accuracyLog);
			if (normalizedCounts != null) {
				modes[modeIndex] = 2;
				ZstdHuffmanEncoder.writeNormalizedCounts(tableDescriptions, normalizedCounts, usedMaxSymbol, accuracyLog);
				return new EncodingTable(normalizedCounts, accuracyLog);
			}
		}

		modes[modeIndex] = 0;
		return predefinedTable;
	}

	private static void writeExtraBits(final ForwardBitWriter writer, final int index, final int[] literalLengths, final int[] offsets, final int[] matchLengths, final int[] literalLengthCodes, final int[] offsetCodes, final int[] matchLengthCodes) {
		final int literalLengthCode = literalLengthCodes[index];
		final int matchLengthCode = matchLengthCodes[index];
		final int offsetCode = offsetCodes[index];
		writer.addBits(literalLengths[index] - ZstdDecompressor.LITERAL_LENGTH_BASELINES[literalLengthCode], ZstdDecompressor.LITERAL_LENGTH_BITS[literalLengthCode]);
		writer.addBits(matchLengths[index] - ZstdDecompressor.MATCH_LENGTH_BASELINES[matchLengthCode], ZstdDecompressor.MATCH_LENGTH_BITS[matchLengthCode]);
		writer.addBits((offsets[index] + 3) - (1L << offsetCode), offsetCode);
	}

	/**
	 * Returns the largest code whose baseline is not greater than the value.
	 */
	private static int findCode(final int[] baselines, final int value) {
		int low = 0;
		int high = baselines.length - 1;
		while (low < high) {
			final int middle = (low + high + 1) >>> 1;
			if (baselines[middle] <= value) {
				low = middle;
			} else {
				high = middle - 1;
			}
		}
		return low;
	}

	private static int hash(final int value) {
		return (value * 0x9E3779B1) >>> (32 - HASH_TABLE_BITS);
	}

	private static int readInt(final byte[] data, final int position) {
		return (data[position] & 0xFF) | (data[position + 1] & 0xFF) << 8 | (data[position + 2] & 0xFF) << 16 | (data[position + 3] & 0xFF) << 24;
	}

	private static void writeInt32(final ByteArrayOutputStream output, final int value) {
		output.write(value & 0xFF);
		output.write((value >>> 8) & 0xFF);
		output.write((value >>> 16) & 0xFF);
		output.write((value >>> 24) & 0xFF);
	}

	/**
	 * FSE encoding table, built from normalized counts like the reference implementation.
	 */
	static final class EncodingTable {
		final int accuracyLog;
		private final int[] stateTable;
		private final int[] deltaNumberOfBits;
		private final int[] deltaFindState;

		EncodingTable(final short[] normalizedCounts, final int accuracyLog) {
			this.accuracyLog = accuracyLog;
			final int tableSize = 1 << accuracyLog;
			final int symbolCount = normalizedCounts.length;
			final int[] tableSymbols;
			try {
				tableSymbols = ZstdFseTable.spreadSymbols(normalizedCounts, symbolCount, accuracyLog);
			} catch (final IOException e) {
				throw new IllegalStateException(e);
			}

			final int[] cumulative = new int[symbolCount + 1];
			for (int symbol = 0; symbol < symbolCount; symbol++) {
				cumulative[symbol + 1] = cumulative[symbol] + (normalizedCounts[symbol] == -1 ? 1 : normalizedCounts[symbol]);
			}
			stateTable = new int[tableSize];
			final int[] next = java.util.Arrays.copyOf(cumulative, symbolCount);
			for (int u = 0; u < tableSize; u++) {
				stateTable[next[tableSymbols[u]]++] = tableSize + u;
			}

			deltaNumberOfBits = new int[symbolCount];
			deltaFindState = new int[symbolCount];
			int total = 0;
			for (int symbol = 0; symbol < symbolCount; symbol++) {
				final int count = normalizedCounts[symbol];
				if (count == 0) {
					deltaNumberOfBits[symbol] = ((accuracyLog + 1) << 16) - tableSize;
				} else if (count == -1 || count == 1) {
					deltaNumberOfBits[symbol] = (accuracyLog << 16) - tableSize;
					deltaFindState[symbol] = total - 1;
					total++;
				} else {
					final int maxBitsOut = accuracyLog - (31 - Integer.numberOfLeadingZeros(count - 1));
					final int minStatePlus = count << maxBitsOut;
					deltaNumberOfBits[symbol] = (maxBitsOut << 16) - minStatePlus;
					deltaFindState[symbol] = total - count;
					total += count;
				}
			}
		}

		int initialState(final int symbol) {
			final int numberOfBitsOut = (deltaNumberOfBits[symbol] + (1 << 15)) >> 16;
			final int value = (numberOfBitsOut << 16) - deltaNumberOfBits[symbol];
			return stateTable[(value >> numberOfBitsOut) + deltaFindState[symbol]];
		}

		int encode(final ForwardBitWriter writer, final int state, final int symbol) {
			final int numberOfBitsOut = (state + deltaNumberOfBits[symbol]) >> 16;
			writer.addBits(state, numberOfBitsOut);
			return stateTable[(state >> numberOfBitsOut) + deltaFindState[symbol]];
		}
	}

	/**
	 * Writes bits least significant bit first; the stream ends with a marker bit, so it can be read backwards.
	 */
	static final class ForwardBitWriter {
		private final ByteArrayOutputStream output;
		private long container = 0;
		private int bitCount = 0;

		ForwardBitWriter(final ByteArrayOutputStream output) {
			this.output = output;
		}

		void addBits(final long value, final int count) {
			if (count == 0) {
				return;
			}
			container |= (value & ((1L << count) - 1)) << bitCount;
			bitCount += count;
			while (bitCount >= 8) {
				output.write((int) (container & 0xFF));
				container >>>= 8;
				bitCount -= 8;
			}
		}

		void close() {
			addBits(1, 1);
			if (bitCount > 0) {
				output.write((int) (container & 0xFF));
			}
			container = 0;
			bitCount = 0;
		}
	}
}
