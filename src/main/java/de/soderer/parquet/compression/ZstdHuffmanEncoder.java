package de.soderer.parquet.compression;

import java.io.ByteArrayOutputStream;
import java.util.PriorityQueue;

/**
 * Huffman coding of the literals of Zstandard blocks: length limited Huffman codes (at most 11 bits), tree
 * description with direct or FSE compressed weights, and 1 or 4 Huffman streams.
 */
final class ZstdHuffmanEncoder {
	private static final int MAX_BITS = 11;
	private static final int WEIGHTS_ACCURACY_LOG = 6;
	private static final int MIN_LITERALS = 64;

	private ZstdHuffmanEncoder() {
		// Static methods only
	}

	/**
	 * Writes the literals section with RLE or Huffman coded literals, if this is smaller than raw literals.
	 *
	 * @return false if nothing was written and raw literals must be used
	 */
	static boolean writeLiteralsSection(final ByteArrayOutputStream output, final byte[] literals) {
		final int literalCount = literals.length;
		if (literalCount < MIN_LITERALS) {
			return false;
		}

		final int[] counts = new int[256];
		for (final byte literal : literals) {
			counts[literal & 0xFF]++;
		}
		int maxSymbol = 0;
		int distinctSymbols = 0;
		for (int symbol = 0; symbol < 256; symbol++) {
			if (counts[symbol] > 0) {
				maxSymbol = symbol;
				distinctSymbols++;
			}
		}

		if (distinctSymbols == 1) {
			writeRleLiteralsSection(output, literals[0], literalCount);
			return true;
		}

		final int[] lengths = buildCodeLengths(counts, maxSymbol);
		if (lengths == null) {
			return false;
		}
		int maxBits = 0;
		for (final int length : lengths) {
			maxBits = Math.max(maxBits, length);
		}

		// Weights of all symbols but the last one, whose weight is implied
		final int[] weights = new int[maxSymbol + 1];
		for (int symbol = 0; symbol <= maxSymbol; symbol++) {
			weights[symbol] = lengths[symbol] == 0 ? 0 : maxBits + 1 - lengths[symbol];
		}
		final byte[] treeDescription = encodeWeights(weights, maxSymbol);
		if (treeDescription == null) {
			return false;
		}

		// Codes in the layout of the decoding table: by increasing weight, then by symbol
		final int[] rankStart = new int[maxBits + 2];
		final int[] rankCount = new int[maxBits + 2];
		for (int symbol = 0; symbol <= maxSymbol; symbol++) {
			rankCount[weights[symbol]]++;
		}
		int nextStart = 0;
		for (int weight = 1; weight <= maxBits; weight++) {
			rankStart[weight] = nextStart;
			nextStart += rankCount[weight] << (weight - 1);
		}
		final int[] codes = new int[maxSymbol + 1];
		for (int symbol = 0; symbol <= maxSymbol; symbol++) {
			final int weight = weights[symbol];
			if (weight > 0) {
				codes[symbol] = rankStart[weight] >>> (weight - 1);
				rankStart[weight] += 1 << (weight - 1);
			}
		}

		final ByteArrayOutputStream streams = new ByteArrayOutputStream(literalCount);
		final boolean singleStream = literalCount <= 1023;
		if (singleStream) {
			encodeStream(streams, literals, 0, literalCount, codes, lengths);
		} else {
			final int segmentSize = (literalCount + 3) / 4;
			final byte[][] encodedStreams = new byte[4][];
			for (int i = 0; i < 4; i++) {
				final int start = i * segmentSize;
				final int end = Math.min(literalCount, start + segmentSize);
				final ByteArrayOutputStream stream = new ByteArrayOutputStream();
				encodeStream(stream, literals, start, end, codes, lengths);
				encodedStreams[i] = stream.toByteArray();
			}
			for (int i = 0; i < 3; i++) {
				if (encodedStreams[i].length > 0xFFFF) {
					return false;
				}
				streams.write(encodedStreams[i].length & 0xFF);
				streams.write(encodedStreams[i].length >>> 8);
			}
			for (final byte[] encodedStream : encodedStreams) {
				streams.write(encodedStream, 0, encodedStream.length);
			}
		}

		final int compressedSize = treeDescription.length + streams.size();
		if (compressedSize >= literalCount) {
			return false;
		}

		final int sizeFormat;
		final int sizeBits;
		final int headerSize;
		if (singleStream) {
			sizeFormat = 0;
			sizeBits = 10;
			headerSize = 3;
		} else {
			final int maxSize = Math.max(literalCount, compressedSize);
			if (maxSize <= 1023) {
				sizeFormat = 1;
				sizeBits = 10;
				headerSize = 3;
			} else if (maxSize <= 16383) {
				sizeFormat = 2;
				sizeBits = 14;
				headerSize = 4;
			} else {
				sizeFormat = 3;
				sizeBits = 18;
				headerSize = 5;
			}
		}
		final long header = 2 | (sizeFormat << 2) | ((long) literalCount << 4) | ((long) compressedSize << (4 + sizeBits));
		for (int i = 0; i < headerSize; i++) {
			output.write((int) ((header >>> (8 * i)) & 0xFF));
		}
		output.write(treeDescription, 0, treeDescription.length);
		output.write(streams.toByteArray(), 0, streams.size());
		return true;
	}

	private static void writeRleLiteralsSection(final ByteArrayOutputStream output, final byte value, final int size) {
		if (size < 32) {
			output.write((size << 3) | 1);
		} else if (size < 4096) {
			output.write((size << 4) | (1 << 2) | 1);
			output.write(size >>> 4);
		} else {
			output.write(((size << 4) | (3 << 2) | 1) & 0xFF);
			output.write((size >>> 4) & 0xFF);
			output.write((size >>> 12) & 0xFF);
		}
		output.write(value);
	}

	/**
	 * Encodes a Huffman stream. The symbols are written in reverse order, as the decoder reads backwards.
	 */
	private static void encodeStream(final ByteArrayOutputStream output, final byte[] literals, final int start, final int end, final int[] codes, final int[] lengths) {
		final ZstdCompressor.ForwardBitWriter writer = new ZstdCompressor.ForwardBitWriter(output);
		for (int i = end - 1; i >= start; i--) {
			final int symbol = literals[i] & 0xFF;
			writer.addBits(codes[symbol], lengths[symbol]);
		}
		writer.close();
	}

	/**
	 * Builds Huffman code lengths, limited to 11 bits, which form a complete prefix code.
	 *
	 * @return the code lengths by symbol (0 for unused symbols), or null if no valid code was found
	 */
	static int[] buildCodeLengths(final int[] counts, final int maxSymbol) {
		final int symbolCount = maxSymbol + 1;
		final int nodeCount = 2 * symbolCount;
		final long[] weights = new long[nodeCount];
		final int[] parents = new int[nodeCount];
		java.util.Arrays.fill(parents, -1);

		final PriorityQueue<long[]> queue = new PriorityQueue<>((node1, node2) -> node1[0] != node2[0] ? Long.compare(node1[0], node2[0]) : Long.compare(node1[1], node2[1]));
		for (int symbol = 0; symbol < symbolCount; symbol++) {
			if (counts[symbol] > 0) {
				weights[symbol] = counts[symbol];
				queue.add(new long[] { counts[symbol], symbol });
			}
		}
		int nextNode = symbolCount;
		while (queue.size() > 1) {
			final long[] node1 = queue.poll();
			final long[] node2 = queue.poll();
			parents[(int) node1[1]] = nextNode;
			parents[(int) node2[1]] = nextNode;
			weights[nextNode] = node1[0] + node2[0];
			queue.add(new long[] { weights[nextNode], nextNode });
			nextNode++;
		}

		final int[] lengths = new int[symbolCount];
		for (int symbol = 0; symbol < symbolCount; symbol++) {
			if (counts[symbol] > 0) {
				int length = 0;
				int node = symbol;
				while (parents[node] >= 0) {
					node = parents[node];
					length++;
				}
				lengths[symbol] = Math.min(length, MAX_BITS);
			}
		}

		// Kraft sum in units of 2^-11: a complete code has exactly 2^11
		final int full = 1 << MAX_BITS;
		long kraft = 0;
		for (final int length : lengths) {
			if (length > 0) {
				kraft += 1L << (MAX_BITS - length);
			}
		}
		// Too many short codes after limiting: lengthen the longest codes below the limit
		while (kraft > full) {
			int best = -1;
			for (int symbol = 0; symbol < symbolCount; symbol++) {
				if (lengths[symbol] > 0 && lengths[symbol] < MAX_BITS && (best < 0 || lengths[symbol] > lengths[best])) {
					best = symbol;
				}
			}
			if (best < 0) {
				return null;
			}
			kraft -= 1L << (MAX_BITS - lengths[best] - 1);
			lengths[best]++;
		}
		// Incomplete code: shorten codes, the longest first
		while (kraft < full) {
			final long deficit = full - kraft;
			int best = -1;
			for (int symbol = 0; symbol < symbolCount; symbol++) {
				if (lengths[symbol] > 1 && (1L << (MAX_BITS - lengths[symbol])) <= deficit && (best < 0 || lengths[symbol] > lengths[best])) {
					best = symbol;
				}
			}
			if (best < 0) {
				return null;
			}
			kraft += 1L << (MAX_BITS - lengths[best]);
			lengths[best]--;
		}
		return lengths;
	}

	/**
	 * Creates the Huffman tree description: the weights of the symbols 0 to maxSymbol - 1, directly (4 bits each) or
	 * FSE compressed, whichever is smaller.
	 *
	 * @return the tree description, or null if the weights cannot be encoded
	 */
	private static byte[] encodeWeights(final int[] weights, final int maxSymbol) {
		final int weightCount = maxSymbol;
		byte[] direct = null;
		if (weightCount <= 128) {
			direct = new byte[1 + (weightCount + 1) / 2];
			direct[0] = (byte) (127 + weightCount);
			for (int i = 0; i < weightCount; i++) {
				if (i % 2 == 0) {
					direct[1 + i / 2] = (byte) (weights[i] << 4);
				} else {
					direct[1 + i / 2] |= (byte) weights[i];
				}
			}
		}

		final byte[] compressed = compressWeights(weights, weightCount);
		if (compressed != null && compressed.length < 128 && (direct == null || compressed.length + 1 < direct.length)) {
			final byte[] description = new byte[compressed.length + 1];
			description[0] = (byte) compressed.length;
			System.arraycopy(compressed, 0, description, 1, compressed.length);
			return description;
		}
		return direct;
	}

	/**
	 * Compresses the weights with FSE: table description and a bitstream with two interleaved states.
	 *
	 * @return the compressed weights, or null if FSE cannot be used
	 */
	private static byte[] compressWeights(final int[] weights, final int weightCount) {
		if (weightCount < 2) {
			return null;
		}
		final int[] counts = new int[MAX_BITS + 2];
		int maxWeight = 0;
		int distinct = 0;
		for (int i = 0; i < weightCount; i++) {
			if (counts[weights[i]]++ == 0) {
				distinct++;
			}
			maxWeight = Math.max(maxWeight, weights[i]);
		}
		if (distinct < 2) {
			return null;
		}

		final short[] normalizedCounts = normalizeCounts(counts, maxWeight, weightCount, WEIGHTS_ACCURACY_LOG);
		if (normalizedCounts == null) {
			return null;
		}

		final ByteArrayOutputStream output = new ByteArrayOutputStream();
		writeNormalizedCounts(output, normalizedCounts, maxWeight, WEIGHTS_ACCURACY_LOG);

		final ZstdCompressor.EncodingTable table = new ZstdCompressor.EncodingTable(normalizedCounts, WEIGHTS_ACCURACY_LOG);
		final ZstdCompressor.ForwardBitWriter writer = new ZstdCompressor.ForwardBitWriter(output);
		int index = weightCount;
		int state1;
		int state2;
		if ((weightCount & 1) != 0) {
			state1 = table.initialState(weights[--index]);
			state2 = table.initialState(weights[--index]);
			state1 = table.encode(writer, state1, weights[--index]);
		} else {
			state2 = table.initialState(weights[--index]);
			state1 = table.initialState(weights[--index]);
		}
		while (index > 0) {
			state2 = table.encode(writer, state2, weights[--index]);
			state1 = table.encode(writer, state1, weights[--index]);
		}
		writer.addBits(state2, WEIGHTS_ACCURACY_LOG);
		writer.addBits(state1, WEIGHTS_ACCURACY_LOG);
		writer.close();
		return output.toByteArray();
	}

	/**
	 * Scales counts to a sum of 2^accuracyLog, each used symbol gets at least 1.
	 */
	static short[] normalizeCounts(final int[] counts, final int maxSymbol, final int total, final int accuracyLog) {
		final int tableSize = 1 << accuracyLog;
		final short[] normalized = new short[maxSymbol + 1];
		int sum = 0;
		int largest = -1;
		for (int symbol = 0; symbol <= maxSymbol; symbol++) {
			if (counts[symbol] > 0) {
				normalized[symbol] = (short) Math.max(1, (long) counts[symbol] * tableSize / total);
				sum += normalized[symbol];
				if (largest < 0 || counts[symbol] > counts[largest]) {
					largest = symbol;
				}
			}
		}
		int difference = tableSize - sum;
		if (normalized[largest] + difference >= 1) {
			normalized[largest] += (short) difference;
		} else {
			// Take from all symbols with more than 1
			for (int symbol = 0; symbol <= maxSymbol && difference < 0; symbol++) {
				while (normalized[symbol] > 1 && difference < 0) {
					normalized[symbol]--;
					difference++;
				}
			}
			if (difference != 0) {
				return null;
			}
		}
		return normalized;
	}

	/**
	 * Writes an FSE table description (inverse of the reading in {@link ZstdFseTable}).
	 */
	static void writeNormalizedCounts(final ByteArrayOutputStream output, final short[] normalizedCounts, final int maxSymbol, final int accuracyLog) {
		final LittleEndianBitWriter writer = new LittleEndianBitWriter(output);
		writer.addBits(accuracyLog - 5, 4);

		final int tableSize = 1 << accuracyLog;
		int remaining = tableSize + 1;
		int threshold = tableSize;
		int bitCount = accuracyLog + 1;
		int symbol = 0;
		boolean previousZero = false;
		while (symbol <= maxSymbol && remaining > 1) {
			if (previousZero) {
				int start = symbol;
				while (symbol <= maxSymbol && normalizedCounts[symbol] == 0) {
					symbol++;
				}
				while (symbol >= start + 3) {
					writer.addBits(3, 2);
					start += 3;
				}
				writer.addBits(symbol - start, 2);
			}

			int count = normalizedCounts[symbol++];
			final int max = (2 * threshold - 1) - remaining;
			remaining -= Math.abs(count);
			count++;
			if (count >= threshold) {
				count += max;
			}
			writer.addBits(count, count < max ? bitCount - 1 : bitCount);
			previousZero = count == 1;
			while (remaining < threshold) {
				bitCount--;
				threshold >>>= 1;
			}
		}
		writer.flush();
	}

	/**
	 * Writes bits least significant bit first, without end marker.
	 */
	private static final class LittleEndianBitWriter {
		private final ByteArrayOutputStream output;
		private long container = 0;
		private int bitCount = 0;

		LittleEndianBitWriter(final ByteArrayOutputStream output) {
			this.output = output;
		}

		void addBits(final int value, final int count) {
			container |= (value & ((1L << count) - 1)) << bitCount;
			bitCount += count;
			while (bitCount >= 8) {
				output.write((int) (container & 0xFF));
				container >>>= 8;
				bitCount -= 8;
			}
		}

		void flush() {
			if (bitCount > 0) {
				output.write((int) (container & 0xFF));
			}
			container = 0;
			bitCount = 0;
		}
	}
}
