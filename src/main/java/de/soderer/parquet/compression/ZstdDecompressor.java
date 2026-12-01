package de.soderer.parquet.compression;

import java.io.IOException;

/**
 * Pure Java Zstandard decompressor (RFC 8878), as needed for Parquet pages.
 *
 * <p>
 * Supports concatenated and skippable frames, raw, RLE and compressed blocks, Huffman compressed literals, all FSE
 * table modes and the content checksum. Dictionaries are not supported (Parquet does not use them). All sizes,
 * offsets and table descriptions are checked, damaged data causes an {@link IOException}.
 * </p>
 */
public final class ZstdDecompressor {
	static final int MAGIC = 0xFD2FB528;
	static final int MAX_BLOCK_SIZE = 128 * 1024;

	static final int MAX_LITERAL_LENGTH_SYMBOL = 35;
	static final int MAX_MATCH_LENGTH_SYMBOL = 52;
	static final int MAX_OFFSET_SYMBOL = 31;

	static final int[] LITERAL_LENGTH_BASELINES = { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 18, 20, 22, 24, 28, 32, 40, 48, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536 };
	static final int[] LITERAL_LENGTH_BITS = { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };
	static final int[] MATCH_LENGTH_BASELINES = { 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 37, 39, 41, 43, 47, 51, 59, 67, 83, 99, 131, 259, 515, 1027, 2051, 4099, 8195, 16387, 32771, 65539 };
	static final int[] MATCH_LENGTH_BITS = { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 3, 4, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };

	static final short[] PREDEFINED_LITERAL_LENGTH_COUNTS = { 4, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 2, 1, 1, 1, 1, 1, -1, -1, -1, -1 };
	static final short[] PREDEFINED_MATCH_LENGTH_COUNTS = { 1, 4, 3, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1, -1, -1 };
	static final short[] PREDEFINED_OFFSET_COUNTS = { 1, 1, 1, 1, 1, 1, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1 };

	static final ZstdFseTable PREDEFINED_LITERAL_LENGTH_TABLE;
	static final ZstdFseTable PREDEFINED_MATCH_LENGTH_TABLE;
	static final ZstdFseTable PREDEFINED_OFFSET_TABLE;

	static {
		try {
			PREDEFINED_LITERAL_LENGTH_TABLE = ZstdFseTable.build(PREDEFINED_LITERAL_LENGTH_COUNTS, PREDEFINED_LITERAL_LENGTH_COUNTS.length, 6);
			PREDEFINED_MATCH_LENGTH_TABLE = ZstdFseTable.build(PREDEFINED_MATCH_LENGTH_COUNTS, PREDEFINED_MATCH_LENGTH_COUNTS.length, 6);
			PREDEFINED_OFFSET_TABLE = ZstdFseTable.build(PREDEFINED_OFFSET_COUNTS, PREDEFINED_OFFSET_COUNTS.length, 5);
		} catch (final IOException e) {
			throw new IllegalStateException(e);
		}
	}

	private final byte[] input;
	private final int inputEnd;
	private int inputPosition;
	private final byte[] output;
	private int outputPosition = 0;

	// State of the current frame
	private int frameStart;
	private final int[] repeatedOffsets = new int[3];
	private ZstdFseTable previousLiteralLengthTable;
	private ZstdFseTable previousOffsetTable;
	private ZstdFseTable previousMatchLengthTable;
	private HuffmanTable previousHuffmanTable;

	// Literals of the current block
	private byte[] literals = new byte[0];
	private int literalsLength;

	private ZstdDecompressor(final byte[] input, final int offset, final int length, final int uncompressedLength) {
		this.input = input;
		inputPosition = offset;
		inputEnd = offset + length;
		output = new byte[uncompressedLength];
	}

	/**
	 * Decompresses Zstandard data.
	 *
	 * @param data the compressed data
	 * @param offset start of the compressed data
	 * @param length length of the compressed data
	 * @param uncompressedLength the expected uncompressed length
	 * @return the uncompressed data
	 * @throws IOException if the data is invalid, uses unsupported features or its length does not match
	 */
	public static byte[] decompress(final byte[] data, final int offset, final int length, final int uncompressedLength) throws IOException {
		if (offset < 0 || length < 0 || offset > data.length || length > data.length - offset || uncompressedLength < 0) {
			throw new IOException("Invalid offset or length");
		}
		final ZstdDecompressor decompressor = new ZstdDecompressor(data, offset, length, uncompressedLength);
		decompressor.decompressFrames();
		if (decompressor.outputPosition != uncompressedLength) {
			throw new IOException("ZSTD data has an uncompressed length of " + decompressor.outputPosition + " instead of " + uncompressedLength);
		}
		return decompressor.output;
	}

	private void decompressFrames() throws IOException {
		if (inputPosition >= inputEnd) {
			throw new IOException("Invalid ZSTD data: empty data");
		}
		while (inputPosition < inputEnd) {
			final int magic = readInt32();
			if ((magic & 0xFFFFFFF0) == 0x184D2A50) {
				// Skippable frame
				final long size = readInt32() & 0xFFFFFFFFL;
				if (size > inputEnd - inputPosition) {
					throw new IOException("Invalid ZSTD data: skippable frame exceeds the data");
				}
				inputPosition += (int) size;
			} else if (magic == MAGIC) {
				decompressFrame();
			} else {
				throw new IOException("Invalid ZSTD data: unknown magic number " + Integer.toHexString(magic));
			}
		}
	}

	private void decompressFrame() throws IOException {
		final int descriptor = readByte();
		final int contentSizeFlag = descriptor >>> 6;
		final boolean singleSegment = (descriptor & 0x20) != 0;
		final boolean hasChecksum = (descriptor & 0x04) != 0;
		final int dictionaryIdFlag = descriptor & 0x03;
		if ((descriptor & 0x08) != 0) {
			throw new IOException("Invalid ZSTD data: reserved bit in frame header is set");
		}

		if (!singleSegment) {
			// Window descriptor: not needed, as the complete output is kept in memory
			readByte();
		}

		final int dictionaryIdSize = new int[] { 0, 1, 2, 4 }[dictionaryIdFlag];
		long dictionaryId = 0;
		for (int i = 0; i < dictionaryIdSize; i++) {
			dictionaryId |= (long) readByte() << (8 * i);
		}
		if (dictionaryId != 0) {
			throw new IOException("ZSTD dictionaries are not supported");
		}

		final int contentSizeBytes = contentSizeFlag == 0 ? (singleSegment ? 1 : 0) : new int[] { 0, 2, 4, 8 }[contentSizeFlag];
		long contentSize = -1;
		if (contentSizeBytes > 0) {
			contentSize = 0;
			for (int i = 0; i < contentSizeBytes; i++) {
				contentSize |= (long) readByte() << (8 * i);
			}
			if (contentSizeBytes == 2) {
				contentSize += 256;
			}
			if (contentSize < 0 || contentSize > output.length - outputPosition) {
				throw new IOException("Invalid ZSTD data: frame content size exceeds the expected length");
			}
		}

		frameStart = outputPosition;
		repeatedOffsets[0] = 1;
		repeatedOffsets[1] = 4;
		repeatedOffsets[2] = 8;
		previousLiteralLengthTable = null;
		previousOffsetTable = null;
		previousMatchLengthTable = null;
		previousHuffmanTable = null;

		boolean lastBlock = false;
		while (!lastBlock) {
			final int blockHeader = readByte() | readByte() << 8 | readByte() << 16;
			lastBlock = (blockHeader & 1) != 0;
			final int blockType = (blockHeader >>> 1) & 0x03;
			final int blockSize = blockHeader >>> 3;
			final int blockOutputStart = outputPosition;
			switch (blockType) {
				case 0:
					// Raw block
					checkInput(blockSize);
					checkOutput(blockSize);
					System.arraycopy(input, inputPosition, output, outputPosition, blockSize);
					inputPosition += blockSize;
					outputPosition += blockSize;
					break;
				case 1:
					// RLE block
					final byte value = (byte) readByte();
					checkOutput(blockSize);
					java.util.Arrays.fill(output, outputPosition, outputPosition + blockSize, value);
					outputPosition += blockSize;
					break;
				case 2:
					if (blockSize > MAX_BLOCK_SIZE) {
						throw new IOException("Invalid ZSTD data: block size exceeds 128 KB");
					}
					checkInput(blockSize);
					decompressBlock(inputPosition, inputPosition + blockSize);
					inputPosition += blockSize;
					break;
				default:
					throw new IOException("Invalid ZSTD data: reserved block type");
			}
			if (outputPosition - blockOutputStart > MAX_BLOCK_SIZE) {
				throw new IOException("Invalid ZSTD data: decompressed block exceeds 128 KB");
			}
		}

		if (contentSize >= 0 && outputPosition - frameStart != contentSize) {
			throw new IOException("Invalid ZSTD data: frame content size does not match");
		}
		if (hasChecksum) {
			final int checksum = readInt32();
			final long hash = XxHash64.hash(output, frameStart, outputPosition - frameStart);
			if (checksum != (int) hash) {
				throw new IOException("Invalid ZSTD data: content checksum does not match");
			}
		}
	}

	private void decompressBlock(final int blockStart, final int blockEnd) throws IOException {
		int position = decodeLiterals(blockStart, blockEnd);

		if (position >= blockEnd) {
			throw new IOException("Invalid ZSTD data: missing sequences section");
		}
		final int firstByte = input[position++] & 0xFF;
		final int sequenceCount;
		if (firstByte < 128) {
			sequenceCount = firstByte;
		} else if (firstByte < 255) {
			checkPosition(position + 1, blockEnd);
			sequenceCount = ((firstByte - 128) << 8) + (input[position++] & 0xFF);
		} else {
			checkPosition(position + 2, blockEnd);
			sequenceCount = (input[position] & 0xFF) + ((input[position + 1] & 0xFF) << 8) + 0x7F00;
			position += 2;
		}

		if (sequenceCount == 0) {
			copyLiterals(0, literalsLength);
			return;
		}

		checkPosition(position + 1, blockEnd);
		final int modes = input[position++] & 0xFF;
		if ((modes & 0x03) != 0) {
			throw new IOException("Invalid ZSTD data: reserved bits of compression modes are set");
		}
		final int[] newPosition = { position };
		final ZstdFseTable literalLengthTable = selectTable((modes >>> 6) & 0x03, newPosition, blockEnd, MAX_LITERAL_LENGTH_SYMBOL, 9, PREDEFINED_LITERAL_LENGTH_TABLE, previousLiteralLengthTable);
		final ZstdFseTable offsetTable = selectTable((modes >>> 4) & 0x03, newPosition, blockEnd, MAX_OFFSET_SYMBOL, 8, PREDEFINED_OFFSET_TABLE, previousOffsetTable);
		final ZstdFseTable matchLengthTable = selectTable((modes >>> 2) & 0x03, newPosition, blockEnd, MAX_MATCH_LENGTH_SYMBOL, 9, PREDEFINED_MATCH_LENGTH_TABLE, previousMatchLengthTable);
		previousLiteralLengthTable = literalLengthTable;
		previousOffsetTable = offsetTable;
		previousMatchLengthTable = matchLengthTable;

		final ZstdBackwardBitReader reader = new ZstdBackwardBitReader(input, newPosition[0], blockEnd);
		int literalLengthState = (int) reader.readBits(literalLengthTable.accuracyLog);
		int offsetState = (int) reader.readBits(offsetTable.accuracyLog);
		int matchLengthState = (int) reader.readBits(matchLengthTable.accuracyLog);

		int literalPosition = 0;
		for (int sequence = 0; sequence < sequenceCount; sequence++) {
			final int literalLengthCode = literalLengthTable.symbols[literalLengthState];
			final int offsetCode = offsetTable.symbols[offsetState];
			final int matchLengthCode = matchLengthTable.symbols[matchLengthState];
			if (literalLengthCode > MAX_LITERAL_LENGTH_SYMBOL || matchLengthCode > MAX_MATCH_LENGTH_SYMBOL || offsetCode > MAX_OFFSET_SYMBOL) {
				throw new IOException("Invalid ZSTD data: invalid sequence code");
			}

			final long offsetValue = (1L << offsetCode) + reader.readBits(offsetCode);
			final int matchLength = MATCH_LENGTH_BASELINES[matchLengthCode] + (int) reader.readBits(MATCH_LENGTH_BITS[matchLengthCode]);
			final int literalLength = LITERAL_LENGTH_BASELINES[literalLengthCode] + (int) reader.readBits(LITERAL_LENGTH_BITS[literalLengthCode]);

			final int offset = computeOffset(offsetValue, literalLength == 0);

			if (sequence < sequenceCount - 1) {
				literalLengthState = literalLengthTable.baselines[literalLengthState] + (int) reader.readBits(literalLengthTable.numberOfBits[literalLengthState]);
				matchLengthState = matchLengthTable.baselines[matchLengthState] + (int) reader.readBits(matchLengthTable.numberOfBits[matchLengthState]);
				offsetState = offsetTable.baselines[offsetState] + (int) reader.readBits(offsetTable.numberOfBits[offsetState]);
			}
			if (reader.isOverflow()) {
				throw new IOException("Invalid ZSTD data: unexpected end of sequences bitstream");
			}

			// Execute the sequence: literals, then the match
			if (literalLength > literalsLength - literalPosition) {
				throw new IOException("Invalid ZSTD data: sequence needs more literals than available");
			}
			copyLiterals(literalPosition, literalLength);
			literalPosition += literalLength;

			if (offset > outputPosition - frameStart) {
				throw new IOException("Invalid ZSTD data: match offset " + offset + " before the start of the frame");
			}
			checkOutput(matchLength);
			final int source = outputPosition - offset;
			if (offset >= matchLength) {
				System.arraycopy(output, source, output, outputPosition, matchLength);
			} else {
				for (int i = 0; i < matchLength; i++) {
					output[outputPosition + i] = output[source + i];
				}
			}
			outputPosition += matchLength;
		}

		if (!reader.isFinished()) {
			throw new IOException("Invalid ZSTD data: sequences bitstream is not fully consumed");
		}
		copyLiterals(literalPosition, literalsLength - literalPosition);
	}

	/**
	 * Computes the match offset of a sequence and updates the repeated offsets.
	 */
	private int computeOffset(final long offsetValue, final boolean literalLengthZero) throws IOException {
		if (offsetValue > 3) {
			final long offset = offsetValue - 3;
			if (offset > Integer.MAX_VALUE) {
				throw new IOException("Invalid ZSTD data: offset too large");
			}
			repeatedOffsets[2] = repeatedOffsets[1];
			repeatedOffsets[1] = repeatedOffsets[0];
			repeatedOffsets[0] = (int) offset;
			return (int) offset;
		}

		// Repeated offsets: with literal length 0 the meaning shifts by one
		final int index = (int) offsetValue - 1 + (literalLengthZero ? 1 : 0);
		if (index == 0) {
			return repeatedOffsets[0];
		}
		final int offset = index == 3 ? repeatedOffsets[0] - 1 : repeatedOffsets[index];
		if (offset <= 0) {
			throw new IOException("Invalid ZSTD data: invalid repeated offset");
		}
		if (index != 1) {
			repeatedOffsets[2] = repeatedOffsets[1];
		}
		repeatedOffsets[1] = repeatedOffsets[0];
		repeatedOffsets[0] = offset;
		return offset;
	}

	private ZstdFseTable selectTable(final int mode, final int[] position, final int blockEnd, final int maxSymbol, final int maxAccuracyLog, final ZstdFseTable predefinedTable, final ZstdFseTable previousTable) throws IOException {
		switch (mode) {
			case 0:
				return predefinedTable;
			case 1:
				checkPosition(position[0] + 1, blockEnd);
				final int symbol = input[position[0]++] & 0xFF;
				if (symbol > maxSymbol) {
					throw new IOException("Invalid ZSTD data: invalid RLE symbol");
				}
				return ZstdFseTable.createRle(symbol);
			case 2:
				final int[] consumed = new int[1];
				final ZstdFseTable table = ZstdFseTable.read(input, position[0], blockEnd, maxSymbol, maxAccuracyLog, consumed);
				position[0] += consumed[0];
				return table;
			default:
				if (previousTable == null) {
					throw new IOException("Invalid ZSTD data: repeat mode without previous table");
				}
				return previousTable;
		}
	}

	/**
	 * Decodes the literals section into the literals buffer.
	 *
	 * @return the position after the literals section
	 */
	private int decodeLiterals(final int blockStart, final int blockEnd) throws IOException {
		checkPosition(blockStart + 1, blockEnd);
		final int header0 = input[blockStart] & 0xFF;
		final int literalsType = header0 & 0x03;
		final int sizeFormat = (header0 >>> 2) & 0x03;

		if (literalsType == 0 || literalsType == 1) {
			// Raw or RLE literals
			final int headerSize;
			final int regeneratedSize;
			if (sizeFormat == 0 || sizeFormat == 2) {
				headerSize = 1;
				regeneratedSize = header0 >>> 3;
			} else if (sizeFormat == 1) {
				headerSize = 2;
				checkPosition(blockStart + 2, blockEnd);
				regeneratedSize = (header0 >>> 4) + ((input[blockStart + 1] & 0xFF) << 4);
			} else {
				headerSize = 3;
				checkPosition(blockStart + 3, blockEnd);
				regeneratedSize = (header0 >>> 4) + ((input[blockStart + 1] & 0xFF) << 4) + ((input[blockStart + 2] & 0xFF) << 12);
			}
			if (regeneratedSize > MAX_BLOCK_SIZE) {
				throw new IOException("Invalid ZSTD data: literals exceed 128 KB");
			}
			ensureLiteralsCapacity(regeneratedSize);
			literalsLength = regeneratedSize;
			final int dataStart = blockStart + headerSize;
			if (literalsType == 0) {
				checkPosition(dataStart + regeneratedSize, blockEnd);
				System.arraycopy(input, dataStart, literals, 0, regeneratedSize);
				return dataStart + regeneratedSize;
			} else {
				checkPosition(dataStart + 1, blockEnd);
				java.util.Arrays.fill(literals, 0, regeneratedSize, input[dataStart]);
				return dataStart + 1;
			}
		}

		// Huffman compressed literals (type 2) or with the previous Huffman table (type 3)
		final int headerSize;
		final int sizeBits;
		final int streamCount;
		switch (sizeFormat) {
			case 0:
				streamCount = 1;
				headerSize = 3;
				sizeBits = 10;
				break;
			case 1:
				streamCount = 4;
				headerSize = 3;
				sizeBits = 10;
				break;
			case 2:
				streamCount = 4;
				headerSize = 4;
				sizeBits = 14;
				break;
			default:
				streamCount = 4;
				headerSize = 5;
				sizeBits = 18;
				break;
		}
		checkPosition(blockStart + headerSize, blockEnd);
		long header = 0;
		for (int i = 0; i < headerSize; i++) {
			header |= (input[blockStart + i] & 0xFFL) << (8 * i);
		}
		final int mask = (1 << sizeBits) - 1;
		final int regeneratedSize = (int) ((header >>> 4) & mask);
		final int compressedSize = (int) ((header >>> (4 + sizeBits)) & mask);
		if (regeneratedSize > MAX_BLOCK_SIZE) {
			throw new IOException("Invalid ZSTD data: literals exceed 128 KB");
		}
		final int dataStart = blockStart + headerSize;
		final int dataEnd = dataStart + compressedSize;
		checkPosition(dataEnd, blockEnd);

		int streamsStart = dataStart;
		final HuffmanTable huffmanTable;
		if (literalsType == 2) {
			final int[] consumed = new int[1];
			huffmanTable = HuffmanTable.read(input, dataStart, dataEnd, consumed);
			streamsStart += consumed[0];
			previousHuffmanTable = huffmanTable;
		} else {
			if (previousHuffmanTable == null) {
				throw new IOException("Invalid ZSTD data: treeless literals without previous Huffman table");
			}
			huffmanTable = previousHuffmanTable;
		}

		ensureLiteralsCapacity(regeneratedSize);
		literalsLength = regeneratedSize;
		if (streamCount == 1) {
			huffmanTable.decodeStream(input, streamsStart, dataEnd, literals, 0, regeneratedSize);
		} else {
			if (dataEnd - streamsStart < 10) {
				throw new IOException("Invalid ZSTD data: literals too short for 4 streams");
			}
			final int size1 = (input[streamsStart] & 0xFF) | (input[streamsStart + 1] & 0xFF) << 8;
			final int size2 = (input[streamsStart + 2] & 0xFF) | (input[streamsStart + 3] & 0xFF) << 8;
			final int size3 = (input[streamsStart + 4] & 0xFF) | (input[streamsStart + 5] & 0xFF) << 8;
			final int stream1 = streamsStart + 6;
			final int stream2 = stream1 + size1;
			final int stream3 = stream2 + size2;
			final int stream4 = stream3 + size3;
			if (stream4 >= dataEnd) {
				throw new IOException("Invalid ZSTD data: invalid literal stream sizes");
			}
			final int segmentSize = (regeneratedSize + 3) / 4;
			final int lastSegmentSize = regeneratedSize - 3 * segmentSize;
			if (lastSegmentSize < 0) {
				throw new IOException("Invalid ZSTD data: invalid literals size for 4 streams");
			}
			huffmanTable.decodeStream(input, stream1, stream2, literals, 0, segmentSize);
			huffmanTable.decodeStream(input, stream2, stream3, literals, segmentSize, segmentSize);
			huffmanTable.decodeStream(input, stream3, stream4, literals, 2 * segmentSize, segmentSize);
			huffmanTable.decodeStream(input, stream4, dataEnd, literals, 3 * segmentSize, lastSegmentSize);
		}
		return dataEnd;
	}

	private void ensureLiteralsCapacity(final int size) {
		if (literals.length < size) {
			literals = new byte[Math.max(size, Math.min(MAX_BLOCK_SIZE, literals.length * 2))];
		}
	}

	private void copyLiterals(final int literalPosition, final int length) throws IOException {
		checkOutput(length);
		System.arraycopy(literals, literalPosition, output, outputPosition, length);
		outputPosition += length;
	}

	private void checkOutput(final int length) throws IOException {
		if (length > output.length - outputPosition) {
			throw new IOException("Invalid ZSTD data: uncompressed data exceeds the expected length " + output.length);
		}
	}

	private void checkInput(final int length) throws IOException {
		if (length > inputEnd - inputPosition) {
			throw new IOException("Invalid ZSTD data: unexpected end of data");
		}
	}

	private static void checkPosition(final int position, final int end) throws IOException {
		if (position > end) {
			throw new IOException("Invalid ZSTD data: unexpected end of block");
		}
	}

	private int readByte() throws IOException {
		checkInput(1);
		return input[inputPosition++] & 0xFF;
	}

	private int readInt32() throws IOException {
		checkInput(4);
		final int value = (input[inputPosition] & 0xFF) | (input[inputPosition + 1] & 0xFF) << 8 | (input[inputPosition + 2] & 0xFF) << 16 | (input[inputPosition + 3] & 0xFF) << 24;
		inputPosition += 4;
		return value;
	}

	/**
	 * Huffman decoding table for literals.
	 */
	static final class HuffmanTable {
		private static final int MAX_BITS = 11;

		private final int maxBits;
		private final byte[] symbols;
		private final byte[] numberOfBits;

		private HuffmanTable(final int maxBits, final byte[] symbols, final byte[] numberOfBits) {
			this.maxBits = maxBits;
			this.symbols = symbols;
			this.numberOfBits = numberOfBits;
		}

		/**
		 * Reads a Huffman tree description (weights, either direct or FSE compressed) and builds the table.
		 */
		static HuffmanTable read(final byte[] data, final int offset, final int end, final int[] consumedBytes) throws IOException {
			checkPosition(offset + 1, end);
			final int header = data[offset] & 0xFF;
			final int[] weights = new int[256];
			int weightCount;
			if (header < 128) {
				// FSE compressed weights
				final int compressedEnd = offset + 1 + header;
				checkPosition(compressedEnd, end);
				final int[] tableBytes = new int[1];
				final ZstdFseTable table = ZstdFseTable.read(data, offset + 1, compressedEnd, 255, 6, tableBytes);
				final ZstdBackwardBitReader reader = new ZstdBackwardBitReader(data, offset + 1 + tableBytes[0], compressedEnd);
				int state1 = (int) reader.readBits(table.accuracyLog);
				int state2 = (int) reader.readBits(table.accuracyLog);
				weightCount = 0;
				// Two interleaved states, until the bitstream is exhausted
				while (true) {
					if (weightCount > 253) {
						throw new IOException("Invalid ZSTD data: too many Huffman weights");
					}
					weights[weightCount++] = table.symbols[state1];
					state1 = table.baselines[state1] + (int) reader.readBits(table.numberOfBits[state1]);
					if (reader.isOverflow()) {
						weights[weightCount++] = table.symbols[state2];
						break;
					}
					weights[weightCount++] = table.symbols[state2];
					state2 = table.baselines[state2] + (int) reader.readBits(table.numberOfBits[state2]);
					if (reader.isOverflow()) {
						weights[weightCount++] = table.symbols[state1];
						break;
					}
				}
				consumedBytes[0] = 1 + header;
			} else {
				// Direct weights, 4 bits each
				weightCount = header - 127;
				final int byteCount = (weightCount + 1) / 2;
				checkPosition(offset + 1 + byteCount, end);
				for (int i = 0; i < weightCount; i++) {
					final int value = data[offset + 1 + i / 2] & 0xFF;
					weights[i] = (i % 2 == 0) ? value >>> 4 : value & 0x0F;
				}
				consumedBytes[0] = 1 + byteCount;
			}

			// The weight of the last symbol is implied: the sum of all 2^(weight-1) must be a power of 2
			int weightSum = 0;
			for (int i = 0; i < weightCount; i++) {
				if (weights[i] > MAX_BITS + 1) {
					throw new IOException("Invalid ZSTD data: invalid Huffman weight");
				} else if (weights[i] > 0) {
					weightSum += 1 << (weights[i] - 1);
				}
			}
			if (weightSum == 0) {
				throw new IOException("Invalid ZSTD data: empty Huffman tree");
			}
			final int maxBits = 32 - Integer.numberOfLeadingZeros(weightSum);
			if (maxBits > MAX_BITS) {
				throw new IOException("Invalid ZSTD data: Huffman codes too long");
			}
			final int rest = (1 << maxBits) - weightSum;
			if (Integer.bitCount(rest) != 1) {
				throw new IOException("Invalid ZSTD data: invalid Huffman weights");
			}
			weights[weightCount] = 32 - Integer.numberOfLeadingZeros(rest);
			final int symbolCount = weightCount + 1;
			if (symbolCount > 256) {
				throw new IOException("Invalid ZSTD data: too many Huffman symbols");
			}

			// Ranges of the table by weight: lower weights (longer codes) first, within a weight by symbol
			final int[] rankStart = new int[maxBits + 2];
			final int[] rankCount = new int[maxBits + 2];
			for (int symbol = 0; symbol < symbolCount; symbol++) {
				rankCount[weights[symbol]]++;
			}
			int nextStart = 0;
			for (int weight = 1; weight <= maxBits; weight++) {
				rankStart[weight] = nextStart;
				nextStart += rankCount[weight] << (weight - 1);
			}

			final int tableSize = 1 << maxBits;
			final byte[] symbols = new byte[tableSize];
			final byte[] bits = new byte[tableSize];
			for (int symbol = 0; symbol < symbolCount; symbol++) {
				final int weight = weights[symbol];
				if (weight == 0) {
					continue;
				}
				final int length = 1 << (weight - 1);
				final int start = rankStart[weight];
				for (int i = start; i < start + length; i++) {
					symbols[i] = (byte) symbol;
					bits[i] = (byte) (maxBits + 1 - weight);
				}
				rankStart[weight] += length;
			}
			return new HuffmanTable(maxBits, symbols, bits);
		}

		/**
		 * Decodes a Huffman stream of exactly count symbols, which must consume the stream completely.
		 */
		void decodeStream(final byte[] data, final int start, final int end, final byte[] target, final int targetOffset, final int count) throws IOException {
			final ZstdBackwardBitReader reader = new ZstdBackwardBitReader(data, start, end);
			for (int i = 0; i < count; i++) {
				final int index = (int) reader.peekBits(maxBits);
				target[targetOffset + i] = symbols[index];
				reader.skipBits(numberOfBits[index]);
			}
			if (!reader.isFinished()) {
				throw new IOException("Invalid ZSTD data: Huffman stream does not match its size");
			}
		}
	}
}
