package de.soderer.parquet.compression;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Random;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import de.soderer.parquet.metadata.CompressionCodec;

@SuppressWarnings("static-method")
public class Lz4Test {
	private static final String REFERENCE_TEXT = "Hello Parquet! ".repeat(20) + "äöü€ 0123456789";

	/** REFERENCE_TEXT compressed by the reference implementation (LZ4 block). */
	private static final byte[] REFERENCE_BLOCK = { -1, 0, 72, 101, 108, 108, 111, 32, 80, 97, 114, 113, 117, 101, 116, 33, 32, 15, 0, -1, 11, -16, 5, -61, -92, -61, -74, -61, -68, -30, -126, -84, 32, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57 };

	@Test
	public void testReferenceBlock() throws Exception {
		final byte[] expected = REFERENCE_TEXT.getBytes(StandardCharsets.UTF_8);
		Assertions.assertArrayEquals(expected, Lz4.decompressBlock(REFERENCE_BLOCK, 0, REFERENCE_BLOCK.length, expected.length));
	}

	@Test
	public void testRoundTrip() throws Exception {
		final Random random = new Random(4711);
		final byte[] randomData = new byte[100_000];
		random.nextBytes(randomData);
		final byte[][] testData = {
				new byte[0],
				"a".getBytes(StandardCharsets.UTF_8),
				"exactly 13 by".getBytes(StandardCharsets.UTF_8),
				REFERENCE_TEXT.repeat(1000).getBytes(StandardCharsets.UTF_8),
				new byte[300_000],
				randomData
		};
		for (final byte[] data : testData) {
			final byte[] compressed = Lz4.compress(data);
			Assertions.assertArrayEquals(data, Lz4.decompressBlock(compressed, 0, compressed.length, data.length));
		}
	}

	@Test
	public void testHadoopFraming() throws Exception {
		final byte[] part1 = "First part of the data, ".repeat(10).getBytes(StandardCharsets.UTF_8);
		final byte[] part2 = "second part.".getBytes(StandardCharsets.UTF_8);
		final byte[] block1 = Lz4.compress(part1);
		final byte[] block2 = Lz4.compress(part2);
		final byte[] framed = new byte[16 + block1.length + block2.length];
		int position = writeFrameHeader(framed, 0, part1.length, block1.length);
		System.arraycopy(block1, 0, framed, position, block1.length);
		position = writeFrameHeader(framed, position + block1.length, part2.length, block2.length);
		System.arraycopy(block2, 0, framed, position, block2.length);

		final byte[] decompressed = CompressionUtilities.decompress(CompressionCodec.LZ4, framed, 0, framed.length, part1.length + part2.length);
		Assertions.assertEquals(new String(part1, StandardCharsets.UTF_8) + new String(part2, StandardCharsets.UTF_8), new String(decompressed, StandardCharsets.UTF_8));

		// Fallback to a plain LZ4 block
		final byte[] text = REFERENCE_TEXT.getBytes(StandardCharsets.UTF_8);
		Assertions.assertArrayEquals(text, CompressionUtilities.decompress(CompressionCodec.LZ4, REFERENCE_BLOCK, 0, REFERENCE_BLOCK.length, text.length));
	}

	@Test
	public void testInvalidData() {
		// Match offset before the start of the output
		Assertions.assertThrows(IOException.class, () -> Lz4.decompressBlock(new byte[] { 0x10, 'a', 0x05, 0x00 }, 0, 4, 10));
		// Wrong length
		Assertions.assertThrows(IOException.class, () -> Lz4.decompressBlock(REFERENCE_BLOCK, 0, REFERENCE_BLOCK.length, 10));
		// Truncated
		Assertions.assertThrows(IOException.class, () -> Lz4.decompressBlock(REFERENCE_BLOCK, 0, 20, 320));
	}

	private static int writeFrameHeader(final byte[] target, final int position, final int uncompressedLength, final int compressedLength) {
		for (int i = 0; i < 4; i++) {
			target[position + i] = (byte) (uncompressedLength >>> (24 - 8 * i));
			target[position + 4 + i] = (byte) (compressedLength >>> (24 - 8 * i));
		}
		return position + 8;
	}
}
