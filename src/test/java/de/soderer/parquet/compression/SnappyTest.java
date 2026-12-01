package de.soderer.parquet.compression;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Random;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import de.soderer.parquet.metadata.CompressionCodec;

@SuppressWarnings("static-method")
public class SnappyTest {
	@Test
	public void testRoundTrip() throws Exception {
		final Random random = new Random(4711);
		final byte[][] testData = {
				new byte[0],
				"a".getBytes(StandardCharsets.UTF_8),
				"abcdabcdabcdabcdabcd".getBytes(StandardCharsets.UTF_8),
				"Name-äöü€;".repeat(20000).getBytes(StandardCharsets.UTF_8),
				new byte[100000],
				randomBytes(random, 200000),
				mixedBytes(random, 300000)
		};
		for (final byte[] data : testData) {
			final byte[] compressed = Snappy.compress(data);
			Assertions.assertArrayEquals(data, Snappy.decompress(compressed, 0, compressed.length, data.length));
			Assertions.assertEquals(data.length, Snappy.getUncompressedLength(compressed, 0, compressed.length));
		}
	}

	@Test
	public void testCompressionRatio() throws Exception {
		final byte[] data = "Repeated text for a good compression ratio. ".repeat(10000).getBytes(StandardCharsets.UTF_8);
		Assertions.assertTrue(Snappy.compress(data).length < data.length / 10);
	}

	@Test
	public void testReferenceData() throws Exception {
		// Literal "abcd" followed by a copy of 8 bytes with offset 4: "abcdabcdabcd"
		final byte[] compressed = { 12, 0x0C, 'a', 'b', 'c', 'd', 0x11, 0x04 };
		Assertions.assertEquals("abcdabcdabcd", new String(Snappy.decompress(compressed, 0, compressed.length, 12), StandardCharsets.US_ASCII));

		// The same with a copy with 4 byte offset, which other compressors may write
		final byte[] compressedWith4ByteOffset = { 12, 0x0C, 'a', 'b', 'c', 'd', 0x1F, 0x04, 0x00, 0x00, 0x00 };
		Assertions.assertEquals("abcdabcdabcd", new String(Snappy.decompress(compressedWith4ByteOffset, 0, compressedWith4ByteOffset.length, 12), StandardCharsets.US_ASCII));
	}

	@Test
	public void testInvalidData() {
		// Wrong expected length
		final byte[] compressed = Snappy.compress("test data".getBytes(StandardCharsets.UTF_8));
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(compressed, 0, compressed.length, 5));
		// Copy before the start of the output
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[] { 8, 0x11, 0x04 }, 0, 3, 8));
		// Truncated literal
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[] { 4, 0x0C, 'a' }, 0, 3, 4));
		// Output shorter than declared
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[] { 10, 0x00, 'a' }, 0, 3, 10));
	}

	@Test
	public void testRandomDamages() throws Exception {
		final Random random = new Random(3);
		final byte[] data = mixedBytes(random, 100_000);
		final byte[] compressed = Snappy.compress(data);
		final byte[] lz4Compressed = Lz4.compress(data);
		for (int i = 0; i < 300; i++) {
			final byte[] damaged = compressed.clone();
			damaged[random.nextInt(damaged.length)] = (byte) random.nextInt(256);
			try {
				Snappy.decompress(damaged, 0, damaged.length, data.length);
			} catch (@SuppressWarnings("unused") final IOException e) {
				// expected
			}
			final byte[] lz4Damaged = lz4Compressed.clone();
			lz4Damaged[random.nextInt(lz4Damaged.length)] = (byte) random.nextInt(256);
			try {
				Lz4.decompressBlock(lz4Damaged, 0, lz4Damaged.length, data.length);
			} catch (@SuppressWarnings("unused") final IOException e) {
				// expected
			}
		}
		// Long literals with 1 to 3 length bytes, and invalid literal lengths
		for (final int length : new int[] { 61, 300, 70_000 }) {
			final byte[] literal = randomBytes(random, length);
			final byte[] literalCompressed = Snappy.compress(literal);
			Assertions.assertArrayEquals(literal, Snappy.decompress(literalCompressed, 0, literalCompressed.length, length));
		}
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[] { 10, (byte) 0xFC, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0x7F }, 0, 6, 10));
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[] { 10, (byte) 0xF0 }, 0, 2, 10));
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[] { 10, 0x01 }, 0, 2, 10));
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[] { 10, 0x02, 0x01 }, 0, 3, 10));
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[] { 10, 0x03, 0x01 }, 0, 3, 10));
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[] { 10, 0x00, 'a', 0x03, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF }, 0, 8, 10));
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[] { 2, 0x00, 'a', 0x05, 0x01 }, 0, 5, 2));
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[] { (byte) 0x80, (byte) 0x80 }, 0, 2, -1));
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[] { (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x01 }, 0, 6, -1));
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[] { (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x0F }, 0, 5, -1));
		Assertions.assertThrows(IOException.class, () -> Snappy.decompress(new byte[2], 1, 5, -1));
	}

	@Test
	public void testCompressionUtilities() throws Exception {
		final byte[] data = "Some page data, some page data, some page data".getBytes(StandardCharsets.UTF_8);
		for (final int codec : new int[] { CompressionCodec.UNCOMPRESSED, CompressionCodec.SNAPPY, CompressionCodec.GZIP }) {
			final byte[] compressed = CompressionUtilities.compress(codec, data);
			Assertions.assertArrayEquals(data, CompressionUtilities.decompress(codec, compressed, 0, compressed.length, data.length));
		}
		Assertions.assertThrows(IOException.class, () -> CompressionUtilities.compress(CompressionCodec.BROTLI, data));
	}

	private static byte[] randomBytes(final Random random, final int length) {
		final byte[] data = new byte[length];
		random.nextBytes(data);
		return data;
	}

	private static byte[] mixedBytes(final Random random, final int length) {
		final byte[] data = new byte[length];
		int position = 0;
		while (position < length) {
			final int blockLength = Math.min(length - position, random.nextInt(200) + 1);
			if (random.nextBoolean() && position > 1000) {
				// Repeat earlier data, also with overlapping offsets
				final int offset = random.nextInt(Math.min(position, 70000)) + 1;
				for (int i = 0; i < blockLength; i++) {
					data[position + i] = data[position + i - offset];
				}
			} else {
				for (int i = 0; i < blockLength; i++) {
					data[position + i] = (byte) random.nextInt(4);
				}
			}
			position += blockLength;
		}
		return data;
	}
}
