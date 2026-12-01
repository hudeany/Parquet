package de.soderer.parquet.compression;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Random;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import de.soderer.parquet.metadata.CompressionCodec;

@SuppressWarnings("static-method")
public class ZstdTest {
	private static final String REFERENCE_TEXT = "Hello Parquet! ".repeat(20) + "äöü€ 0123456789";

	/** REFERENCE_TEXT compressed by the reference implementation (level 3, with content checksum). */
	private static final byte[] REFERENCE_FRAME = { 40, -75, 47, -3, 100, 64, 0, 93, 1, 0, 52, 2, 72, 101, 108, 108, 111, 32, 80, 97, 114, 113, 117, 101, 116, 33, 32, -61, -92, -61, -74, -61, -68, -30, -126, -84, 32, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 1, 0, 26, -94, -50, 58, 91, -2, 24, -110 };

	@Test
	public void testReferenceFrame() throws Exception {
		final byte[] expected = REFERENCE_TEXT.getBytes(StandardCharsets.UTF_8);
		Assertions.assertArrayEquals(expected, ZstdDecompressor.decompress(REFERENCE_FRAME, 0, REFERENCE_FRAME.length, expected.length));
	}

	@Test
	public void testRoundTrip() throws Exception {
		final Random random = new Random(4711);
		final byte[][] testData = {
				new byte[0],
				"a".getBytes(StandardCharsets.UTF_8),
				"abc".repeat(100).getBytes(StandardCharsets.UTF_8),
				new byte[500_000],
				randomBytes(random, 300_000, 256),
				randomBytes(random, 400_000, 8),
				skewedBytes(random, 300_000),
				sequentialLongs(200_000),
				REFERENCE_TEXT.repeat(5000).getBytes(StandardCharsets.UTF_8)
		};
		for (final byte[] data : testData) {
			final byte[] compressed = ZstdCompressor.compress(data);
			Assertions.assertArrayEquals(data, ZstdDecompressor.decompress(compressed, 0, compressed.length, data.length));
		}

		// Text and repeating data must compress well
		final byte[] text = REFERENCE_TEXT.repeat(5000).getBytes(StandardCharsets.UTF_8);
		Assertions.assertTrue(ZstdCompressor.compress(text).length < text.length / 50);
		final byte[] fewSymbols = randomBytes(random, 100_000, 8);
		Assertions.assertTrue(ZstdCompressor.compress(fewSymbols).length < fewSymbols.length / 2);
	}

	@Test
	public void testReferenceResources() throws Exception {
		final byte[] expected = readResource("zstd_reference.bin");
		for (final String fileName : new String[] { "zstd_reference_level19.zst", "zstd_reference_level1.zst", "zstd_reference_streamed.zst", "zstd_reference_negative.zst" }) {
			final byte[] compressed = readResource(fileName);
			Assertions.assertArrayEquals(expected, ZstdDecompressor.decompress(compressed, 0, compressed.length, expected.length), fileName);
		}
	}

	@Test
	public void testChecksumOfShortData() throws Exception {
		// Checksums of 13 and 45 bytes cover all tail cases of XXH64 (8, 4 and 1 byte steps, below and above 32 bytes)
		final byte[] frame13 = { 40, -75, 47, -3, 36, 13, 105, 0, 0, 72, 101, 108, 108, 111, 32, 119, 111, 114, 108, 100, 33, 33, 114, -8, -59, -84 };
		Assertions.assertEquals("Hello world!!", new String(ZstdDecompressor.decompress(frame13, 0, frame13.length, 13), StandardCharsets.US_ASCII));
		final byte[] frame45 = { 40, -75, 47, -3, 36, 45, 105, 1, 0, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 97, 98, 99, 100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115, 116, 117, 118, 119, 120, 121, 122, 65, 66, 67, 68, 69, 70, 71, 72, 73, -14, 108, 64, -62 };
		Assertions.assertEquals("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHI", new String(ZstdDecompressor.decompress(frame45, 0, frame45.length, 45), StandardCharsets.US_ASCII));
	}

	@Test
	public void testHandmadeFrames() throws Exception {
		// RLE block: single segment frame with 1 byte content size 5
		final byte[] rleFrame = { 0x28, (byte) 0xB5, 0x2F, (byte) 0xFD, 0x20, 0x05, 43, 0, 0, 'x' };
		Assertions.assertEquals("xxxxx", new String(ZstdDecompressor.decompress(rleFrame, 0, rleFrame.length, 5), StandardCharsets.US_ASCII));

		// Raw block with window descriptor and 2 byte content size (value + 256)
		final byte[] rawData = new byte[300];
		java.util.Arrays.fill(rawData, (byte) 'r');
		final byte[] rawFrame = new byte[4 + 1 + 1 + 2 + 3 + 300];
		System.arraycopy(new byte[] { 0x28, (byte) 0xB5, 0x2F, (byte) 0xFD, 0x40, 0x00, 44, 0, (byte) ((300 << 3) | 1), (byte) ((300 << 3) >>> 8), 0 }, 0, rawFrame, 0, 11);
		System.arraycopy(rawData, 0, rawFrame, 11, 300);
		Assertions.assertArrayEquals(rawData, ZstdDecompressor.decompress(rawFrame, 0, rawFrame.length, 300));

		// Content size does not match
		final byte[] wrongContentSize = rleFrame.clone();
		wrongContentSize[5] = 6;
		Assertions.assertThrows(IOException.class, () -> ZstdDecompressor.decompress(wrongContentSize, 0, wrongContentSize.length, 5));
		// Reserved bit in frame header
		final byte[] reservedBit = rleFrame.clone();
		reservedBit[4] = 0x28;
		Assertions.assertThrows(IOException.class, () -> ZstdDecompressor.decompress(reservedBit, 0, reservedBit.length, 5));
		// Dictionary id
		final byte[] dictionary = { 0x28, (byte) 0xB5, 0x2F, (byte) 0xFD, 0x21, 0x07, 0x05, 43, 0, 0, 'x' };
		Assertions.assertThrows(IOException.class, () -> ZstdDecompressor.decompress(dictionary, 0, dictionary.length, 5));
		// Reserved block type
		final byte[] reservedBlockType = rleFrame.clone();
		reservedBlockType[6] = 47;
		Assertions.assertThrows(IOException.class, () -> ZstdDecompressor.decompress(reservedBlockType, 0, reservedBlockType.length, 5));
		// Output larger than expected
		Assertions.assertThrows(IOException.class, () -> ZstdDecompressor.decompress(rleFrame, 0, rleFrame.length, 4));
		// Empty data and skippable frame exceeding the data
		Assertions.assertThrows(IOException.class, () -> ZstdDecompressor.decompress(new byte[0], 0, 0, 0));
		Assertions.assertThrows(IOException.class, () -> ZstdDecompressor.decompress(new byte[] { 0x50, 0x2A, 0x4D, 0x18, 9, 0, 0, 0 }, 0, 8, 0));
		Assertions.assertThrows(IOException.class, () -> ZstdDecompressor.decompress(rleFrame, 0, rleFrame.length, -1));
	}

	@Test
	public void testConcatenatedAndSkippableFrames() throws Exception {
		final byte[] first = ZstdCompressor.compress("first ".getBytes(StandardCharsets.UTF_8));
		final byte[] second = ZstdCompressor.compress("second".getBytes(StandardCharsets.UTF_8));
		final byte[] skippable = { 0x50, 0x2A, 0x4D, 0x18, 3, 0, 0, 0, 1, 2, 3 };
		final byte[] data = new byte[first.length + skippable.length + second.length];
		System.arraycopy(first, 0, data, 0, first.length);
		System.arraycopy(skippable, 0, data, first.length, skippable.length);
		System.arraycopy(second, 0, data, first.length + skippable.length, second.length);
		Assertions.assertEquals("first second", new String(ZstdDecompressor.decompress(data, 0, data.length, 12), StandardCharsets.UTF_8));
	}

	@Test
	public void testInvalidData() {
		final byte[] expected = REFERENCE_TEXT.getBytes(StandardCharsets.UTF_8);
		// Wrong length
		Assertions.assertThrows(IOException.class, () -> ZstdDecompressor.decompress(REFERENCE_FRAME, 0, REFERENCE_FRAME.length, expected.length - 1));
		// Damaged checksum
		final byte[] damagedChecksum = REFERENCE_FRAME.clone();
		damagedChecksum[damagedChecksum.length - 1] ^= 1;
		Assertions.assertThrows(IOException.class, () -> ZstdDecompressor.decompress(damagedChecksum, 0, damagedChecksum.length, expected.length));
		// Truncated
		Assertions.assertThrows(IOException.class, () -> ZstdDecompressor.decompress(REFERENCE_FRAME, 0, 30, expected.length));
		// No ZSTD data
		Assertions.assertThrows(IOException.class, () -> ZstdDecompressor.decompress(new byte[] { 1, 2, 3, 4, 5 }, 0, 5, 5));

		// Random damages: always an IOException, never another exception
		final Random random = new Random(1);
		final byte[] compressed = ZstdCompressor.compress(skewedBytes(random, 50_000));
		for (int i = 0; i < 500; i++) {
			final byte[] damaged = compressed.clone();
			damaged[4 + random.nextInt(damaged.length - 4)] = (byte) random.nextInt(256);
			try {
				ZstdDecompressor.decompress(damaged, 0, damaged.length, 50_000);
			} catch (@SuppressWarnings("unused") final IOException e) {
				// expected
			}
		}
	}

	@Test
	public void testCompressionUtilities() throws Exception {
		final byte[] data = REFERENCE_TEXT.getBytes(StandardCharsets.UTF_8);
		final byte[] compressed = CompressionUtilities.compress(CompressionCodec.ZSTD, data);
		Assertions.assertArrayEquals(data, CompressionUtilities.decompress(CompressionCodec.ZSTD, compressed, 0, compressed.length, data.length));
	}

	private static byte[] readResource(final String fileName) throws Exception {
		try (java.io.InputStream inputStream = ZstdTest.class.getResourceAsStream("/" + fileName)) {
			Assertions.assertNotNull(inputStream, "Missing test resource " + fileName);
			return inputStream.readAllBytes();
		}
	}

	private static byte[] randomBytes(final Random random, final int length, final int symbolCount) {
		final byte[] data = new byte[length];
		for (int i = 0; i < length; i++) {
			data[i] = (byte) random.nextInt(symbolCount);
		}
		return data;
	}

	private static byte[] skewedBytes(final Random random, final int length) {
		final byte[] data = new byte[length];
		for (int i = 0; i < length; i++) {
			data[i] = (byte) Math.min(255, (int) (-Math.log(1 - random.nextDouble()) * 20));
		}
		return data;
	}

	private static byte[] sequentialLongs(final int count) {
		final byte[] data = new byte[count * 8];
		for (int i = 0; i < count; i++) {
			for (int k = 0; k < 8; k++) {
				data[i * 8 + k] = (byte) ((long) i >>> (8 * k));
			}
		}
		return data;
	}
}
