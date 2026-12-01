package de.soderer.parquet.encoding;

import java.io.IOException;
import java.util.Random;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

@SuppressWarnings("static-method")
public class RleBitPackingHybridTest {
	@Test
	public void testSpecificationExample() throws Exception {
		// Example of the Parquet specification: values 0 to 7 with bit width 3 are bit packed as 0x88 0xC6 0xFA
		final int[] values = { 0, 1, 2, 3, 4, 5, 6, 7 };
		final byte[] encoded = RleBitPackingHybridEncoder.encode(values, values.length, 3);
		Assertions.assertArrayEquals(new byte[] { 0x03, (byte) 0x88, (byte) 0xC6, (byte) 0xFA }, encoded);
		Assertions.assertArrayEquals(values, RleBitPackingHybridDecoder.decode(encoded, 0, encoded.length, 3, values.length));
	}

	@Test
	public void testRleRun() throws Exception {
		final int[] values = new int[100];
		java.util.Arrays.fill(values, 1);
		final byte[] encoded = RleBitPackingHybridEncoder.encode(values, values.length, 1);
		// Header 100 << 1 = 200 as varint (0xC8 0x01), value 1 in one byte
		Assertions.assertArrayEquals(new byte[] { (byte) 0xC8, 0x01, 0x01 }, encoded);
		Assertions.assertArrayEquals(values, RleBitPackingHybridDecoder.decode(encoded, 0, encoded.length, 1, values.length));
	}

	@Test
	public void testRandomRoundTrip() throws Exception {
		final Random random = new Random(4711);
		for (final int bitWidth : new int[] { 0, 1, 2, 3, 5, 8, 13, 16, 24, 31, 32 }) {
			for (int round = 0; round < 50; round++) {
				final int count = random.nextInt(2000);
				final int[] values = new int[count];
				int index = 0;
				while (index < count) {
					// Mix of runs and random values
					final int value = bitWidth == 32 ? random.nextInt() : (int) (random.nextInt() & ((1L << bitWidth) - 1));
					final int runLength = random.nextBoolean() ? 1 : random.nextInt(30) + 1;
					for (int i = 0; i < runLength && index < count; i++) {
						values[index++] = value;
					}
				}
				final byte[] encoded = RleBitPackingHybridEncoder.encode(values, count, bitWidth);
				Assertions.assertArrayEquals(values, RleBitPackingHybridDecoder.decode(encoded, 0, encoded.length, bitWidth, count), "Bit width " + bitWidth + ", count " + count);
			}
		}
	}

	@Test
	public void testBitWidth() {
		Assertions.assertEquals(0, RleBitPackingHybridEncoder.getBitWidth(0));
		Assertions.assertEquals(1, RleBitPackingHybridEncoder.getBitWidth(1));
		Assertions.assertEquals(2, RleBitPackingHybridEncoder.getBitWidth(3));
		Assertions.assertEquals(3, RleBitPackingHybridEncoder.getBitWidth(4));
		Assertions.assertEquals(31, RleBitPackingHybridEncoder.getBitWidth(Integer.MAX_VALUE));
	}

	@Test
	public void testInvalidArguments() {
		Assertions.assertThrows(IllegalArgumentException.class, () -> RleBitPackingHybridEncoder.encode(new int[1], 1, 33));
		Assertions.assertThrows(IllegalArgumentException.class, () -> RleBitPackingHybridEncoder.encode(new int[1], 1, -1));
		Assertions.assertThrows(IllegalArgumentException.class, () -> RleBitPackingHybridEncoder.encode(new int[1], 2, 1));
		Assertions.assertThrows(IllegalArgumentException.class, () -> RleBitPackingHybridEncoder.encode(new int[1], -1, 1));
		Assertions.assertThrows(IOException.class, () -> RleBitPackingHybridDecoder.decode(new byte[2], 0, 2, 33, 1));
		Assertions.assertThrows(IOException.class, () -> RleBitPackingHybridDecoder.decode(new byte[2], 0, 2, -1, 1));
		Assertions.assertThrows(IOException.class, () -> RleBitPackingHybridDecoder.decode(new byte[2], 0, 2, 1, -1));
		Assertions.assertThrows(IOException.class, () -> RleBitPackingHybridDecoder.decode(new byte[2], 1, 5, 1, 1));
		Assertions.assertThrows(IOException.class, () -> RleBitPackingHybridDecoder.decode(new byte[2], -1, 1, 1, 1));
		// Empty bit packed run
		Assertions.assertThrows(IOException.class, () -> RleBitPackingHybridDecoder.decode(new byte[] { 0x01 }, 0, 1, 1, 1));
		// RLE value missing
		Assertions.assertThrows(IOException.class, () -> RleBitPackingHybridDecoder.decode(new byte[] { 0x10 }, 0, 1, 8, 1));
		// Endless varint
		Assertions.assertThrows(IOException.class, () -> RleBitPackingHybridDecoder.decode(new byte[] { (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80 }, 0, 6, 1, 1));
	}

	@Test
	public void testInvalidData() {
		// Data ends within a bit packed run
		Assertions.assertThrows(IOException.class, () -> RleBitPackingHybridDecoder.decode(new byte[] { 0x03, 0x01 }, 0, 2, 3, 8));
		// Empty RLE run would cause an endless loop
		Assertions.assertThrows(IOException.class, () -> RleBitPackingHybridDecoder.decode(new byte[] { 0x00, 0x01 }, 0, 2, 1, 8));
		// More values requested than available
		Assertions.assertThrows(IOException.class, () -> RleBitPackingHybridDecoder.decode(new byte[] { 0x04, 0x01 }, 0, 2, 1, 8));
	}
}
