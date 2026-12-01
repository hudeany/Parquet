package de.soderer.parquet.encoding;

import java.io.IOException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

@SuppressWarnings("static-method")
public class DeltaBinaryPackedDecoderTest {
	/**
	 * Example of the Parquet specification: 1, 2, 3, 4, 5 with block size 128 and 4 miniblocks.
	 */
	private static final byte[] EXAMPLE = {
			(byte) 0x80, 0x01, // block size 128
			0x04, // 4 miniblocks
			0x05, // 5 values
			0x02, // first value 1 (zigzag)
			0x02, // min delta 1 (zigzag)
			0x00, 0x00, 0x00, 0x00 // bit widths 0: all deltas equal the min delta
	};

	@Test
	public void testSpecificationExample() throws Exception {
		final DeltaBinaryPackedDecoder decoder = DeltaBinaryPackedDecoder.decode(EXAMPLE, 0, EXAMPLE.length, 5);
		Assertions.assertArrayEquals(new long[] { 1, 2, 3, 4, 5 }, decoder.getValues());
		Assertions.assertEquals(EXAMPLE.length, decoder.getEndPosition());

		// Fewer values than encoded
		Assertions.assertArrayEquals(new long[] { 1, 2 }, DeltaBinaryPackedDecoder.decode(EXAMPLE, 0, EXAMPLE.length, 2).getValues());
		// No values: the blocks are skipped
		Assertions.assertEquals(EXAMPLE.length, DeltaBinaryPackedDecoder.decode(EXAMPLE, 0, EXAMPLE.length, 0).getEndPosition());
	}

	@Test
	public void testBitPackedDeltas() throws Exception {
		// 3 values: 10, 7 (delta -3), 12 (delta 5); min delta -3, packed deltas 0 and 8 with bit width 4
		final byte[] data = {
				(byte) 0x80, 0x01, 0x04, 0x03, 0x14, // header, first value 10
				0x05, // min delta -3
				0x04, 0x00, 0x00, 0x00, // bit width 4 for the first miniblock
				(byte) 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 // 32 values of 4 bits: 0, 8, 0, ...
		};
		Assertions.assertArrayEquals(new long[] { 10, 7, 12 }, DeltaBinaryPackedDecoder.decode(data, 0, data.length, 3).getValues());
	}

	@Test
	public void testInvalidData() {
		// Block size not a multiple of 128
		Assertions.assertThrows(IOException.class, () -> DeltaBinaryPackedDecoder.decode(new byte[] { 0x10, 0x04, 0x05, 0x02 }, 0, 4, 5));
		// Invalid number of miniblocks
		Assertions.assertThrows(IOException.class, () -> DeltaBinaryPackedDecoder.decode(new byte[] { (byte) 0x80, 0x01, 0x03, 0x05, 0x02 }, 0, 5, 5));
		// More values requested than encoded
		Assertions.assertThrows(IOException.class, () -> DeltaBinaryPackedDecoder.decode(EXAMPLE, 0, EXAMPLE.length, 6));
		// Truncated
		Assertions.assertThrows(IOException.class, () -> DeltaBinaryPackedDecoder.decode(EXAMPLE, 0, 7, 5));
		Assertions.assertThrows(IOException.class, () -> DeltaBinaryPackedDecoder.decode(EXAMPLE, 0, 7, 0));
		Assertions.assertThrows(IOException.class, () -> DeltaBinaryPackedDecoder.decode(EXAMPLE, 0, 2, 5));
		// Invalid bit width
		final byte[] invalidBitWidth = EXAMPLE.clone();
		invalidBitWidth[6] = 65;
		Assertions.assertThrows(IOException.class, () -> DeltaBinaryPackedDecoder.decode(invalidBitWidth, 0, invalidBitWidth.length, 5));
		// Miniblock data missing
		final byte[] missingData = EXAMPLE.clone();
		missingData[6] = 8;
		Assertions.assertThrows(IOException.class, () -> DeltaBinaryPackedDecoder.decode(missingData, 0, missingData.length, 5));
		Assertions.assertThrows(IOException.class, () -> DeltaBinaryPackedDecoder.decode(EXAMPLE, 0, EXAMPLE.length, -1));
		Assertions.assertThrows(IOException.class, () -> DeltaBinaryPackedDecoder.decode(EXAMPLE, 5, EXAMPLE.length, 1));
		// Endless varint
		Assertions.assertThrows(IOException.class, () -> DeltaBinaryPackedDecoder.decode(new byte[] { (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF }, 0, 10, 1));
	}
}
