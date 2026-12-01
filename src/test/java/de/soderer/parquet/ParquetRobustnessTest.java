package de.soderer.parquet;

import java.io.IOException;
import java.util.Random;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Reads randomly damaged files: the reader must report damaged data with a ParquetDataException or IOException,
 * never with another exception, an endless loop or a huge allocation.
 */
@SuppressWarnings("static-method")
public class ParquetRobustnessTest {
	private static final String[] FILES = {
			"variant_v1_dict_snappy.parquet",
			"variant_v1_plain_gzip.parquet",
			"variant_v2_dict_zstd.parquet",
			"variant_v2_plain_lz4.parquet",
			"variant_v2_delta_none.parquet",
			"variant_int96_legacy.parquet",
			"pyarrow_v2_delta_gzip.parquet"
	};

	@Test
	public void testDamagedData() throws Exception {
		final Random random = new Random(4711);
		for (final String fileName : FILES) {
			final byte[] original = ParquetVariantsTest.readResource(fileName);
			for (int round = 0; round < 60; round++) {
				final byte[] damaged = original.clone();
				final int mutations = 1 + random.nextInt(6);
				for (int i = 0; i < mutations; i++) {
					damaged[random.nextInt(damaged.length)] = (byte) random.nextInt(256);
				}
				readCompletely(damaged);
			}
		}
	}

	@Test
	public void testDamagedFooter() throws Exception {
		final Random random = new Random(815);
		for (final String fileName : FILES) {
			final byte[] original = ParquetVariantsTest.readResource(fileName);
			for (int round = 0; round < 60; round++) {
				final byte[] damaged = original.clone();
				final int mutations = 1 + random.nextInt(4);
				for (int i = 0; i < mutations; i++) {
					damaged[damaged.length - 9 - random.nextInt(Math.min(2000, damaged.length - 9))] = (byte) random.nextInt(256);
				}
				readCompletely(damaged);
			}
		}
	}

	private static void readCompletely(final byte[] data) {
		try (ParquetReader reader = new ParquetReader(data)) {
			reader.readAll();
		} catch (final ParquetDataException | IOException e) {
			// Expected for damaged data
			Assertions.assertNotNull(e.getMessage());
		}
	}
}
