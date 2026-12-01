package de.soderer.parquet.compression;

/**
 * XXH64 hash (seed 0), used for the content checksum of Zstandard frames.
 */
final class XxHash64 {
	private static final long PRIME1 = 0x9E3779B185EBCA87L;
	private static final long PRIME2 = 0xC2B2AE3D27D4EB4FL;
	private static final long PRIME3 = 0x165667B19E3779F9L;
	private static final long PRIME4 = 0x85EBCA77C2B2AE63L;
	private static final long PRIME5 = 0x27D4EB2F165667C5L;

	private XxHash64() {
		// Static methods only
	}

	static long hash(final byte[] data, final int offset, final int length) {
		final int end = offset + length;
		int position = offset;
		long hash;
		if (length >= 32) {
			long v1 = PRIME1 + PRIME2;
			long v2 = PRIME2;
			long v3 = 0;
			long v4 = -PRIME1;
			final int limit = end - 32;
			while (position <= limit) {
				v1 = round(v1, readLong(data, position));
				v2 = round(v2, readLong(data, position + 8));
				v3 = round(v3, readLong(data, position + 16));
				v4 = round(v4, readLong(data, position + 24));
				position += 32;
			}
			hash = Long.rotateLeft(v1, 1) + Long.rotateLeft(v2, 7) + Long.rotateLeft(v3, 12) + Long.rotateLeft(v4, 18);
			hash = mergeRound(hash, v1);
			hash = mergeRound(hash, v2);
			hash = mergeRound(hash, v3);
			hash = mergeRound(hash, v4);
		} else {
			hash = PRIME5;
		}

		hash += length;
		while (position + 8 <= end) {
			hash ^= round(0, readLong(data, position));
			hash = Long.rotateLeft(hash, 27) * PRIME1 + PRIME4;
			position += 8;
		}
		if (position + 4 <= end) {
			hash ^= (readInt(data, position) & 0xFFFFFFFFL) * PRIME1;
			hash = Long.rotateLeft(hash, 23) * PRIME2 + PRIME3;
			position += 4;
		}
		while (position < end) {
			hash ^= (data[position] & 0xFF) * PRIME5;
			hash = Long.rotateLeft(hash, 11) * PRIME1;
			position++;
		}

		hash ^= hash >>> 33;
		hash *= PRIME2;
		hash ^= hash >>> 29;
		hash *= PRIME3;
		hash ^= hash >>> 32;
		return hash;
	}

	private static long round(final long accumulator, final long input) {
		return Long.rotateLeft(accumulator + input * PRIME2, 31) * PRIME1;
	}

	private static long mergeRound(final long accumulator, final long value) {
		return (accumulator ^ round(0, value)) * PRIME1 + PRIME4;
	}

	private static long readLong(final byte[] data, final int position) {
		long value = 0;
		for (int i = 0; i < 8; i++) {
			value |= (data[position + i] & 0xFFL) << (8 * i);
		}
		return value;
	}

	private static int readInt(final byte[] data, final int position) {
		return (data[position] & 0xFF) | (data[position + 1] & 0xFF) << 8 | (data[position + 2] & 0xFF) << 16 | (data[position + 3] & 0xFF) << 24;
	}
}
