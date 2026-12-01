package de.soderer.parquet;

import de.soderer.parquet.metadata.PhysicalType;
import de.soderer.parquet.metadata.Statistics;

/**
 * Collects minimum, maximum and null count of a column chunk in the sort order defined by the column type.
 */
final class ColumnStatistics {
	/** Byte array minimums and maximums longer than this are not stored, to keep the footer small. */
	static final int MAX_BINARY_STATISTICS_LENGTH = 1024;

	private final ParquetType type;
	private long nullCount = 0;
	private boolean hasMinMax = false;
	private boolean binaryTooLong = false;

	private long minLong;
	private long maxLong;
	private double minDouble;
	private double maxDouble;
	private byte[] minBytes;
	private byte[] maxBytes;

	ColumnStatistics(final ParquetType type) {
		this.type = type;
	}

	void addNull() {
		nullCount++;
	}

	/**
	 * Adds a non-null value in internal representation (see {@link ValueConverter}).
	 */
	void addValue(final Object value) {
		switch (type.getPhysicalType()) {
			case PhysicalType.BOOLEAN:
				addLong(((Boolean) value) ? 1 : 0);
				break;
			case PhysicalType.INT32:
				addLong((Integer) value);
				break;
			case PhysicalType.INT64:
				addLong((Long) value);
				break;
			case PhysicalType.FLOAT:
				addDouble((Float) value);
				break;
			case PhysicalType.DOUBLE:
				addDouble((Double) value);
				break;
			default:
				addBytes((byte[]) value);
				break;
		}
	}

	private void addLong(final long value) {
		if (!hasMinMax) {
			minLong = value;
			maxLong = value;
			hasMinMax = true;
		} else {
			minLong = Math.min(minLong, value);
			maxLong = Math.max(maxLong, value);
		}
	}

	private void addDouble(final double value) {
		if (Double.isNaN(value)) {
			// NaN is not part of the statistics
			return;
		} else if (!hasMinMax) {
			minDouble = value;
			maxDouble = value;
			hasMinMax = true;
		} else {
			minDouble = Math.min(minDouble, value);
			maxDouble = Math.max(maxDouble, value);
		}
	}

	private void addBytes(final byte[] value) {
		if (binaryTooLong) {
			return;
		} else if (value.length > MAX_BINARY_STATISTICS_LENGTH) {
			binaryTooLong = true;
			minBytes = null;
			maxBytes = null;
			hasMinMax = false;
		} else if (!hasMinMax) {
			minBytes = value;
			maxBytes = value;
			hasMinMax = true;
		} else {
			if (compareBytes(value, minBytes) < 0) {
				minBytes = value;
			}
			if (compareBytes(value, maxBytes) > 0) {
				maxBytes = value;
			}
		}
	}

	/**
	 * Compares byte arrays: decimals as signed big endian numbers, all other types unsigned lexicographically.
	 */
	private int compareBytes(final byte[] value1, final byte[] value2) {
		if (type.getKind() == ParquetType.Kind.DECIMAL) {
			// Fixed length, so the sign byte decides first, then unsigned comparison of the rest
			final int signComparison = Byte.compare(value1[0], value2[0]);
			if (signComparison != 0) {
				return signComparison;
			}
			for (int i = 1; i < value1.length; i++) {
				final int comparison = Integer.compare(value1[i] & 0xFF, value2[i] & 0xFF);
				if (comparison != 0) {
					return comparison;
				}
			}
			return 0;
		} else {
			final int commonLength = Math.min(value1.length, value2.length);
			for (int i = 0; i < commonLength; i++) {
				final int comparison = Integer.compare(value1[i] & 0xFF, value2[i] & 0xFF);
				if (comparison != 0) {
					return comparison;
				}
			}
			return Integer.compare(value1.length, value2.length);
		}
	}

	/**
	 * Creates the statistics for the metadata, with PLAIN encoded minimum and maximum.
	 */
	Statistics toStatistics() {
		final Statistics statistics = new Statistics();
		statistics.nullCount = nullCount;
		if (hasMinMax) {
			switch (type.getPhysicalType()) {
				case PhysicalType.BOOLEAN:
					statistics.minValue = new byte[] { (byte) minLong };
					statistics.maxValue = new byte[] { (byte) maxLong };
					break;
				case PhysicalType.INT32:
					statistics.minValue = PlainEncoding.int32ToBytes((int) minLong);
					statistics.maxValue = PlainEncoding.int32ToBytes((int) maxLong);
					break;
				case PhysicalType.INT64:
					statistics.minValue = PlainEncoding.int64ToBytes(minLong);
					statistics.maxValue = PlainEncoding.int64ToBytes(maxLong);
					break;
				case PhysicalType.FLOAT:
					// A zero minimum is written as -0.0 and a zero maximum as +0.0 (Parquet specification)
					statistics.minValue = PlainEncoding.int32ToBytes(Float.floatToIntBits(minDouble == 0 ? -0.0f : (float) minDouble));
					statistics.maxValue = PlainEncoding.int32ToBytes(Float.floatToIntBits(maxDouble == 0 ? 0.0f : (float) maxDouble));
					break;
				case PhysicalType.DOUBLE:
					statistics.minValue = PlainEncoding.int64ToBytes(Double.doubleToLongBits(minDouble == 0 ? -0.0d : minDouble));
					statistics.maxValue = PlainEncoding.int64ToBytes(Double.doubleToLongBits(maxDouble == 0 ? 0.0d : maxDouble));
					break;
				default:
					statistics.minValue = minBytes;
					statistics.maxValue = maxBytes;
					break;
			}
		}
		return statistics;
	}
}
