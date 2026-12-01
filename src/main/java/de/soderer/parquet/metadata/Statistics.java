package de.soderer.parquet.metadata;

import java.io.IOException;

import de.soderer.parquet.thrift.ThriftCompactReader;
import de.soderer.parquet.thrift.ThriftCompactWriter;

/**
 * Statistics of a column chunk or page (Thrift struct "Statistics").
 *
 * <p>
 * Minimum and maximum are PLAIN encoded values (byte arrays without length prefix). Only the fields minValue and
 * maxValue are written, as the deprecated fields min and max use an undefined sort order for many types.
 * </p>
 */
public class Statistics {
	/** Deprecated maximum value with undefined sort order (field 1), or null. */
	public byte[] max;
	/** Deprecated minimum value with undefined sort order (field 2), or null. */
	public byte[] min;
	/** Number of null values (field 3), or null if unknown. */
	public Long nullCount;
	/** Number of distinct values (field 4), or null if unknown. */
	public Long distinctCount;
	/** Maximum value in the sort order of the column type (field 5), or null. */
	public byte[] maxValue;
	/** Minimum value in the sort order of the column type (field 6), or null. */
	public byte[] minValue;

	/**
	 * Creates an empty struct.
	 */
	public Statistics() {
		// Empty
	}

	/**
	 * Writes this struct.
	 *
	 * @param writer the Thrift writer
	 * @throws IOException if the output cannot be written
	 */
	public void write(final ThriftCompactWriter writer) throws IOException {
		writer.writeStructBegin();
		if (max != null) {
			writer.writeBinaryField(1, max);
		}
		if (min != null) {
			writer.writeBinaryField(2, min);
		}
		if (nullCount != null) {
			writer.writeI64Field(3, nullCount);
		}
		if (distinctCount != null) {
			writer.writeI64Field(4, distinctCount);
		}
		if (maxValue != null) {
			writer.writeBinaryField(5, maxValue);
		}
		if (minValue != null) {
			writer.writeBinaryField(6, minValue);
		}
		writer.writeStructEnd();
	}

	/**
	 * Reads this struct.
	 *
	 * @param reader the Thrift reader
	 * @return the read struct
	 * @throws IOException if the data is invalid
	 */
	public static Statistics read(final ThriftCompactReader reader) throws IOException {
		final Statistics statistics = new Statistics();
		reader.readStructBegin();
		while (reader.readFieldBegin()) {
			switch (reader.getFieldId()) {
				case 1:
					statistics.max = reader.readBinary();
					break;
				case 2:
					statistics.min = reader.readBinary();
					break;
				case 3:
					statistics.nullCount = reader.readI64();
					break;
				case 4:
					statistics.distinctCount = reader.readI64();
					break;
				case 5:
					statistics.maxValue = reader.readBinary();
					break;
				case 6:
					statistics.minValue = reader.readBinary();
					break;
				default:
					reader.skip(reader.getFieldType());
			}
		}
		reader.readStructEnd();
		return statistics;
	}
}
