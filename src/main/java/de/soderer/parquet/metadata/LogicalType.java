package de.soderer.parquet.metadata;

import java.io.IOException;

import de.soderer.parquet.thrift.ThriftCompactReader;
import de.soderer.parquet.thrift.ThriftCompactWriter;
import de.soderer.parquet.thrift.ThriftType;

/**
 * Logical type of a column (Thrift union "LogicalType").
 *
 * <p>
 * The kind is the field id of the union member. Parameters are only set for the kinds that have them.
 * </p>
 */
public class LogicalType {
	/** UTF-8 string. */
	public static final int STRING = 1;
	/** Map (nested type). */
	public static final int MAP = 2;
	/** List (nested type). */
	public static final int LIST = 3;
	/** Enum, stored as string. */
	public static final int ENUM = 4;
	/** Decimal with precision and scale. */
	public static final int DECIMAL = 5;
	/** Date as days since 1970-01-01. */
	public static final int DATE = 6;
	/** Time of day with unit. */
	public static final int TIME = 7;
	/** Timestamp with unit. */
	public static final int TIMESTAMP = 8;
	/** Integer with bit width and signedness. */
	public static final int INTEGER = 10;
	/** Always null. */
	public static final int UNKNOWN = 11;
	/** JSON, stored as string. */
	public static final int JSON = 12;
	/** BSON, stored as binary. */
	public static final int BSON = 13;
	/** UUID as 16 byte fixed length byte array. */
	public static final int UUID = 14;
	/** Half precision float as 2 byte fixed length byte array. */
	public static final int FLOAT16 = 15;

	/** Time unit milliseconds. */
	public static final int UNIT_MILLIS = 1;
	/** Time unit microseconds. */
	public static final int UNIT_MICROS = 2;
	/** Time unit nanoseconds. */
	public static final int UNIT_NANOS = 3;

	/** Kind of the logical type (field id of the union member). */
	public int kind;
	/** Scale of a DECIMAL. */
	public int scale;
	/** Precision of a DECIMAL. */
	public int precision;
	/** Whether a TIME or TIMESTAMP is adjusted to UTC. */
	public boolean adjustedToUtc;
	/** Unit of a TIME or TIMESTAMP (see UNIT_* constants). */
	public int unit;
	/** Bit width of an INTEGER (8, 16, 32 or 64). */
	public int bitWidth;
	/** Signedness of an INTEGER. */
	public boolean signed;

	/**
	 * Creates an empty logical type.
	 */
	public LogicalType() {
		// Empty
	}

	/**
	 * Creates a logical type without parameters.
	 *
	 * @param kind the kind (e.g. {@link #STRING})
	 * @return the logical type
	 */
	public static LogicalType of(final int kind) {
		final LogicalType logicalType = new LogicalType();
		logicalType.kind = kind;
		return logicalType;
	}

	/**
	 * Creates a DECIMAL logical type.
	 *
	 * @param precision the precision
	 * @param scale the scale
	 * @return the logical type
	 */
	public static LogicalType decimal(final int precision, final int scale) {
		final LogicalType logicalType = of(DECIMAL);
		logicalType.precision = precision;
		logicalType.scale = scale;
		return logicalType;
	}

	/**
	 * Creates a TIMESTAMP logical type.
	 *
	 * @param adjustedToUtc whether the timestamp is adjusted to UTC
	 * @param unit the unit (see UNIT_* constants)
	 * @return the logical type
	 */
	public static LogicalType timestamp(final boolean adjustedToUtc, final int unit) {
		final LogicalType logicalType = of(TIMESTAMP);
		logicalType.adjustedToUtc = adjustedToUtc;
		logicalType.unit = unit;
		return logicalType;
	}

	/**
	 * Creates a TIME logical type.
	 *
	 * @param adjustedToUtc whether the time is adjusted to UTC
	 * @param unit the unit (see UNIT_* constants)
	 * @return the logical type
	 */
	public static LogicalType time(final boolean adjustedToUtc, final int unit) {
		final LogicalType logicalType = of(TIME);
		logicalType.adjustedToUtc = adjustedToUtc;
		logicalType.unit = unit;
		return logicalType;
	}

	/**
	 * Writes this union.
	 *
	 * @param writer the Thrift writer
	 * @throws IOException if the output cannot be written
	 */
	public void write(final ThriftCompactWriter writer) throws IOException {
		writer.writeStructBegin();
		writer.writeFieldBegin(kind, ThriftType.STRUCT);
		writer.writeStructBegin();
		switch (kind) {
			case DECIMAL:
				writer.writeI32Field(1, scale);
				writer.writeI32Field(2, precision);
				break;
			case TIME:
			case TIMESTAMP:
				writer.writeBoolField(1, adjustedToUtc);
				writer.writeFieldBegin(2, ThriftType.STRUCT);
				// Union TimeUnit with an empty struct as member
				writer.writeStructBegin();
				writer.writeFieldBegin(unit, ThriftType.STRUCT);
				writer.writeStructBegin();
				writer.writeStructEnd();
				writer.writeStructEnd();
				break;
			case INTEGER:
				writer.writeI8Field(1, (byte) bitWidth);
				writer.writeBoolField(2, signed);
				break;
			default:
				// Empty struct
				break;
		}
		writer.writeStructEnd();
		writer.writeStructEnd();
	}

	/**
	 * Reads this union.
	 *
	 * @param reader the Thrift reader
	 * @return the read union
	 * @throws IOException if the data is invalid
	 */
	public static LogicalType read(final ThriftCompactReader reader) throws IOException {
		final LogicalType logicalType = new LogicalType();
		reader.readStructBegin();
		while (reader.readFieldBegin()) {
			logicalType.kind = reader.getFieldId();
			if (reader.getFieldType() != ThriftType.STRUCT) {
				reader.skip(reader.getFieldType());
				continue;
			}
			reader.readStructBegin();
			while (reader.readFieldBegin()) {
				switch (logicalType.kind) {
					case DECIMAL:
						if (reader.getFieldId() == 1) {
							logicalType.scale = reader.readI32();
						} else if (reader.getFieldId() == 2) {
							logicalType.precision = reader.readI32();
						} else {
							reader.skip(reader.getFieldType());
						}
						break;
					case TIME:
					case TIMESTAMP:
						if (reader.getFieldId() == 1) {
							logicalType.adjustedToUtc = reader.readBool();
						} else if (reader.getFieldId() == 2 && reader.getFieldType() == ThriftType.STRUCT) {
							logicalType.unit = readUnionMemberId(reader);
						} else {
							reader.skip(reader.getFieldType());
						}
						break;
					case INTEGER:
						if (reader.getFieldId() == 1) {
							logicalType.bitWidth = reader.readI8();
						} else if (reader.getFieldId() == 2) {
							logicalType.signed = reader.readBool();
						} else {
							reader.skip(reader.getFieldType());
						}
						break;
					default:
						reader.skip(reader.getFieldType());
				}
			}
			reader.readStructEnd();
		}
		reader.readStructEnd();
		return logicalType;
	}

	/**
	 * Reads a union of empty structs and returns the field id of its member.
	 */
	private static int readUnionMemberId(final ThriftCompactReader reader) throws IOException {
		int memberId = 0;
		reader.readStructBegin();
		while (reader.readFieldBegin()) {
			memberId = reader.getFieldId();
			reader.skip(reader.getFieldType());
		}
		reader.readStructEnd();
		return memberId;
	}
}
