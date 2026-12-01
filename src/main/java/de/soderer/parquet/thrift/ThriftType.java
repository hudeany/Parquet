package de.soderer.parquet.thrift;

/**
 * Type ids of the Thrift Compact Protocol.
 */
public final class ThriftType {
	/** End of a struct. */
	public static final int STOP = 0;
	/** Boolean field with value true (value is part of the field header). */
	public static final int BOOLEAN_TRUE = 1;
	/** Boolean field with value false (value is part of the field header). */
	public static final int BOOLEAN_FALSE = 2;
	/** Single byte (i8). */
	public static final int BYTE = 3;
	/** 16 bit integer, zigzag varint encoded. */
	public static final int I16 = 4;
	/** 32 bit integer, zigzag varint encoded. */
	public static final int I32 = 5;
	/** 64 bit integer, zigzag varint encoded. */
	public static final int I64 = 6;
	/** Double, 8 bytes little endian. */
	public static final int DOUBLE = 7;
	/** Binary or string, varint length followed by the bytes. */
	public static final int BINARY = 8;
	/** List. */
	public static final int LIST = 9;
	/** Set. */
	public static final int SET = 10;
	/** Map. */
	public static final int MAP = 11;
	/** Struct (or union). */
	public static final int STRUCT = 12;

	private ThriftType() {
		// Constants only
	}
}
