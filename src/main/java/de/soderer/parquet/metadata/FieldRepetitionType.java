package de.soderer.parquet.metadata;

/**
 * Repetition of a schema element (Thrift enum "FieldRepetitionType").
 *
 * <p>
 * Values are kept as int, so unknown values of newer writers can be read and reported instead of failing on the metadata.
 * </p>
 */
public final class FieldRepetitionType {
	/** Exactly one value. */
	public static final int REQUIRED = 0;
	/** Zero or one value (nullable). */
	public static final int OPTIONAL = 1;
	/** Zero or more values. */
	public static final int REPEATED = 2;

	private FieldRepetitionType() {
		// Constants only
	}

	/**
	 * Returns the name of a value.
	 *
	 * @param value the value
	 * @return the name, or "UNKNOWN(value)" for unknown values
	 */
	public static String getName(final int value) {
		switch (value) {
			case REQUIRED:
				return "REQUIRED";
			case OPTIONAL:
				return "OPTIONAL";
			case REPEATED:
				return "REPEATED";
			default:
				return "UNKNOWN(" + value + ")";
		}
	}
}
