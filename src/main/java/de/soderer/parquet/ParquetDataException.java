package de.soderer.parquet;

/**
 * Exception for invalid or unsupported Parquet data, e.g. a value that does not fit into its column type.
 */
public class ParquetDataException extends Exception {
	private static final long serialVersionUID = -2753615497268375318L;

	/** Name of the affected column, or null. */
	private final String columnName;
	/** 1-based number of the affected row, or -1 if unknown. */
	private final long rowNumber;

	/**
	 * Creates the exception.
	 *
	 * @param message the error message
	 * @param columnName the name of the affected column, or null
	 * @param rowNumber the 1-based number of the affected row, or -1 if unknown
	 */
	public ParquetDataException(final String message, final String columnName, final long rowNumber) {
		super(message);
		this.columnName = columnName;
		this.rowNumber = rowNumber;
	}

	/**
	 * Creates the exception.
	 *
	 * @param message the error message
	 * @param columnName the name of the affected column, or null
	 * @param rowNumber the 1-based number of the affected row, or -1 if unknown
	 * @param cause the cause
	 */
	public ParquetDataException(final String message, final String columnName, final long rowNumber, final Throwable cause) {
		super(message, cause);
		this.columnName = columnName;
		this.rowNumber = rowNumber;
	}

	/**
	 * Returns the name of the affected column.
	 *
	 * @return the column name, or null
	 */
	public String getColumnName() {
		return columnName;
	}

	/**
	 * Returns the number of the affected row.
	 *
	 * @return the 1-based row number, or -1 if unknown
	 */
	public long getRowNumber() {
		return rowNumber;
	}
}
