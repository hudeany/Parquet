package de.soderer.parquet;

/**
 * Column of a flat Parquet schema.
 */
public class ParquetColumn {
	private final String name;
	private final ParquetType type;
	private final boolean nullable;

	/**
	 * Creates a column.
	 *
	 * @param name the column name (not empty)
	 * @param type the column type
	 * @param nullable true if the column may contain null values (OPTIONAL), false for REQUIRED
	 */
	public ParquetColumn(final String name, final ParquetType type, final boolean nullable) {
		if (name == null || name.isEmpty()) {
			throw new IllegalArgumentException("Column name must not be empty");
		} else if (type == null) {
			throw new IllegalArgumentException("Column type must not be null (column: " + name + ")");
		}
		this.name = name;
		this.type = type;
		this.nullable = nullable;
	}

	/**
	 * Returns the column name.
	 *
	 * @return the column name
	 */
	public String getName() {
		return name;
	}

	/**
	 * Returns the column type.
	 *
	 * @return the column type
	 */
	public ParquetType getType() {
		return type;
	}

	/**
	 * Returns whether the column may contain null values.
	 *
	 * @return true for OPTIONAL columns, false for REQUIRED columns
	 */
	public boolean isNullable() {
		return nullable;
	}

	@Override
	public String toString() {
		return name + " " + type + (nullable ? "" : " NOT NULL");
	}
}
