package de.soderer.parquet;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Flat schema of a Parquet file: an ordered list of columns with unique names.
 */
public class ParquetSchema {
	private final List<ParquetColumn> columns = new ArrayList<>();

	/**
	 * Creates an empty schema.
	 */
	public ParquetSchema() {
		// Empty
	}

	/**
	 * Adds a column.
	 *
	 * @param column the column, its name must not be used by another column yet
	 */
	public void addColumn(final ParquetColumn column) {
		if (column == null) {
			throw new IllegalArgumentException("Column must not be null");
		} else if (getColumn(column.getName()) != null) {
			throw new IllegalArgumentException("Duplicate column name: " + column.getName());
		}
		columns.add(column);
	}

	/**
	 * Adds a column.
	 *
	 * @param column the column, its name must not be used by another column yet
	 * @return this schema
	 */
	public ParquetSchema withColumn(final ParquetColumn column) {
		addColumn(column);
		return this;
	}

	/**
	 * Adds a nullable column.
	 *
	 * @param name the column name
	 * @param type the column type
	 * @return this schema
	 */
	public ParquetSchema withColumn(final String name, final ParquetType type) {
		addColumn(new ParquetColumn(name, type, true));
		return this;
	}

	/**
	 * Adds a column.
	 *
	 * @param name the column name
	 * @param type the column type
	 * @param nullable true if the column may contain null values
	 * @return this schema
	 */
	public ParquetSchema withColumn(final String name, final ParquetType type, final boolean nullable) {
		addColumn(new ParquetColumn(name, type, nullable));
		return this;
	}

	/**
	 * Returns the columns.
	 *
	 * @return the columns in schema order (unmodifiable)
	 */
	public List<ParquetColumn> getColumns() {
		return Collections.unmodifiableList(columns);
	}

	/**
	 * Returns a column by its name (case sensitive).
	 *
	 * @param name the column name
	 * @return the column, or null if not found
	 */
	public ParquetColumn getColumn(final String name) {
		for (final ParquetColumn column : columns) {
			if (column.getName().equals(name)) {
				return column;
			}
		}
		return null;
	}

	/**
	 * Returns the column names.
	 *
	 * @return the column names in schema order
	 */
	public List<String> getColumnNames() {
		final List<String> names = new ArrayList<>();
		for (final ParquetColumn column : columns) {
			names.add(column.getName());
		}
		return names;
	}

	/**
	 * Returns the number of columns.
	 *
	 * @return the number of columns
	 */
	public int size() {
		return columns.size();
	}

	@Override
	public String toString() {
		return columns.toString();
	}
}
