package de.soderer.parquet;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Settings for writing Parquet files.
 *
 * <p>
 * Each setting has a bean-style setter (setX) and a chainable variant (withX).
 * </p>
 */
public class ParquetFormat {
	/** Default maximum uncompressed size of a row group: 128 MB. */
	public static final long DEFAULT_ROW_GROUP_SIZE = 128L * 1024 * 1024;
	/** Maximum allowed row group size: 1 GB, as a row group is buffered in memory. */
	public static final long MAX_ROW_GROUP_SIZE = 1024L * 1024 * 1024;
	/** Default maximum uncompressed size of a data page: 1 MB. */
	public static final int DEFAULT_PAGE_SIZE = 1024 * 1024;
	/** Default maximum size of a dictionary page: 1 MB. */
	public static final int DEFAULT_DICTIONARY_PAGE_SIZE = 1024 * 1024;

	private ParquetCompression compression = ParquetCompression.SNAPPY;
	private long rowGroupSize = DEFAULT_ROW_GROUP_SIZE;
	private int pageSize = DEFAULT_PAGE_SIZE;
	private boolean dictionaryEncoding = true;
	private int dictionaryPageSize = DEFAULT_DICTIONARY_PAGE_SIZE;
	private String createdBy = ParquetWriter.DEFAULT_CREATED_BY;
	private final Map<String, String> keyValueMetadata = new LinkedHashMap<>();

	/**
	 * Creates the default settings.
	 */
	public ParquetFormat() {
		// Empty
	}

	/**
	 * Returns the compression of the data pages.
	 *
	 * @return the compression
	 */
	public ParquetCompression getCompression() {
		return compression;
	}

	/**
	 * Sets the compression of the data pages (default: SNAPPY).
	 *
	 * @param compression the compression
	 */
	public void setCompression(final ParquetCompression compression) {
		if (compression == null) {
			throw new IllegalArgumentException("Compression must not be null");
		}
		this.compression = compression;
	}

	/**
	 * Sets the compression of the data pages (default: SNAPPY).
	 *
	 * @param newCompression the compression
	 * @return this format
	 */
	public ParquetFormat withCompression(final ParquetCompression newCompression) {
		setCompression(newCompression);
		return this;
	}

	/**
	 * Returns the maximum uncompressed size of a row group.
	 *
	 * @return the size in bytes
	 */
	public long getRowGroupSize() {
		return rowGroupSize;
	}

	/**
	 * Sets the maximum uncompressed size of a row group, which is held in memory while writing (default: 128 MB).
	 *
	 * @param rowGroupSize the size in bytes (1 to {@link #MAX_ROW_GROUP_SIZE})
	 */
	public void setRowGroupSize(final long rowGroupSize) {
		if (rowGroupSize < 1 || rowGroupSize > MAX_ROW_GROUP_SIZE) {
			throw new IllegalArgumentException("Invalid row group size: " + rowGroupSize);
		}
		this.rowGroupSize = rowGroupSize;
	}

	/**
	 * Sets the maximum uncompressed size of a row group, which is held in memory while writing (default: 128 MB).
	 *
	 * @param newRowGroupSize the size in bytes (1 to {@link #MAX_ROW_GROUP_SIZE})
	 * @return this format
	 */
	public ParquetFormat withRowGroupSize(final long newRowGroupSize) {
		setRowGroupSize(newRowGroupSize);
		return this;
	}

	/**
	 * Returns the maximum uncompressed size of a data page.
	 *
	 * @return the size in bytes
	 */
	public int getPageSize() {
		return pageSize;
	}

	/**
	 * Sets the maximum uncompressed size of a data page (default: 1 MB). A page contains at least one value.
	 *
	 * @param pageSize the size in bytes (at least 1)
	 */
	public void setPageSize(final int pageSize) {
		if (pageSize < 1) {
			throw new IllegalArgumentException("Invalid page size: " + pageSize);
		}
		this.pageSize = pageSize;
	}

	/**
	 * Sets the maximum uncompressed size of a data page (default: 1 MB). A page contains at least one value.
	 *
	 * @param newPageSize the size in bytes (at least 1)
	 * @return this format
	 */
	public ParquetFormat withPageSize(final int newPageSize) {
		setPageSize(newPageSize);
		return this;
	}

	/**
	 * Returns whether values are dictionary encoded.
	 *
	 * @return true if dictionary encoding is used
	 */
	public boolean isDictionaryEncoding() {
		return dictionaryEncoding;
	}

	/**
	 * Sets whether values are dictionary encoded (default: true). Each column chunk gets a dictionary of its distinct
	 * values and the data pages only contain their indices, which makes files with repeated values much smaller. When
	 * the dictionary exceeds its size limit (see {@link #setDictionaryPageSize(int)}), the remaining values of the
	 * column chunk are PLAIN encoded. Booleans are never dictionary encoded.
	 *
	 * @param dictionaryEncoding true to use dictionary encoding
	 */
	public void setDictionaryEncoding(final boolean dictionaryEncoding) {
		this.dictionaryEncoding = dictionaryEncoding;
	}

	/**
	 * Sets whether values are dictionary encoded (default: true).
	 *
	 * @param newDictionaryEncoding true to use dictionary encoding
	 * @return this format
	 */
	public ParquetFormat withDictionaryEncoding(final boolean newDictionaryEncoding) {
		setDictionaryEncoding(newDictionaryEncoding);
		return this;
	}

	/**
	 * Returns the maximum uncompressed size of a dictionary page.
	 *
	 * @return the size in bytes
	 */
	public int getDictionaryPageSize() {
		return dictionaryPageSize;
	}

	/**
	 * Sets the maximum uncompressed size of a dictionary page (default: 1 MB).
	 *
	 * @param dictionaryPageSize the size in bytes (at least 1)
	 */
	public void setDictionaryPageSize(final int dictionaryPageSize) {
		if (dictionaryPageSize < 1) {
			throw new IllegalArgumentException("Invalid dictionary page size: " + dictionaryPageSize);
		}
		this.dictionaryPageSize = dictionaryPageSize;
	}

	/**
	 * Sets the maximum uncompressed size of a dictionary page (default: 1 MB).
	 *
	 * @param newDictionaryPageSize the size in bytes (at least 1)
	 * @return this format
	 */
	public ParquetFormat withDictionaryPageSize(final int newDictionaryPageSize) {
		setDictionaryPageSize(newDictionaryPageSize);
		return this;
	}

	/**
	 * Returns the value of the created_by field in the file metadata.
	 *
	 * @return the created_by value
	 */
	public String getCreatedBy() {
		return createdBy;
	}

	/**
	 * Sets the value of the created_by field in the file metadata (default: library name and version).
	 *
	 * @param createdBy the created_by value, or null to omit it
	 */
	public void setCreatedBy(final String createdBy) {
		this.createdBy = createdBy;
	}

	/**
	 * Sets the value of the created_by field in the file metadata (default: library name and version).
	 *
	 * @param newCreatedBy the created_by value, or null to omit it
	 * @return this format
	 */
	public ParquetFormat withCreatedBy(final String newCreatedBy) {
		setCreatedBy(newCreatedBy);
		return this;
	}

	/**
	 * Returns the additional key/value pairs of the file metadata.
	 *
	 * @return the key/value pairs in insertion order (modifiable)
	 */
	public Map<String, String> getKeyValueMetadata() {
		return keyValueMetadata;
	}

	/**
	 * Adds a key/value pair to the file metadata.
	 *
	 * @param key the key
	 * @param value the value, or null
	 */
	public void setKeyValueMetadata(final String key, final String value) {
		if (key == null) {
			throw new IllegalArgumentException("Key must not be null");
		}
		keyValueMetadata.put(key, value);
	}

	/**
	 * Adds a key/value pair to the file metadata.
	 *
	 * @param key the key
	 * @param value the value, or null
	 * @return this format
	 */
	public ParquetFormat withKeyValueMetadata(final String key, final String value) {
		setKeyValueMetadata(key, value);
		return this;
	}
}
