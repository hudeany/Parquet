package de.soderer.parquet.metadata;

/**
 * Types of Parquet pages (Thrift enum "PageType").
 *
 * <p>
 * Values are kept as int, so unknown values of newer writers can be read and reported instead of failing on the metadata.
 * </p>
 */
public final class PageType {
	/** Data page of format version 1. */
	public static final int DATA_PAGE = 0;
	/** Index page (unused). */
	public static final int INDEX_PAGE = 1;
	/** Dictionary page. */
	public static final int DICTIONARY_PAGE = 2;
	/** Data page of format version 2. */
	public static final int DATA_PAGE_V2 = 3;

	private PageType() {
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
			case DATA_PAGE:
				return "DATA_PAGE";
			case INDEX_PAGE:
				return "INDEX_PAGE";
			case DICTIONARY_PAGE:
				return "DICTIONARY_PAGE";
			case DATA_PAGE_V2:
				return "DATA_PAGE_V2";
			default:
				return "UNKNOWN(" + value + ")";
		}
	}
}
