package de.soderer.parquet;

import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import de.soderer.parquet.metadata.ColumnChunk;
import de.soderer.parquet.metadata.FieldRepetitionType;
import de.soderer.parquet.metadata.FileMetaData;
import de.soderer.parquet.metadata.KeyValue;
import de.soderer.parquet.metadata.RowGroup;
import de.soderer.parquet.metadata.SchemaElement;
import de.soderer.parquet.thrift.ThriftCompactWriter;

/**
 * Writer for Parquet files with a flat schema.
 *
 * <p>
 * Rows are buffered per row group in memory (see {@link ParquetFormat#setRowGroupSize(long)}) and written as column
 * chunks when the row group is full. The file metadata is written on {@link #close()}, so a file is only valid after
 * the writer was closed.
 * </p>
 *
 * <pre>
 * try (ParquetWriter writer = new ParquetWriter(new FileOutputStream("data.parquet"), schema)) {
 * 	writer.writeValues(1L, "Alice");
 * }
 * </pre>
 */
public class ParquetWriter implements Closeable {
	/** Version of this library, written into the created_by field. */
	public static final String VERSION = "1.0.0";
	/** Default value of the created_by field in the file metadata. */
	public static final String DEFAULT_CREATED_BY = "soderer-parquet version " + VERSION;

	private static final byte[] MAGIC = "PAR1".getBytes(StandardCharsets.US_ASCII);

	private final ParquetSchema schema;
	private final ParquetFormat parquetFormat;
	private final PositionOutputStream outputStream;
	private final List<ParquetColumn> writeColumns = new ArrayList<>();
	private final List<ColumnChunkWriter> columnWriters = new ArrayList<>();
	private final List<RowGroup> rowGroups = new ArrayList<>();

	private long writtenRows = 0;
	private long rowGroupRows = 0;
	private boolean closed = false;

	/**
	 * Creates the writer with the default format (Snappy compression).
	 *
	 * @param outputStream the stream to write to, closed by {@link #close()}
	 * @param schema the schema, must contain at least one column
	 * @throws IOException if the output cannot be written
	 */
	public ParquetWriter(final OutputStream outputStream, final ParquetSchema schema) throws IOException {
		this(outputStream, schema, new ParquetFormat());
	}

	/**
	 * Creates the writer.
	 *
	 * @param outputStream the stream to write to, closed by {@link #close()}
	 * @param schema the schema, must contain at least one column
	 * @param parquetFormat the format settings (later changes of the settings are ignored)
	 * @throws IOException if the output cannot be written
	 */
	public ParquetWriter(final OutputStream outputStream, final ParquetSchema schema, final ParquetFormat parquetFormat) throws IOException {
		if (outputStream == null) {
			throw new IllegalArgumentException("OutputStream must not be null");
		} else if (schema == null || schema.size() == 0) {
			throw new IllegalArgumentException("Schema must contain at least one column");
		} else if (parquetFormat == null) {
			throw new IllegalArgumentException("ParquetFormat must not be null");
		}

		this.schema = schema;
		this.parquetFormat = copyFormat(parquetFormat);
		this.outputStream = new PositionOutputStream(new BufferedOutputStream(outputStream, 64 * 1024));
		for (final ParquetColumn column : schema.getColumns()) {
			// Types read from files of other writers may use other physical types, they are written with the standard one
			final ParquetColumn writeColumn = new ParquetColumn(column.getName(), column.getType().toWritableType(), column.isNullable());
			writeColumns.add(writeColumn);
			columnWriters.add(new ColumnChunkWriter(writeColumn, this.parquetFormat));
		}

		this.outputStream.write(MAGIC);
	}

	private static ParquetFormat copyFormat(final ParquetFormat parquetFormat) {
		final ParquetFormat copy = new ParquetFormat()
				.withCompression(parquetFormat.getCompression())
				.withRowGroupSize(parquetFormat.getRowGroupSize())
				.withPageSize(parquetFormat.getPageSize())
				.withDictionaryEncoding(parquetFormat.isDictionaryEncoding())
				.withDictionaryPageSize(parquetFormat.getDictionaryPageSize())
				.withCreatedBy(parquetFormat.getCreatedBy());
		copy.getKeyValueMetadata().putAll(parquetFormat.getKeyValueMetadata());
		return copy;
	}

	/**
	 * Returns the schema of the written file.
	 *
	 * @return the schema
	 */
	public ParquetSchema getSchema() {
		return schema;
	}

	/**
	 * Writes a row. The values are given in schema order.
	 *
	 * @param values the values, one per column, null for null values
	 * @return this writer
	 * @throws ParquetDataException if a value does not fit into its column (the row is not written then)
	 * @throws IOException if the output cannot be written
	 */
	public ParquetWriter writeValues(final Object... values) throws ParquetDataException, IOException {
		if (values == null) {
			throw new ParquetDataException("Values must not be null", null, writtenRows + 1);
		}
		return writeValues(java.util.Arrays.asList(values));
	}

	/**
	 * Writes a row. The values are given in schema order.
	 *
	 * @param values the values, one per column, null for null values
	 * @return this writer
	 * @throws ParquetDataException if a value does not fit into its column (the row is not written then)
	 * @throws IOException if the output cannot be written
	 */
	public ParquetWriter writeValues(final List<? extends Object> values) throws ParquetDataException, IOException {
		checkNotClosed();
		if (values == null || values.size() != schema.size()) {
			throw new ParquetDataException("Invalid number of values (expected: " + schema.size() + " actually: " + (values == null ? 0 : values.size()) + ")", null, writtenRows + 1);
		}

		// Convert all values first, so an invalid value does not leave a partially written row
		final Object[] convertedValues = new Object[values.size()];
		for (int i = 0; i < convertedValues.length; i++) {
			convertedValues[i] = convertValue(writeColumns.get(i), values.get(i));
		}
		appendRow(convertedValues);
		return this;
	}

	/**
	 * Writes a row. The values are given by column name, missing columns are written as null.
	 *
	 * @param values the values by column name
	 * @return this writer
	 * @throws ParquetDataException if a value does not fit into its column, or a name is not part of the schema (the row is not written then)
	 * @throws IOException if the output cannot be written
	 */
	public ParquetWriter writeValues(final Map<String, ? extends Object> values) throws ParquetDataException, IOException {
		checkNotClosed();
		if (values == null) {
			throw new ParquetDataException("Values must not be null", null, writtenRows + 1);
		}
		for (final String name : values.keySet()) {
			if (schema.getColumn(name) == null) {
				throw new ParquetDataException("Unknown column: " + name, name, writtenRows + 1);
			}
		}

		final Object[] convertedValues = new Object[schema.size()];
		for (int i = 0; i < convertedValues.length; i++) {
			final ParquetColumn column = writeColumns.get(i);
			convertedValues[i] = convertValue(column, values.get(column.getName()));
		}
		appendRow(convertedValues);
		return this;
	}

	/**
	 * Writes several rows. The values of each row are given in schema order.
	 *
	 * @param rows the rows
	 * @return this writer
	 * @throws ParquetDataException if a value does not fit into its column (this row and all following rows are not written then)
	 * @throws IOException if the output cannot be written
	 */
	public ParquetWriter writeAll(final List<? extends List<? extends Object>> rows) throws ParquetDataException, IOException {
		for (final List<? extends Object> row : rows) {
			writeValues(row);
		}
		return this;
	}

	private Object convertValue(final ParquetColumn column, final Object value) throws ParquetDataException {
		if (value == null) {
			if (!column.isNullable()) {
				throw new ParquetDataException("Null value in not nullable column '" + column.getName() + "'", column.getName(), writtenRows + 1);
			}
			return null;
		}

		try {
			return ValueConverter.convert(column.getType(), value);
		} catch (final RuntimeException e) {
			throw new ParquetDataException("Invalid value in column '" + column.getName() + "' of type " + column.getType() + " in row " + (writtenRows + 1) + ": " + e.getMessage(), column.getName(), writtenRows + 1, e);
		}
	}

	private void appendRow(final Object[] convertedValues) throws IOException {
		long bufferedSize = 0;
		for (int i = 0; i < convertedValues.length; i++) {
			final ColumnChunkWriter columnWriter = columnWriters.get(i);
			columnWriter.addValue(convertedValues[i]);
			bufferedSize += columnWriter.getBufferedSize();
		}
		writtenRows++;
		rowGroupRows++;

		// Page headers use int value counts, so a row group is also limited in its number of rows
		if (bufferedSize >= parquetFormat.getRowGroupSize() || rowGroupRows >= Integer.MAX_VALUE) {
			flushRowGroup();
		}
	}

	/**
	 * Writes the buffered rows as a row group.
	 */
	private void flushRowGroup() throws IOException {
		if (rowGroupRows == 0) {
			return;
		}

		final RowGroup rowGroup = new RowGroup();
		rowGroup.numRows = rowGroupRows;
		rowGroup.fileOffset = outputStream.getPosition();
		rowGroup.ordinal = rowGroups.size() <= Short.MAX_VALUE ? (short) rowGroups.size() : null;
		long totalByteSize = 0;
		long totalCompressedSize = 0;
		for (final ColumnChunkWriter columnWriter : columnWriters) {
			final ColumnChunk columnChunk = columnWriter.writeChunk(outputStream, outputStream.getPosition());
			rowGroup.columns.add(columnChunk);
			totalByteSize += columnChunk.metaData.totalUncompressedSize;
			totalCompressedSize += columnChunk.metaData.totalCompressedSize;
		}
		rowGroup.totalByteSize = totalByteSize;
		rowGroup.totalCompressedSize = totalCompressedSize;

		rowGroups.add(rowGroup);
		rowGroupRows = 0;
	}

	/**
	 * Returns the number of rows written so far.
	 *
	 * @return the number of rows
	 */
	public long getWrittenRows() {
		return writtenRows;
	}

	/**
	 * Writes the buffered rows and the file metadata and closes the output stream. Calling close again has no effect.
	 *
	 * @throws IOException if the output cannot be written
	 */
	@Override
	public void close() throws IOException {
		if (closed) {
			return;
		}
		closed = true;

		try {
			flushRowGroup();

			final ByteArrayOutputStream footer = new ByteArrayOutputStream();
			createFileMetaData().write(new ThriftCompactWriter(footer));
			footer.writeTo(outputStream);
			outputStream.write(PlainEncoding.int32ToBytes(footer.size()));
			outputStream.write(MAGIC);
			outputStream.flush();
		} finally {
			outputStream.close();
		}
	}

	private FileMetaData createFileMetaData() {
		final FileMetaData fileMetaData = new FileMetaData();
		fileMetaData.version = 1;
		fileMetaData.numRows = writtenRows;
		fileMetaData.rowGroups = rowGroups;
		fileMetaData.createdBy = parquetFormat.getCreatedBy();

		final SchemaElement root = new SchemaElement();
		root.name = "schema";
		root.numChildren = schema.size();
		fileMetaData.schema.add(root);

		fileMetaData.columnOrders = new ArrayList<>();
		for (final ParquetColumn column : writeColumns) {
			final ParquetType type = column.getType();
			final SchemaElement schemaElement = new SchemaElement();
			schemaElement.name = column.getName();
			schemaElement.type = type.getPhysicalType();
			schemaElement.typeLength = type.getTypeLength();
			schemaElement.repetitionType = column.isNullable() ? FieldRepetitionType.OPTIONAL : FieldRepetitionType.REQUIRED;
			schemaElement.logicalType = type.getLogicalType();
			schemaElement.convertedType = type.getConvertedType();
			if (type.getKind() == ParquetType.Kind.DECIMAL) {
				schemaElement.precision = type.getPrecision();
				schemaElement.scale = type.getScale();
			}
			fileMetaData.schema.add(schemaElement);
			fileMetaData.columnOrders.add(FileMetaData.COLUMN_ORDER_TYPE_DEFINED);
		}

		if (!parquetFormat.getKeyValueMetadata().isEmpty()) {
			fileMetaData.keyValueMetadata = new ArrayList<>();
			for (final Map.Entry<String, String> entry : parquetFormat.getKeyValueMetadata().entrySet()) {
				fileMetaData.keyValueMetadata.add(new KeyValue(entry.getKey(), entry.getValue()));
			}
		}

		return fileMetaData;
	}

	private void checkNotClosed() throws IOException {
		if (closed) {
			throw new IOException("ParquetWriter is already closed");
		}
	}

	/**
	 * Output stream, which counts the written bytes to know the file offsets of the column chunks.
	 */
	private static class PositionOutputStream extends OutputStream {
		private final OutputStream delegate;
		private long position = 0;

		PositionOutputStream(final OutputStream delegate) {
			this.delegate = delegate;
		}

		long getPosition() {
			return position;
		}

		@Override
		public void write(final int b) throws IOException {
			delegate.write(b);
			position++;
		}

		@Override
		public void write(final byte[] data, final int offset, final int length) throws IOException {
			delegate.write(data, offset, length);
			position += length;
		}

		@Override
		public void flush() throws IOException {
			delegate.flush();
		}

		@Override
		public void close() throws IOException {
			delegate.close();
		}
	}
}
