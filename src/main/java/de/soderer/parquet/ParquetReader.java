package de.soderer.parquet;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.FileChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import de.soderer.parquet.compression.CompressionUtilities;
import de.soderer.parquet.metadata.ColumnChunk;
import de.soderer.parquet.metadata.ColumnMetaData;
import de.soderer.parquet.metadata.CompressionCodec;
import de.soderer.parquet.metadata.FieldRepetitionType;
import de.soderer.parquet.metadata.FileMetaData;
import de.soderer.parquet.metadata.KeyValue;
import de.soderer.parquet.metadata.RowGroup;
import de.soderer.parquet.metadata.SchemaElement;
import de.soderer.parquet.thrift.ThriftCompactReader;

/**
 * Reader for Parquet files with a flat schema.
 *
 * <p>
 * The metadata of a Parquet file is stored at its end, so the reader needs random access to the data: a file, a
 * channel or a byte array. Data from a stream is copied into a temporary file first. Rows are read row group by row group, only the column chunks of the current row group
 * and one decoded page per column are held in memory.
 * </p>
 *
 * <pre>
 * try (ParquetReader reader = new ParquetReader(new File("data.parquet"))) {
 * 	List&lt;Object&gt; values;
 * 	while ((values = reader.readNextRow()) != null) {
 * 		System.out.println(values);
 * 	}
 * }
 * </pre>
 */
public class ParquetReader implements Closeable {
	private static final byte[] MAGIC = "PAR1".getBytes(StandardCharsets.US_ASCII);
	private static final byte[] MAGIC_ENCRYPTED = "PARE".getBytes(StandardCharsets.US_ASCII);
	private static final int MAX_FOOTER_LENGTH = 256 * 1024 * 1024;

	private final ParquetInput input;
	private final FileMetaData fileMetaData;
	private final ParquetSchema schema;

	private int[] selectedColumnIndices;
	private List<String> selectedColumnNames;
	private boolean readStarted = false;

	private int rowGroupIndex = -1;
	private long remainingRowGroupRows = 0;
	private ColumnChunkReader[] columnReaders = null;
	private long readRows = 0;

	/**
	 * Opens a Parquet file.
	 *
	 * @param file the file
	 * @throws IOException if the file cannot be read
	 * @throws ParquetDataException if the file is no valid Parquet file or uses unsupported features (e.g. nested columns)
	 */
	public ParquetReader(final File file) throws IOException, ParquetDataException {
		this(file.toPath());
	}

	/**
	 * Opens a Parquet file.
	 *
	 * @param path the file path
	 * @throws IOException if the file cannot be read
	 * @throws ParquetDataException if the file is no valid Parquet file or uses unsupported features (e.g. nested columns)
	 */
	public ParquetReader(final Path path) throws IOException, ParquetDataException {
		this(ParquetInput.of(FileChannel.open(path, StandardOpenOption.READ)));
	}

	/**
	 * Reads Parquet data from a channel. The channel is closed by {@link #close()}.
	 *
	 * @param channel the channel
	 * @throws IOException if the data cannot be read
	 * @throws ParquetDataException if the data is no valid Parquet data or uses unsupported features (e.g. nested columns)
	 */
	public ParquetReader(final SeekableByteChannel channel) throws IOException, ParquetDataException {
		this(ParquetInput.of(channel));
	}

	/**
	 * Reads Parquet data from a stream, e.g. an entry of a zip file. As Parquet data needs random access, the stream
	 * is copied into a temporary file, which is deleted by {@link #close()}. The stream is read completely, but not
	 * closed.
	 *
	 * @param inputStream the stream with the complete Parquet data
	 * @throws IOException if the data cannot be read or the temporary file cannot be written
	 * @throws ParquetDataException if the data is no valid Parquet data or uses unsupported features (e.g. nested columns)
	 */
	public ParquetReader(final InputStream inputStream) throws IOException, ParquetDataException {
		this(ParquetInput.of(openTemporaryCopy(inputStream)));
	}

	private static SeekableByteChannel openTemporaryCopy(final InputStream inputStream) throws IOException {
		final Path temporaryFile = Files.createTempFile("ParquetReader_", ".parquet");
		try {
			Files.copy(inputStream, temporaryFile, StandardCopyOption.REPLACE_EXISTING);
			return FileChannel.open(temporaryFile, StandardOpenOption.READ, StandardOpenOption.DELETE_ON_CLOSE);
		} catch (final IOException | RuntimeException e) {
			Files.deleteIfExists(temporaryFile);
			throw e;
		}
	}

	/**
	 * Reads Parquet data from a byte array.
	 *
	 * @param data the complete Parquet data
	 * @throws IOException if the data cannot be read
	 * @throws ParquetDataException if the data is no valid Parquet data or uses unsupported features (e.g. nested columns)
	 */
	public ParquetReader(final byte[] data) throws IOException, ParquetDataException {
		this(ParquetInput.of(data));
	}

	private ParquetReader(final ParquetInput input) throws IOException, ParquetDataException {
		this.input = input;
		try {
			fileMetaData = readFileMetaData(input);
			schema = createSchema(fileMetaData);
			selectColumns(schema.getColumnNames());
		} catch (final IOException | ParquetDataException | RuntimeException e) {
			input.close();
			throw e;
		}
	}

	private static FileMetaData readFileMetaData(final ParquetInput input) throws IOException, ParquetDataException {
		final long length = input.length();
		if (length < 12) {
			throw new ParquetDataException("Data is too short for a Parquet file", null, -1);
		}

		final byte[] header = input.read(0, 4);
		final byte[] trailer = input.read(length - 8, 8);
		final byte[] trailerMagic = Arrays.copyOfRange(trailer, 4, 8);
		if (Arrays.equals(trailerMagic, MAGIC_ENCRYPTED)) {
			throw new ParquetDataException("Encrypted Parquet files are not supported", null, -1);
		} else if (!Arrays.equals(header, MAGIC) || !Arrays.equals(trailerMagic, MAGIC)) {
			throw new ParquetDataException("Data is no Parquet file (magic bytes 'PAR1' are missing)", null, -1);
		}

		final long footerLength = (trailer[0] & 0xFFL) | (trailer[1] & 0xFFL) << 8 | (trailer[2] & 0xFFL) << 16 | (trailer[3] & 0xFFL) << 24;
		if (footerLength > length - 12 || footerLength > MAX_FOOTER_LENGTH) {
			throw new ParquetDataException("Invalid footer length: " + footerLength, null, -1);
		}

		final FileMetaData fileMetaData;
		try {
			fileMetaData = FileMetaData.read(new ThriftCompactReader(input.read(length - 8 - footerLength, (int) footerLength)));
		} catch (final IOException e) {
			throw new ParquetDataException("Invalid file metadata: " + e.getMessage(), null, -1, e);
		}
		if (fileMetaData.hasEncryptionAlgorithm) {
			throw new ParquetDataException("Encrypted Parquet files are not supported", null, -1);
		}
		return fileMetaData;
	}

	private static ParquetSchema createSchema(final FileMetaData fileMetaData) throws ParquetDataException {
		final List<SchemaElement> elements = fileMetaData.schema;
		final ParquetSchema schema = new ParquetSchema();
		for (int i = 1; i < elements.size(); i++) {
			final SchemaElement element = elements.get(i);
			if (element.type == null || (element.numChildren != null && element.numChildren > 0)) {
				throw new ParquetDataException("Nested column '" + element.name + "' is not supported", element.name, -1);
			} else if (element.repetitionType != null && element.repetitionType == FieldRepetitionType.REPEATED) {
				throw new ParquetDataException("Repeated column '" + element.name + "' is not supported", element.name, -1);
			}

			try {
				final boolean nullable = element.repetitionType == null || element.repetitionType == FieldRepetitionType.OPTIONAL;
				schema.addColumn(new ParquetColumn(element.name, ParquetType.fromSchemaElement(element), nullable));
			} catch (final IllegalArgumentException e) {
				throw new ParquetDataException("Invalid column '" + element.name + "': " + e.getMessage(), element.name, -1, e);
			}
		}

		final Integer rootChildren = elements.get(0).numChildren;
		if (rootChildren == null || rootChildren != schema.size()) {
			throw new ParquetDataException("Invalid schema: the root has " + rootChildren + " children, but " + schema.size() + " columns were found", null, -1);
		}

		for (final RowGroup rowGroup : fileMetaData.rowGroups) {
			if (rowGroup.columns.size() != schema.size()) {
				throw new ParquetDataException("Invalid row group: " + rowGroup.columns.size() + " column chunks for " + schema.size() + " columns", null, -1);
			} else if (rowGroup.numRows < 0) {
				throw new ParquetDataException("Invalid row group: negative number of rows", null, -1);
			}
		}
		return schema;
	}

	/**
	 * Selects the columns to read, by default all columns are read. Reading only some columns is much faster for
	 * wide tables. Must be called before the first row is read.
	 *
	 * @param columnNames the names of the columns to read, in the order of the returned values
	 */
	public void setColumns(final List<String> columnNames) {
		if (readStarted) {
			throw new IllegalStateException("Columns must be selected before the first row is read");
		} else if (columnNames == null || columnNames.isEmpty()) {
			throw new IllegalArgumentException("At least one column must be selected");
		}
		selectColumns(columnNames);
	}

	private void selectColumns(final List<String> columnNames) {

		final int[] indices = new int[columnNames.size()];
		final List<String> schemaColumnNames = schema.getColumnNames();
		for (int i = 0; i < indices.length; i++) {
			indices[i] = schemaColumnNames.indexOf(columnNames.get(i));
			if (indices[i] < 0) {
				throw new IllegalArgumentException("Unknown column: " + columnNames.get(i));
			}
		}
		selectedColumnIndices = indices;
		selectedColumnNames = Collections.unmodifiableList(new ArrayList<>(columnNames));
	}

	/**
	 * Selects the columns to read, by default all columns are read. Must be called before the first row is read.
	 *
	 * @param columnNames the names of the columns to read, in the order of the returned values
	 * @return this reader
	 */
	public ParquetReader withColumns(final String... columnNames) {
		setColumns(Arrays.asList(columnNames));
		return this;
	}

	/**
	 * Returns the schema of the file.
	 *
	 * @return the schema with all columns
	 */
	public ParquetSchema getSchema() {
		return schema;
	}

	/**
	 * Returns the names of the selected columns.
	 *
	 * @return the column names in the order of the returned values
	 */
	public List<String> getColumnNames() {
		return selectedColumnNames;
	}

	/**
	 * Returns the number of rows of the file.
	 *
	 * @return the number of rows
	 */
	public long getRowCount() {
		return fileMetaData.numRows;
	}

	/**
	 * Returns the number of row groups of the file.
	 *
	 * @return the number of row groups
	 */
	public int getRowGroupCount() {
		return fileMetaData.rowGroups.size();
	}

	/**
	 * Returns the name and version of the application which wrote the file.
	 *
	 * @return the created_by value, or null
	 */
	public String getCreatedBy() {
		return fileMetaData.createdBy;
	}

	/**
	 * Returns the additional key/value pairs of the file metadata.
	 *
	 * @return the key/value pairs (unmodifiable, may be empty)
	 */
	public Map<String, String> getKeyValueMetadata() {
		final Map<String, String> keyValueMetadata = new LinkedHashMap<>();
		if (fileMetaData.keyValueMetadata != null) {
			for (final KeyValue keyValue : fileMetaData.keyValueMetadata) {
				keyValueMetadata.put(keyValue.key, keyValue.value);
			}
		}
		return Collections.unmodifiableMap(keyValueMetadata);
	}

	/**
	 * Returns the number of rows read so far.
	 *
	 * @return the number of rows
	 */
	public long getReadRows() {
		return readRows;
	}

	/**
	 * Reads the next row.
	 *
	 * @return the values of the selected columns (see {@link ParquetType.Kind} for the Java types), or null if there are no more rows
	 * @throws IOException if the data cannot be read
	 * @throws ParquetDataException if the data is invalid or uses unsupported features (e.g. an unsupported compression)
	 */
	public List<Object> readNextRow() throws IOException, ParquetDataException {
		readStarted = true;
		while (remainingRowGroupRows == 0) {
			if (rowGroupIndex + 1 >= fileMetaData.rowGroups.size()) {
				columnReaders = null;
				return null;
			}
			openRowGroup(rowGroupIndex + 1);
		}

		final List<Object> values = new ArrayList<>(columnReaders.length);
		for (final ColumnChunkReader columnReader : columnReaders) {
			try {
				values.add(columnReader.next());
			} catch (final ParquetDataException e) {
				throw new ParquetDataException(e.getMessage() + " (row " + (readRows + 1) + ")", e.getColumnName(), readRows + 1, e);
			}
		}
		remainingRowGroupRows--;
		readRows++;
		return values;
	}

	/**
	 * Reads the next row as map.
	 *
	 * @return the values of the selected columns by column name in column order, or null if there are no more rows
	 * @throws IOException if the data cannot be read
	 * @throws ParquetDataException if the data is invalid or uses unsupported features
	 */
	public Map<String, Object> readNextRowAsMap() throws IOException, ParquetDataException {
		final List<Object> values = readNextRow();
		if (values == null) {
			return null;
		}
		final Map<String, Object> row = new LinkedHashMap<>();
		for (int i = 0; i < values.size(); i++) {
			row.put(selectedColumnNames.get(i), values.get(i));
		}
		return row;
	}

	/**
	 * Reads all remaining rows.
	 *
	 * @return the rows with the values of the selected columns
	 * @throws IOException if the data cannot be read
	 * @throws ParquetDataException if the data is invalid or uses unsupported features
	 */
	public List<List<Object>> readAll() throws IOException, ParquetDataException {
		final List<List<Object>> rows = new ArrayList<>();
		List<Object> values;
		while ((values = readNextRow()) != null) {
			rows.add(values);
		}
		return rows;
	}

	private void openRowGroup(final int index) throws IOException, ParquetDataException {
		rowGroupIndex = index;
		columnReaders = null;
		final RowGroup rowGroup = fileMetaData.rowGroups.get(index);
		remainingRowGroupRows = rowGroup.numRows;
		if (remainingRowGroupRows == 0) {
			return;
		}

		final ColumnChunkReader[] readers = new ColumnChunkReader[selectedColumnIndices.length];
		final long fileLength = input.length();
		for (int i = 0; i < selectedColumnIndices.length; i++) {
			final ParquetColumn column = schema.getColumns().get(selectedColumnIndices[i]);
			final ColumnChunk columnChunk = rowGroup.columns.get(selectedColumnIndices[i]);
			final ColumnMetaData metaData = columnChunk.metaData;
			if (columnChunk.filePath != null) {
				throw new ParquetDataException("Column chunks in external files are not supported (column '" + column.getName() + "')", column.getName(), -1);
			} else if (metaData == null) {
				throw new ParquetDataException("Missing metadata of column '" + column.getName() + "' (encrypted columns are not supported)", column.getName(), -1);
			} else if (!CompressionUtilities.isDecompressionSupported(metaData.codec)) {
				throw new ParquetDataException("Compression " + CompressionCodec.getName(metaData.codec) + " of column '" + column.getName() + "' is not supported", column.getName(), -1);
			} else if (metaData.numValues != rowGroup.numRows) {
				throw new ParquetDataException("Column '" + column.getName() + "' has " + metaData.numValues + " values for " + rowGroup.numRows + " rows", column.getName(), -1);
			}

			// The chunk starts with the dictionary page, if there is one (some writers set an invalid dictionary offset of 0)
			long start = metaData.dataPageOffset;
			if (metaData.dictionaryPageOffset != null && metaData.dictionaryPageOffset > 0 && metaData.dictionaryPageOffset < start) {
				start = metaData.dictionaryPageOffset;
			}
			final long chunkLength = metaData.totalCompressedSize;
			if (start < 4 || chunkLength < 0 || chunkLength > Integer.MAX_VALUE - 8 || start + chunkLength > fileLength) {
				throw new ParquetDataException("Invalid position or size of column chunk '" + column.getName() + "'", column.getName(), -1);
			}

			readers[i] = new ColumnChunkReader(column, metaData.codec, input.read(start, (int) chunkLength), metaData.numValues);
		}
		columnReaders = readers;
	}

	/**
	 * Closes the underlying file or channel.
	 *
	 * @throws IOException if closing fails
	 */
	@Override
	public void close() throws IOException {
		columnReaders = null;
		input.close();
	}
}
