# Java Parquet Reader and Writer

[![Maven Central](https://img.shields.io/maven-central/v/de.soderer/parquet)](https://central.sonatype.com/artifact/de.soderer/parquet)

A lightweight, dependency-free Java library for reading and writing [Apache Parquet](https://parquet.apache.org/) files.
It is an independent implementation of the Parquet file format, without Hadoop, Avro or any other Apache library.
It is made for flat, table-like data, as exported from or imported into a database.

## Highlights

- **No dependencies**: plain Java, a single small jar, no Hadoop, no native libraries
- **Flat tables**: one value per column and row, `null` values for optional columns
- **Typed values**: Java types like `Long`, `BigDecimal`, `LocalDate` or `byte[]` are mapped to the matching Parquet types
- **Compression**: Snappy, GZIP, ZSTD and LZ4 in pure Java, for reading and writing
- **Compact files**: dictionary encoding with automatic fallback to PLAIN for columns with few repeated values
- **Compatible**: reads files written by pyarrow, pandas, Polars and DuckDB (all encodings, data pages V1 and V2), its own files are readable by them
- **Robust**: damaged or malicious files cause a `ParquetDataException`, never huge allocations or endless loops
- **Read row by row or all at once**, write row by row or all at once

## Installation

The library is available on Maven Central. Replace `VERSION` with the version shown in the badge above.

**Maven**

```xml
<dependency>
	<groupId>de.soderer</groupId>
	<artifactId>parquet</artifactId>
	<version>VERSION</version>
</dependency>
```

**Gradle**

```groovy
implementation "de.soderer:parquet:VERSION"
```

**Without a build tool**, download the jar from the [GitHub releases](https://github.com/hudeany/parquet/releases).

## Quick start

### Writing

Unlike CSV, a Parquet file needs a schema before the first row is written.

```java
final ParquetSchema schema = new ParquetSchema()
	.withColumn("id", ParquetType.INT64, false)
	.withColumn("name", ParquetType.STRING)
	.withColumn("amount", ParquetType.decimal(12, 2))
	.withColumn("created", ParquetType.TIMESTAMP_MILLIS);

final ParquetFormat parquetFormat = new ParquetFormat()
	.withCompression(ParquetCompression.SNAPPY);

try (ParquetWriter writer = new ParquetWriter(new FileOutputStream("data.parquet"), schema, parquetFormat)) {
	writer.writeValues(1L, "Alice", new BigDecimal("12.50"), LocalDateTime.of(2026, 12, 1, 19, 30));
	writer.writeValues(2L, "Bob", null, null);
}
```

The writer only needs an `OutputStream`, as the Parquet metadata is written at the end of the file.

### Reading row by row

Recommended for large files, as only one row group is held in memory at a time.

```java
try (ParquetReader reader = new ParquetReader(new File("data.parquet"))) {
	System.out.println(reader.getSchema());
	System.out.println("Rows: " + reader.getRowCount());

	List<Object> values;
	while ((values = reader.readNextRow()) != null) {
		System.out.println(values);
	}
}
```

The metadata of a Parquet file is stored at its end, so the reader needs random access to the data.
It reads from a `File`, a `Path`, a `SeekableByteChannel` or a `byte[]`.
Data from an `InputStream` (e.g. a zip entry) is copied into a temporary file, which is deleted when the reader is closed.

### Reading all rows at once

```java
try (ParquetReader reader = new ParquetReader(new File("data.parquet"))) {
	final List<List<Object>> rows = reader.readAll();
}
```

### Reading rows as maps

```java
Map<String, Object> row;
while ((row = reader.readNextRowAsMap()) != null) {
	System.out.println(row.get("name"));
}
```

## Data types

| Java type (writing and reading) | Parquet physical type | Parquet logical type | `ParquetType` |
|---|---|---|---|
| `Boolean` | `BOOLEAN` | - | `BOOLEAN` |
| `Integer` | `INT32` | - | `INT32` |
| `Long` | `INT64` | - | `INT64` |
| `Float` | `FLOAT` | - | `FLOAT` |
| `Double` | `DOUBLE` | - | `DOUBLE` |
| `BigDecimal` | `INT32`, `INT64` or `FIXED_LEN_BYTE_ARRAY` | `DECIMAL(precision, scale)` | `decimal(precision, scale)` |
| `String` | `BYTE_ARRAY` | `STRING` (UTF-8) | `STRING` |
| `byte[]` | `BYTE_ARRAY` | - | `BINARY` |
| `LocalDate` | `INT32` | `DATE` | `DATE` |
| `LocalTime` | `INT32` or `INT64` | `TIME(MILLIS, MICROS or NANOS)` | `TIME_MILLIS`, `TIME_MICROS`, `TIME_NANOS` |
| `LocalDateTime` | `INT64` | `TIMESTAMP(MILLIS, MICROS or NANOS, local)` | `TIMESTAMP_MILLIS`, `TIMESTAMP_MICROS`, `TIMESTAMP_NANOS` |
| `Instant` | `INT64` | `TIMESTAMP(MILLIS, MICROS or NANOS, UTC)` | `TIMESTAMP_MILLIS_UTC`, `TIMESTAMP_MICROS_UTC`, `TIMESTAMP_NANOS_UTC` |
| `UUID` | `FIXED_LEN_BYTE_ARRAY(16)` | `UUID` | `UUID` |

When writing, compatible values are converted:

- Integer and decimal columns accept any `Number` and numeric strings, as long as the value fits exactly. Decimals are never rounded: a value with more decimal places than the scale, or more digits than the precision, causes a `ParquetDataException`
- `DATE` and `TIMESTAMP_*` columns accept `LocalDate`, `LocalDateTime`, `ZonedDateTime`, `OffsetDateTime`, `Instant`, `java.util.Date` and the `java.sql` date types. Where a time zone is missing or needed (e.g. a `LocalDateTime` for a `TIMESTAMP_*_UTC` column), the system default time zone is used
- `STRING` columns accept any value by its `toString()`, except `byte[]`
- `UUID` columns accept `UUID`, its string form and `byte[16]`

A row with an invalid value is rejected as a whole, so the writer can continue with the next row.

On reading, the following types of other writers are converted as well:

- `INT96` timestamps (legacy format of Spark and Impala) are read as `LocalDateTime`
- `INT(8)`, `INT(16)`, `UINT(8)` and `UINT(16)` are read as `Integer`, `UINT(32)` as `Long` and `UINT(64)` as `BigDecimal` (type `DECIMAL(20, 0)`)
- Decimals stored as `BYTE_ARRAY` are read as `BigDecimal`
- `FLOAT16` is read as `Float`
- `ENUM` and `JSON` are read as `String`, `BSON`, `INTERVAL` and fixed length byte arrays as `byte[]`
- Legacy converted types (`UTF8`, `TIMESTAMP_MILLIS`, ...) of older writers are read like their logical types

The schema read from a file can be used to write a new file. Types of other writers are then written with the standard physical type of their kind (e.g. `INT96` timestamps as `TIMESTAMP_NANOS`).

Nested columns (`LIST`, `MAP`, groups) are not supported and cause a `ParquetDataException` naming the column.

## Configuration

All writer settings are made on a `ParquetFormat` object, which is passed to the writer.
Each setting has a bean-style setter (`setX(...)`) and a chainable variant (`withX(...)`).

| Setting | Default | Description |
|---|---|---|
| `withCompression(ParquetCompression)` | `SNAPPY` | Compression of the pages: `UNCOMPRESSED`, `SNAPPY`, `GZIP`, `ZSTD` or `LZ4_RAW` |
| `withRowGroupSize(long)` | `128 MB` | Maximum uncompressed size of a row group, which is held in memory while writing (at most 1 GB) |
| `withPageSize(int)` | `1 MB` | Maximum uncompressed size of a data page |
| `withDictionaryEncoding(boolean)` | `true` | Dictionary encoding of the values (not for booleans); dropped per column chunk, if the first page shows that the values hardly repeat |
| `withDictionaryPageSize(int)` | `1 MB` | Maximum size of a dictionary; when exceeded, the remaining values of the column chunk are written PLAIN |
| `withCreatedBy(String)` | `soderer-parquet version x.y.z` | Value of the `created_by` field in the file metadata |
| `withKeyValueMetadata(String, String)` | none | Additional key/value pairs in the file metadata |

## Supported features

| Feature | Reading | Writing |
|---|---|---|
| Encodings `PLAIN`, `RLE` (levels and booleans) | yes | yes |
| Encodings `RLE_DICTIONARY`, `PLAIN_DICTIONARY` | yes | yes (`RLE_DICTIONARY`) |
| Encodings `DELTA_BINARY_PACKED`, `DELTA_LENGTH_BYTE_ARRAY`, `DELTA_BYTE_ARRAY`, `BYTE_STREAM_SPLIT` | yes | no |
| Data page V1 / V2 | yes / yes | yes / no |
| Compression `UNCOMPRESSED`, `SNAPPY`, `GZIP`, `ZSTD`, `LZ4_RAW` | yes | yes |
| Compression `LZ4` (deprecated Hadoop framing) | yes | no |
| Compression `BROTLI`, `LZO` | no | no |
| Statistics (min, max, null count) | ignored | yes |
| Bloom filters, page indexes, encryption | no | no |
| Nested columns (`LIST`, `MAP`, groups) | no | no |

Unsupported encodings or compressions cause a `ParquetDataException` naming the column and the found encoding or codec. Pages are limited to 512 MB uncompressed and 134 million values.

### Compression

All codecs are implemented in pure Java. For 1 million rows of a typical table (id, text, decimal, timestamp, boolean) the sizes compare like this:

| Compression | File size |
|---|---|
| `UNCOMPRESSED` | 20 MB |
| `SNAPPY` (default) | 12 MB |
| `LZ4_RAW` | 12 MB |
| `GZIP` | 6.6 MB |
| `ZSTD` | 5.2 MB |

`ZSTD` gives the smallest files at about the speed of `SNAPPY`. The ZSTD compressor uses a fast match search with Huffman coded literals, its files are somewhat larger than those of the reference implementation at its fastest level, but readable by every ZSTD decoder.

## Error handling

Invalid or unsupported data causes a `ParquetDataException`, which carries the column and, if known, the row number:

```java
try (ParquetReader reader = new ParquetReader(new File("data.parquet"))) {
	reader.readAll();
} catch (final ParquetDataException e) {
	System.err.println("Column " + e.getColumnName() + ", row " + e.getRowNumber() + ": " + e.getMessage());
}
```

A file without the magic bytes `PAR1` at its start and end, or with damaged metadata, causes a `ParquetDataException` when the reader is created.

## More features

**Metadata only**: `reader.getSchema()`, `reader.getRowCount()`, `reader.getRowGroupCount()` and `reader.getKeyValueMetadata()` read only the file footer, without reading any data.

**Column selection**: `new ParquetReader(file).withColumns("id", "name")` reads only the given columns, which is much faster for wide tables.

**Statistics**: `reader.getReadRows()` and `writer.getWrittenRows()`.

## Trademark notice

Apache Parquet is a trademark of the Apache Software Foundation. This library is not affiliated with or endorsed by the Apache Software Foundation.
