package de.soderer.parquet;

import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.SeekableByteChannel;

/**
 * Random access to the data of a Parquet file, from a channel or a byte array.
 */
abstract class ParquetInput implements Closeable {
	/**
	 * Returns the length of the data.
	 */
	abstract long length() throws IOException;

	/**
	 * Reads exactly length bytes at a position.
	 */
	abstract void readFully(long position, byte[] buffer, int offset, int length) throws IOException;

	/**
	 * Reads exactly length bytes at a position into a new array.
	 */
	byte[] read(final long position, final int length) throws IOException {
		final byte[] buffer = new byte[length];
		readFully(position, buffer, 0, length);
		return buffer;
	}

	static ParquetInput of(final byte[] data) {
		return new ByteArrayInput(data);
	}

	static ParquetInput of(final SeekableByteChannel channel) {
		return new ChannelInput(channel);
	}

	private static class ByteArrayInput extends ParquetInput {
		private final byte[] data;

		ByteArrayInput(final byte[] data) {
			this.data = data;
		}

		@Override
		long length() {
			return data.length;
		}

		@Override
		void readFully(final long position, final byte[] buffer, final int offset, final int length) throws IOException {
			if (position < 0 || position > data.length - (long) length) {
				throw new EOFException("Read beyond the end of the data");
			}
			System.arraycopy(data, (int) position, buffer, offset, length);
		}

		@Override
		public void close() {
			// Nothing to close
		}
	}

	private static class ChannelInput extends ParquetInput {
		private final SeekableByteChannel channel;

		ChannelInput(final SeekableByteChannel channel) {
			this.channel = channel;
		}

		@Override
		long length() throws IOException {
			return channel.size();
		}

		@Override
		void readFully(final long position, final byte[] buffer, final int offset, final int length) throws IOException {
			if (position < 0 || position > channel.size() - length) {
				throw new EOFException("Read beyond the end of the data");
			}

			final ByteBuffer byteBuffer = ByteBuffer.wrap(buffer, offset, length);
			long readPosition = position;
			if (channel instanceof FileChannel) {
				// Positional reads do not change the channel position
				while (byteBuffer.hasRemaining()) {
					final int read = ((FileChannel) channel).read(byteBuffer, readPosition);
					if (read < 0) {
						throw new EOFException("Unexpected end of file");
					}
					readPosition += read;
				}
			} else {
				channel.position(position);
				while (byteBuffer.hasRemaining()) {
					if (channel.read(byteBuffer) < 0) {
						throw new EOFException("Unexpected end of data");
					}
				}
			}
		}

		@Override
		public void close() throws IOException {
			channel.close();
		}
	}
}
