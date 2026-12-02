package com.wherobots.db.jdbc.serde;

import com.wherobots.db.DataCompression;
import org.apache.arrow.compression.CommonsCompressionFactory;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.OutOfMemoryException;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.MessageChannelReader;
import org.apache.arrow.vector.ipc.message.MessageResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.Channels;
import java.util.concurrent.atomic.AtomicLong;

public class ArrowUtil {

    private static final Logger logger = LoggerFactory.getLogger(ArrowUtil.class);

    /**
     * Ceiling of the default per-result memory limit. The effective default is the smaller of this and a quarter of
     * the JVM's maximum heap, so a result declaring an oversized buffer also fails cleanly on small heaps.
     */
    public static final long MAX_DEFAULT_RESULT_MEMORY_BYTES = 1L << 30;

    // Message metadata is a flatbuffer header (schema or batch layout), normally kilobytes.
    private static final long MAX_METADATA_BYTES = 64L << 20;

    private static final BufferAllocator ROOT = new RootAllocator();
    private static final AtomicLong READER_IDS = new AtomicLong();

    public static long defaultResultMemoryBytes() {
        return Math.min(MAX_DEFAULT_RESULT_MEMORY_BYTES, Runtime.getRuntime().maxMemory() / 4);
    }

    public static ArrowStreamReader readFrom(byte[] bytes, DataCompression compression) throws IOException {
        return readFrom(bytes, compression, defaultResultMemoryBytes());
    }

    /**
     * Opens a reader over an Arrow IPC stream whose decoded buffers never exceed {@code memoryLimitBytes} at once.
     * A message whose header or body declares more than that fails with {@link OutOfMemoryException} before the
     * memory is reserved. Closing the reader releases its allocator.
     */
    public static ArrowStreamReader readFrom(byte[] bytes, DataCompression compression, long memoryLimitBytes)
            throws IOException {
        BufferedInputStream in = new BufferedInputStream(
                compression.decompressor.get(new ByteArrayInputStream(bytes)));
        BufferAllocator allocator = ROOT.newChildAllocator(
                "result-" + READER_IDS.incrementAndGet(), 0, memoryLimitBytes);
        return new BoundedArrowStreamReader(
                new BoundedMessageReader(in, allocator, Math.min(memoryLimitBytes, MAX_METADATA_BYTES)), allocator);
    }

    static BufferAllocator rootAllocator() {
        return ROOT;
    }

    /**
     * Arrow reads each message's metadata into a heap buffer sized from the declared length, outside the allocator,
     * so that length is checked here before Arrow allocates it.
     */
    private static final class BoundedMessageReader extends MessageChannelReader {
        // Optional 0xFFFFFFFF continuation marker, then the little-endian int32 metadata length.
        private static final int PREFIX_BYTES = 8;
        private static final int CONTINUATION_MARKER = 0xFFFFFFFF;

        private final BufferedInputStream source;
        private final long limit;

        BoundedMessageReader(BufferedInputStream source, BufferAllocator allocator, long limit) {
            super(new ReadChannel(Channels.newChannel(source)), allocator);
            this.source = source;
            this.limit = limit;
        }

        @Override
        public MessageResult readNext() throws IOException {
            source.mark(PREFIX_BYTES);
            byte[] prefix = source.readNBytes(PREFIX_BYTES);
            source.reset();

            if (prefix.length >= Integer.BYTES) {
                ByteBuffer header = ByteBuffer.wrap(prefix).order(ByteOrder.LITTLE_ENDIAN);
                int length = header.getInt();
                if (length == CONTINUATION_MARKER && prefix.length == PREFIX_BYTES) {
                    length = header.getInt();
                }
                long declared = Integer.toUnsignedLong(length);
                if (declared > limit) {
                    throw new OutOfMemoryException(String.format(
                            "Arrow message declares %d bytes of metadata, above the %d byte metadata limit",
                            declared, limit));
                }
            }
            return super.readNext();
        }
    }

    private static final class BoundedArrowStreamReader extends ArrowStreamReader {
        private final BufferAllocator allocator;

        BoundedArrowStreamReader(MessageChannelReader reader, BufferAllocator allocator) {
            super(reader, allocator, new CommonsCompressionFactory());
            this.allocator = allocator;
        }

        /**
         * Arrow only resets the row count here, leaving the previous batch's buffers allocated while the next body
         * is read. Releasing them first means the limit applies to one batch at a time rather than two.
         */
        @Override
        protected void prepareLoadNextBatch() throws IOException {
            super.prepareLoadNextBatch();
            getVectorSchemaRoot().clear();
        }

        @Override
        public void close(boolean closeReadSource) throws IOException {
            try {
                super.close(closeReadSource);
            } finally {
                try {
                    allocator.close();
                } catch (IllegalStateException e) {
                    // Buffers can remain outstanding after a malformed stream; that must not fail the caller's close.
                    logger.warn("Closed Arrow result allocator with outstanding buffers: {}", e.getMessage());
                }
            }
        }
    }
}
