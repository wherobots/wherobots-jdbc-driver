package com.wherobots.db.jdbc.serde;

import com.wherobots.db.DataCompression;
import com.wherobots.db.jdbc.WherobotsResultSet;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.MessageChannelReader;
import org.apache.arrow.vector.ipc.message.MessageResult;
import org.apache.commons.compress.compressors.zstandard.ZstdCompressorOutputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.Channels;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ArrowUtilTest {

    private static final long LIMIT = 1L << 20;
    private static final long HUGE = 256L << 20;
    private static final int ROWS = 1000;

    @AfterEach
    void allocatorsAreReleased() {
        BufferAllocator root = ArrowUtil.rootAllocator();
        assertEquals(0, root.getAllocatedMemory());
        assertTrue(root.getChildAllocators().isEmpty(), root.toVerboseString());
    }

    @Test
    void readsResultWithinLimit() throws Exception {
        try (ResultSet rs = new WherobotsResultSet(null, ArrowUtil.readFrom(stream(), DataCompression.none, LIMIT))) {
            int rows = 0;
            while (rs.next()) {
                assertEquals(rows, rs.getInt(1));
                rows++;
            }
            assertEquals(ROWS, rows);
        }
    }

    @Test
    void readsBatchesThatOnlyFitOneAtATime() throws Exception {
        try (ResultSet rs = new WherobotsResultSet(null,
                ArrowUtil.readFrom(stream(2), DataCompression.none, 8L << 10))) {
            int rows = 0;
            while (rs.next()) {
                assertEquals(rows % ROWS, rs.getInt(1));
                rows++;
            }
            assertEquals(2 * ROWS, rows);
        }
    }

    @Test
    void rejectsBatchLargerThanLimit() throws Exception {
        try (ResultSet rs = new WherobotsResultSet(null, ArrowUtil.readFrom(stream(), DataCompression.none, 1024))) {
            assertThrows(SQLException.class, rs::next);
        }
    }

    @Test
    void rejectsTinyFrameDeclaringHugeBody() throws Exception {
        byte[] frame = declareBodyLength(stream(), HUGE);
        assertTrue(frame.length < 1024, "frame is " + frame.length + " bytes");

        try (ResultSet rs = new WherobotsResultSet(null, ArrowUtil.readFrom(frame, DataCompression.none, LIMIT))) {
            SQLException e = assertThrows(SQLException.class, rs::next);
            assertTrue(e.getMessage().contains("limit"), e.getMessage());
        }
    }

    @Test
    void rejectsCompressedFrameDeclaringHugeBody() throws Exception {
        byte[] frame = zstd(declareBodyLength(stream(), HUGE));

        try (ResultSet rs = new WherobotsResultSet(null, ArrowUtil.readFrom(frame, DataCompression.zstd, LIMIT))) {
            assertThrows(SQLException.class, rs::next);
        }
    }

    @Test
    void readsCompressedResultWithinLimit() throws Exception {
        byte[] frame = zstd(stream());
        try (ResultSet rs = new WherobotsResultSet(null, ArrowUtil.readFrom(frame, DataCompression.zstd, LIMIT))) {
            int rows = 0;
            while (rs.next()) {
                rows++;
            }
            assertEquals(ROWS, rows);
        }
    }

    @Test
    void rejectsTinyFrameDeclaringHugeMetadata() throws Exception {
        byte[] frame = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(0xFFFFFFFF)
                .putInt(Integer.MAX_VALUE)
                .array();
        ArrowStreamReader reader = ArrowUtil.readFrom(frame, DataCompression.none, LIMIT);

        IOException e = assertThrows(IOException.class, () -> new WherobotsResultSet(null, reader));
        assertTrue(e.getMessage().contains("limit"), e.getMessage());
    }

    @Test
    void defaultLimitIsBoundedByHeap() {
        long expected = Math.min(ArrowUtil.MAX_DEFAULT_RESULT_MEMORY_BYTES, Runtime.getRuntime().maxMemory() / 4);
        assertEquals(expected, ArrowUtil.defaultResultMemoryBytes());
    }

    private static byte[] zstd(byte[] bytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ZstdCompressorOutputStream zstd = new ZstdCompressorOutputStream(out)) {
            zstd.write(bytes);
        }
        return out.toByteArray();
    }

    private static byte[] stream() throws IOException {
        return stream(1);
    }

    private static byte[] stream(int batches) throws IOException {
        try (BufferAllocator allocator = new RootAllocator();
             IntVector values = new IntVector("value", allocator)) {
            values.allocateNew(ROWS);
            for (int i = 0; i < ROWS; i++) {
                values.set(i, i);
            }
            values.setValueCount(ROWS);

            ByteArrayOutputStream out = new ByteArrayOutputStream();
            try (VectorSchemaRoot root = new VectorSchemaRoot(List.of(values.getField()), List.of(values), ROWS);
                 ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out)) {
                writer.start();
                for (int i = 0; i < batches; i++) {
                    writer.writeBatch();
                }
                writer.end();
            }
            return out.toByteArray();
        }
    }

    /**
     * Rewrites the record batch's declared body length and drops the body itself, leaving a stream that is only
     * a few hundred bytes long but asks the reader for {@code bodyLength} bytes.
     */
    private static byte[] declareBodyLength(byte[] stream, long bodyLength) throws IOException {
        long originalBodyLength;
        long metadataEnd;
        try (BufferAllocator allocator = new RootAllocator();
             MessageChannelReader reader = new MessageChannelReader(
                     new ReadChannel(Channels.newChannel(new ByteArrayInputStream(stream))), allocator)) {
            reader.readNext();
            MessageResult batch = reader.readNext();
            originalBodyLength = batch.getMessage().bodyLength();
            metadataEnd = reader.bytesRead() - originalBodyLength;
            batch.getBodyBuffer().close();
        }

        byte[] metadata = Arrays.copyOf(stream, (int) metadataEnd);
        byte[] original = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(originalBodyLength).array();
        byte[] replacement = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(bodyLength).array();
        int at = indexOf(metadata, original);
        assertTrue(at >= 0);
        assertFalse(indexOf(Arrays.copyOfRange(metadata, at + 1, metadata.length), original) >= 0);
        System.arraycopy(replacement, 0, metadata, at, replacement.length);
        return metadata;
    }

    private static int indexOf(byte[] haystack, byte[] needle) {
        outer:
        for (int i = 0; i + needle.length <= haystack.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }
}
