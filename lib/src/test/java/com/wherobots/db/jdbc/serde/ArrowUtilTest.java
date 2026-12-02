package com.wherobots.db.jdbc.serde;

import com.wherobots.db.DataCompression;
import com.wherobots.db.jdbc.WherobotsResultSet;
import org.apache.arrow.compression.CommonsCompressionFactory;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil.CodecType;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryEncoder;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.MessageChannelReader;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageResult;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.commons.compress.compressors.zstandard.ZstdCompressorOutputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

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
    void readsIpcCompressedResultWithinLimit() throws Exception {
        try (ResultSet rs = new WherobotsResultSet(null,
                ArrowUtil.readFrom(ipcCompressed(CodecType.ZSTD), DataCompression.none, LIMIT))) {
            int rows = 0;
            while (rs.next()) {
                assertEquals(rows, rs.getInt(1));
                rows++;
            }
            assertEquals(ROWS, rows);
        }
    }

    @Test
    void releasesPartiallyDecompressedBatchWhenLimitIsReached() throws Exception {
        assertReleasedAtEveryLimit(ipcCompressed(CodecType.ZSTD));
    }

    @Test
    void releasesPartiallyLoadedBatchWithEmptyValidityBuffers() throws Exception {
        assertReleasedAtEveryLimit(ipcCompressedWithoutValidity());
    }

    private static void assertReleasedAtEveryLimit(byte[] stream) throws Exception {
        BufferAllocator root = ArrowUtil.rootAllocator();
        int failures = 0;
        for (long limit = 1L << 10; limit <= 64L << 10; limit += 256) {
            try (ResultSet rs = new WherobotsResultSet(null, ArrowUtil.readFrom(stream, DataCompression.none, limit))) {
                while (rs.next()) {
                    // Drain every batch.
                }
            } catch (SQLException e) {
                failures++;
            }
            assertEquals(0, root.getAllocatedMemory(), "limit " + limit);
            assertTrue(root.getChildAllocators().isEmpty(), "limit " + limit + ": " + root.toVerboseString());
        }
        assertTrue(failures > 0);
    }

    @Test
    void rejectsLz4IpcCompression() throws Exception {
        try (ResultSet rs = new WherobotsResultSet(null,
                ArrowUtil.readFrom(ipcCompressed(CodecType.LZ4_FRAME), DataCompression.none, LIMIT))) {
            SQLException e = assertThrows(SQLFeatureNotSupportedException.class, rs::next);
            assertTrue(e.getMessage().contains("LZ4"), e.getMessage());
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
     * A stream whose record and dictionary batches use Arrow IPC body compression. It mixes a compressible column,
     * an incompressible one (stored raw inside the compressed batch) and a dictionary-encoded one.
     */
    private static byte[] ipcCompressed(CodecType codec) throws IOException {
        try (BufferAllocator allocator = new RootAllocator();
             IntVector sequence = new IntVector("sequence", allocator);
             IntVector noise = new IntVector("noise", allocator);
             VarCharVector labels = new VarCharVector("labels", allocator);
             VarCharVector raw = new VarCharVector("label", allocator)) {
            Random random = new Random(42);
            sequence.allocateNew(ROWS);
            noise.allocateNew(ROWS);
            raw.allocateNew(ROWS);
            for (int i = 0; i < ROWS; i++) {
                sequence.set(i, i);
                noise.set(i, random.nextInt());
                raw.setSafe(i, ("label-" + (i % 200)).getBytes(StandardCharsets.UTF_8));
            }
            sequence.setValueCount(ROWS);
            noise.setValueCount(ROWS);
            raw.setValueCount(ROWS);

            labels.allocateNew(200);
            for (int i = 0; i < 200; i++) {
                labels.setSafe(i, ("label-" + i).getBytes(StandardCharsets.UTF_8));
            }
            labels.setValueCount(200);
            Dictionary dictionary = new Dictionary(labels, new DictionaryEncoding(1L, false, null));

            ByteArrayOutputStream out = new ByteArrayOutputStream();
            try (FieldVector encoded = (FieldVector) DictionaryEncoder.encode(raw, dictionary);
                 VectorSchemaRoot root = new VectorSchemaRoot(
                         List.of(sequence.getField(), noise.getField(), encoded.getField()),
                         List.of(sequence, noise, encoded), ROWS);
                 ArrowStreamWriter writer = new ArrowStreamWriter(root,
                         new DictionaryProvider.MapDictionaryProvider(dictionary), Channels.newChannel(out),
                         IpcOption.DEFAULT, CommonsCompressionFactory.INSTANCE, codec)) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            return out.toByteArray();
        }
    }

    /**
     * A Zstd-compressed stream of two non-nullable int columns whose validity buffers are written empty, as Arrow
     * writers may do for columns without nulls.
     */
    private static byte[] ipcCompressedWithoutValidity() throws IOException {
        CompressionCodec zstd = CommonsCompressionFactory.INSTANCE.createCodec(CodecType.ZSTD);
        CompressionCodec.Factory omitValidity = new CompressionCodec.Factory() {
            @Override
            public CompressionCodec createCodec(CodecType codecType) {
                return new CompressionCodec() {
                    // Int vectors expose their validity buffer first, then their data buffer.
                    private int buffers;

                    @Override
                    public ArrowBuf compress(BufferAllocator allocator, ArrowBuf buffer) {
                        if (buffers++ % 2 == 0) {
                            buffer.close();
                            return allocator.getEmpty();
                        }
                        return zstd.compress(allocator, buffer);
                    }

                    @Override
                    public ArrowBuf decompress(BufferAllocator allocator, ArrowBuf buffer) {
                        return zstd.decompress(allocator, buffer);
                    }

                    @Override
                    public CodecType getCodecType() {
                        return CodecType.ZSTD;
                    }
                };
            }

            @Override
            public CompressionCodec createCodec(CodecType codecType, int compressionLevel) {
                return createCodec(codecType);
            }
        };

        try (BufferAllocator allocator = new RootAllocator();
             IntVector sequence = new IntVector("sequence", allocator);
             IntVector noise = new IntVector("noise", allocator)) {
            Random random = new Random(42);
            sequence.allocateNew(ROWS);
            noise.allocateNew(ROWS);
            for (int i = 0; i < ROWS; i++) {
                sequence.set(i, i);
                noise.set(i, random.nextInt());
            }
            sequence.setValueCount(ROWS);
            noise.setValueCount(ROWS);

            ByteArrayOutputStream out = new ByteArrayOutputStream();
            try (VectorSchemaRoot root = new VectorSchemaRoot(
                         List.of(sequence.getField(), noise.getField()), List.of(sequence, noise), ROWS);
                 ArrowStreamWriter writer = new ArrowStreamWriter(root, null, Channels.newChannel(out),
                         IpcOption.DEFAULT, omitValidity, CodecType.ZSTD)) {
                writer.start();
                writer.writeBatch();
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
