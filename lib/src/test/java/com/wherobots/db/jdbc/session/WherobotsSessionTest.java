package com.wherobots.db.jdbc.session;

import com.fasterxml.jackson.core.type.TypeReference;
import com.wherobots.db.jdbc.WherobotsJdbcConnection;
import com.wherobots.db.jdbc.internal.Frame;
import com.wherobots.db.jdbc.serde.JsonUtil;
import org.java_websocket.WebSocket;
import org.java_websocket.drafts.Draft;
import org.java_websocket.drafts.Draft_6455;
import org.java_websocket.enums.Opcode;
import org.java_websocket.exceptions.InvalidDataException;
import org.java_websocket.exceptions.LimitExceededException;
import org.java_websocket.framing.CloseFrame;
import org.java_websocket.framing.Framedata;
import org.java_websocket.framing.FramedataImpl1;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class WherobotsSessionTest {

    private static final int LIMIT = 1024;

    private MockServer server;
    private WherobotsSession session;

    @BeforeEach
    void startServer() throws Exception {
        server = new MockServer();
        server.start();
        assertTrue(server.started.await(5, TimeUnit.SECONDS));
    }

    @AfterEach
    void stopServer() throws Exception {
        if (session != null) {
            session.closeBlocking();
        }
        server.stop(1000);
    }

    @Test
    void rejectsSingleFrameAboveLimit() throws Exception {
        server.onRequest = conn -> conn.send(new byte[LIMIT + 1]);
        session = connect();

        assertClosedTooBig();
    }

    @Test
    void rejectsFragmentedMessageAboveLimitOnFinalFragment() throws Exception {
        server.onRequest = conn -> {
            int fragment = LIMIT / 4;
            for (int i = 0; i < 5; i++) {
                conn.sendFragmentedFrame(Opcode.BINARY, ByteBuffer.allocate(fragment), i == 4);
            }
        };
        session = connect();

        assertClosedTooBig();
    }

    @Test
    void rejectsFragmentedMessageAboveLimitBeforeFinalFragment() throws Exception {
        server.onRequest = conn -> {
            int fragment = LIMIT / 4;
            for (int i = 0; i < 5; i++) {
                conn.sendFragmentedFrame(Opcode.BINARY, ByteBuffer.allocate(fragment), false);
            }
        };
        session = connect();

        assertClosedTooBig();
        assertEquals(0, bufferedBytes(session.getConnection().getDraft()));
    }

    @Test
    void releasesBufferedFragmentsWhenMessageIsRejected() throws Exception {
        WherobotsSession.BoundedDraft draft = new WherobotsSession.BoundedDraft(LIMIT);
        int fragment = LIMIT / 4;
        draft.processFrame(null, fragment(Opcode.BINARY, fragment, false));
        for (int i = 0; i < 3; i++) {
            draft.processFrame(null, fragment(Opcode.CONTINUOUS, fragment, false));
        }
        assertEquals(LIMIT, bufferedBytes(draft));

        assertThrows(LimitExceededException.class,
                () -> draft.processFrame(null, fragment(Opcode.CONTINUOUS, fragment, false)));

        assertEquals(0, bufferedBytes(draft));
        assertEquals(0, draft.bufferedChunks());
    }

    @Test
    void releasesBufferedFragmentsOnReset() throws Exception {
        WherobotsSession.BoundedDraft draft = new WherobotsSession.BoundedDraft(LIMIT);
        draft.processFrame(null, fragment(Opcode.BINARY, LIMIT / 2, false));

        draft.reset();

        assertEquals(0, bufferedBytes(draft));
        assertEquals(0, draft.bufferedChunks());
        InvalidDataException error = assertThrows(InvalidDataException.class,
                () -> draft.processFrame(null, fragment(Opcode.CONTINUOUS, 1, true)));
        assertEquals(CloseFrame.PROTOCOL_ERROR, error.getCloseCode());
    }

    @Test
    void coalescesTinyFragmentsIntoBoundedChunks() throws Exception {
        int limit = 2 * WherobotsSession.BoundedDraft.CHUNK_BYTES + 1;
        WherobotsSession.BoundedDraft draft = new WherobotsSession.BoundedDraft(limit);
        draft.processFrame(null, fragment(Opcode.BINARY, 1, false));
        for (int i = 1; i < limit; i++) {
            draft.processFrame(null, fragment(Opcode.CONTINUOUS, 1, false));
        }

        assertEquals(limit, bufferedBytes(draft));
        assertEquals(3, draft.bufferedChunks());

        draft.reset();

        assertEquals(0, draft.bufferedChunks());
    }

    @Test
    void reassemblesMessageFromTinyFragments() throws Exception {
        byte[] payload = new byte[LIMIT];
        for (int i = 0; i < LIMIT; i++) {
            payload[i] = (byte) i;
        }
        server.onRequest = conn -> {
            for (int i = 0; i < LIMIT; i++) {
                conn.sendFragmentedFrame(Opcode.BINARY, ByteBuffer.wrap(payload, i, 1), i == LIMIT - 1);
            }
        };
        session = connect();

        assertArrayEquals(payload, nextFrame().bytes().array());
        assertEquals(0, ((WherobotsSession.BoundedDraft) session.getConnection().getDraft()).bufferedChunks());
    }

    @Test
    void reassemblesFragmentedTextMessage() throws Exception {
        String text = "{\"kind\": \"état\"}";
        byte[] payload = text.getBytes(StandardCharsets.UTF_8);
        int split = text.indexOf('é') + 1;
        server.onRequest = conn -> {
            conn.sendFragmentedFrame(Opcode.TEXT, ByteBuffer.wrap(payload, 0, split), false);
            conn.sendFragmentedFrame(Opcode.TEXT, ByteBuffer.wrap(payload, split, payload.length - split), true);
        };
        session = connect();

        assertEquals(text, nextFrame().s());
        assertTrue(session.isOpen());
    }

    @Test
    void rejectsFragmentedTextMessageWithInvalidUtf8() throws Exception {
        server.onRequest = conn -> {
            conn.sendFragmentedFrame(Opcode.TEXT, ByteBuffer.wrap("{}".getBytes(StandardCharsets.UTF_8)), false);
            conn.sendFragmentedFrame(Opcode.TEXT, ByteBuffer.wrap(new byte[] {(byte) 0xff}), true);
        };
        session = connect();

        assertThrows(InvalidDataException.class, nextFrame()::get);
        assertEquals(CloseFrame.NO_UTF8, server.closeCode.get(5, TimeUnit.SECONDS));
    }

    @Test
    void acceptsMessageAtLimit() throws Exception {
        byte[] payload = new byte[LIMIT];
        payload[LIMIT - 1] = 42;
        server.onRequest = conn -> {
            int half = LIMIT / 2;
            conn.sendFragmentedFrame(Opcode.BINARY, ByteBuffer.wrap(payload, 0, half), false);
            conn.sendFragmentedFrame(Opcode.BINARY, ByteBuffer.wrap(payload, half, half), true);
        };
        session = connect();

        Frame frame = nextFrame();
        assertTrue(session.isOpen());
        assertArrayEquals(payload, frame.bytes().array());
    }

    @Test
    void acceptsConsecutiveFragmentedMessagesWithinLimit() throws Exception {
        server.onRequest = conn -> {
            int fragment = LIMIT / 2;
            for (int message = 0; message < 2; message++) {
                conn.sendFragmentedFrame(Opcode.BINARY, ByteBuffer.allocate(fragment), false);
                conn.sendFragmentedFrame(Opcode.BINARY, ByteBuffer.allocate(fragment), true);
            }
        };
        session = connect();

        assertEquals(LIMIT, nextFrame().bytes().remaining());
        assertEquals(LIMIT, nextFrame().bytes().remaining());
        assertTrue(session.isOpen());
    }

    @Test
    void iteratesQueuedFramesInOrderThenCloseReason() throws Exception {
        server.onRequest = conn -> {
            conn.send("1");
            conn.send("2");
            conn.send("3");
            conn.close(CloseFrame.NORMAL, "done");
        };
        session = connect();

        List<Frame> frames = new ArrayList<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (frames.isEmpty() || frames.get(frames.size() - 1).error() == null) {
            assertTrue(System.nanoTime() < deadline, "Close reason not received");
            for (Frame frame : session) {
                frames.add(frame);
            }
            Thread.sleep(10);
        }

        assertEquals(List.of("1", "2", "3"), frames.subList(0, 3).stream().map(Frame::s).toList());
        assertEquals(4, frames.size());
        IOException error = assertThrows(IOException.class, frames.get(3)::get);
        assertTrue(error.getMessage().contains(String.valueOf(CloseFrame.NORMAL)), error.getMessage());

        Iterator<Frame> afterClose = session.iterator();
        assertSame(frames.get(3), afterClose.next());
        assertFalse(afterClose.hasNext());
    }

    @Test
    void reconnectedSessionReportsItsOwnCloseReason() throws Exception {
        server.onRequest = conn -> conn.close(CloseFrame.NORMAL, "first");
        session = connect();
        assertCloseReason(nextFrame(), "first");

        assertTrue(session.reconnectBlocking());

        assertTrue(session.isOpen());
        assertNull(session.poll());
        assertFalse(session.iterator().hasNext());

        server.onRequest = conn -> conn.close(CloseFrame.NORMAL, "second");
        session.send("{}");
        assertCloseReason(nextFrame(), "second");
    }

    @Test
    void reconnectDropsMessagesLeftByPreviousConnection() throws Exception {
        server.onRequest = conn -> {
            conn.send("stale");
            conn.close(CloseFrame.NORMAL, "first");
        };
        session = connect();
        assertEquals(CloseFrame.NORMAL, server.closeCode.get(5, TimeUnit.SECONDS));

        assertTrue(session.reconnectBlocking());

        assertNull(session.poll());
    }

    @Test
    void sizeLimitCloseWhileRequestingResultsFailsPendingQueryWithCloseReason() throws Exception {
        server.onRequest = conn -> {
            Map<String, Object> request = JsonUtil.deserialize(server.lastRequest, new TypeReference<>() {});
            if ("execute_sql".equals(request.get("kind"))) {
                conn.send(JsonUtil.serialize(Map.of(
                        "kind", "state_updated",
                        "execution_id", request.get("execution_id"),
                        "state", "succeeded")));
                conn.send(new byte[LIMIT + 1]);
            }
        };
        session = new WherobotsSession(URI.create("ws://127.0.0.1:" + server.getPort()), Map.of(), LIMIT) {
            @Override
            public void send(String text) {
                if (text.contains("retrieve_results")) {
                    awaitNotOpen(this);
                }
                super.send(text);
            }
        };
        Statement statement = new WherobotsJdbcConnection(session, new Properties()).createStatement();
        statement.setQueryTimeout(60);

        SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(10),
                () -> assertThrows(SQLException.class, () -> statement.execute("SELECT 1")));

        assertTrue(error.getMessage().contains(String.valueOf(CloseFrame.TOOBIG)), error.getMessage());
    }

    private static void awaitNotOpen(WherobotsSession session) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (session.isOpen() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
    }

    private static Framedata fragment(Opcode opcode, int size, boolean fin) {
        FramedataImpl1 frame = FramedataImpl1.get(opcode);
        frame.setFin(fin);
        frame.setPayload(ByteBuffer.allocate(size));
        return frame;
    }

    /**
     * Bytes held for an incomplete message, including any held by Draft_6455's own reassembly buffer.
     */
    @SuppressWarnings("unchecked")
    private static long bufferedBytes(Draft draft) throws ReflectiveOperationException {
        Field field = Draft_6455.class.getDeclaredField("byteBufferList");
        field.setAccessible(true);
        long held = 0;
        for (ByteBuffer buffer : (List<ByteBuffer>) field.get(draft)) {
            held += buffer.limit();
        }
        return held + ((WherobotsSession.BoundedDraft) draft).bufferedBytes();
    }

    private WherobotsSession connect() throws Exception {
        WherobotsSession connected =
                new WherobotsSession(URI.create("ws://127.0.0.1:" + server.getPort()), Map.of(), LIMIT);
        connected.send("{}");
        return connected;
    }

    private void assertClosedTooBig() throws Exception {
        Frame frame = nextFrame();
        IOException error = assertThrows(IOException.class, frame::get);
        assertTrue(error.getMessage().contains(String.valueOf(CloseFrame.TOOBIG)), error.getMessage());
        assertEquals(CloseFrame.TOOBIG, server.closeCode.get(5, TimeUnit.SECONDS));
    }

    private static void assertCloseReason(Frame frame, String reason) {
        IOException error = assertThrows(IOException.class, frame::get);
        assertTrue(error.getMessage().contains(reason), error.getMessage());
    }

    private Frame nextFrame() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            Frame frame = session.poll();
            if (frame != null) {
                return frame;
            }
            Thread.sleep(10);
        }
        return fail("No frame received");
    }

    private static final class MockServer extends WebSocketServer {
        final CountDownLatch started = new CountDownLatch(1);
        final CompletableFuture<Integer> closeCode = new CompletableFuture<>();
        volatile Consumer<WebSocket> onRequest = conn -> {};
        volatile String lastRequest;

        MockServer() {
            super(new InetSocketAddress("127.0.0.1", 0));
            setReuseAddr(true);
        }

        @Override
        public void onOpen(WebSocket conn, ClientHandshake handshake) {
        }

        @Override
        public void onClose(WebSocket conn, int code, String reason, boolean remote) {
            closeCode.complete(code);
        }

        @Override
        public void onMessage(WebSocket conn, String message) {
            lastRequest = message;
            onRequest.accept(conn);
        }

        @Override
        public void onError(WebSocket conn, Exception ex) {
        }

        @Override
        public void onStart() {
            started.countDown();
        }
    }
}
