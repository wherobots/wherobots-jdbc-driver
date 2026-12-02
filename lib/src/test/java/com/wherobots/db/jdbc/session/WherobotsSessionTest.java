package com.wherobots.db.jdbc.session;

import com.wherobots.db.jdbc.internal.Frame;
import org.java_websocket.WebSocket;
import org.java_websocket.enums.Opcode;
import org.java_websocket.framing.CloseFrame;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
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

    private Frame nextFrame() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            Iterator<Frame> iterator = session.iterator();
            if (iterator.hasNext()) {
                Frame frame = iterator.next();
                iterator.remove();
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
