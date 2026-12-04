package com.wherobots.db.jdbc.session;

import com.wherobots.db.jdbc.internal.Frame;
import org.java_websocket.WebSocketImpl;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.drafts.Draft;
import org.java_websocket.drafts.Draft_6455;
import org.java_websocket.enums.Opcode;
import org.java_websocket.exceptions.InvalidDataException;
import org.java_websocket.exceptions.LimitExceededException;
import org.java_websocket.framing.CloseFrame;
import org.java_websocket.framing.Framedata;
import org.java_websocket.framing.FramedataImpl1;
import org.java_websocket.handshake.ServerHandshake;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A WebSocket connection to a running Wherobots SQL Session instance.
 * <p>
 * This class wraps a WebSocket connection to a Wherobots SQL Session server and hands out inbound messages as
 * {@link Frame}s through {@link #poll()}, or presents itself as an iterable of them.
 * </p>
 *
 * @author mpetazzoni
 */
public class WherobotsSession extends WebSocketClient implements Iterable<Frame>, Closeable {

    public static final Logger logger = LoggerFactory.getLogger(WherobotsSession.class);

    /**
     * Default upper bound, in bytes, on a single inbound WebSocket frame and on a message reassembled from fragments.
     */
    public static final int DEFAULT_MAX_MESSAGE_SIZE_BYTES = 100 * 1024 * 1024;

    private final BlockingQueue<Frame> queue;
    private final AtomicReference<Frame> terminal = new AtomicReference<>();

    public WherobotsSession(URI uri, Map<String, String> headers) throws IOException, InterruptedException {
        this(uri, headers, DEFAULT_MAX_MESSAGE_SIZE_BYTES);
    }

    /**
     * @param maxMessageSizeBytes largest inbound frame or reassembled message accepted; anything larger closes the
     *                            connection with a protocol error (close code 1009) instead of being buffered.
     */
    public WherobotsSession(URI uri, Map<String, String> headers, int maxMessageSizeBytes)
            throws IOException, InterruptedException {
        super(uri, new BoundedDraft(maxMessageSizeBytes), headers);
        this.queue = new ArrayBlockingQueue<>(1);
        if (!this.connectBlocking()) {
            throw new IOException("Failed to connect to SQL Session!");
        }
    }

    @Override
    public void onOpen(ServerHandshake serverHandshake) {
        logger.info("WebSocket connection opened.");
        // A reconnect reuses this session: drop what the previous connection left behind, so callers see only this
        // connection's messages and, once it ends, its own close reason.
        this.queue.clear();
        this.terminal.set(null);
    }

    private void forward(Frame message) {
        try {
            this.queue.put(message);
        } catch (InterruptedException e) {
            logger.warn("Interrupted while handling inbound message");
            this.close(CloseFrame.UNEXPECTED_CONDITION);
        }
    }

    @Override
    public void onMessage(String s) {
        logger.debug("< {}", s);
        this.forward(new Frame(s, null, null));
    }

    @Override
    public void onMessage(ByteBuffer bytes) {
        logger.debug("< {} bytes", bytes.remaining());
        this.forward(new Frame(null, bytes, null));
    }

    @Override
    public void onClose(int code, String reason, boolean byHost) {
        logger.info("WebSocket connection closed ({}: {}).", code, reason);
        String message = String.format("WebSocket connection closed (%d: %s)", code, reason);
        if (code == CloseFrame.TOOBIG) {
            message += "; raise the maxMessageSizeBytes connection property to accept larger results";
        }
        this.terminate(new Frame(null, null, new IOException(message)));
    }

    @Override
    public void onError(Exception e) {
        this.terminate(new Frame(null, null, e));
    }

    /**
     * Records why the connection ended without blocking: the client can call onClose and onError while holding the
     * connection's lock, which close() also needs, so waiting here for the consumer to make room could deadlock it.
     * The first reason recorded wins.
     */
    private void terminate(Frame reason) {
        this.terminal.compareAndSet(null, reason);
    }

    @Override
    public void send(String text) {
        logger.debug("> {}", text);
        super.send(text);
    }

    /**
     * Takes the next inbound message, or returns null if none is waiting. Once the connection has failed or closed
     * and every message received before that has been taken, returns the frame carrying the reason instead.
     */
    public Frame poll() {
        // Read the reason first: any message received before it was recorded is then already queued.
        Frame reason = this.terminal.get();
        Frame message = this.queue.poll();
        return message != null ? message : reason;
    }

    /**
     * Iterates over the inbound messages waiting right now, without blocking: {@code hasNext()} returns false once
     * none is queued. {@code hasNext()} already takes the message from the session, so an iterator should be drained
     * rather than abandoned, and not used alongside {@link #poll()}; {@code remove()} has nothing left to do. Once the
     * connection has failed or closed, the frame carrying the reason comes last and ends the iteration; a new
     * iterator, like {@link #poll()}, returns that frame again.
     */
    @Override
    public Iterator<Frame> iterator() {
        return new Iterator<>() {
            private Frame next;
            private boolean ended;
            private boolean removable;

            @Override
            public boolean hasNext() {
                if (this.next == null && !this.ended) {
                    this.next = poll();
                    this.ended = this.next != null && this.next == terminal.get();
                }
                return this.next != null;
            }

            @Override
            public Frame next() {
                if (!this.hasNext()) {
                    throw new NoSuchElementException();
                }
                Frame frame = this.next;
                this.next = null;
                this.removable = true;
                return frame;
            }

            @Override
            public void remove() {
                if (!this.removable) {
                    throw new IllegalStateException();
                }
                this.removable = false;
            }
        };
    }

    /**
     * Draft_6455 checks a fragmented message against the size limit only on its first and final fragments, so the
     * fragments in between are buffered without bound, and it keeps the buffered fragments after rejecting a message.
     * This reassembles fragmented messages itself, checking the running size before each fragment is buffered and
     * dropping the buffered data on rejection or reset, and hands only whole messages to Draft_6455.
     * <p>
     * Fragment payloads are copied into chunks of at most {@link #CHUNK_BYTES} instead of keeping each fragment's own
     * buffer, since many tiny fragments would otherwise cost far more heap than their payload.
     * </p>
     */
    static final class BoundedDraft extends Draft_6455 {
        static final int CHUNK_BYTES = 64 * 1024;

        private final Object lock = new Object();
        private List<ByteBuffer> chunks = new ArrayList<>();
        private Opcode fragmentedOpcode;
        private long fragmentedBytes;

        BoundedDraft(int maxMessageSizeBytes) {
            super(Collections.emptyList(), maxMessageSizeBytes);
        }

        @Override
        public void processFrame(WebSocketImpl webSocket, Framedata frame) throws InvalidDataException {
            Framedata message = reassemble(frame);
            if (message != null) {
                super.processFrame(webSocket, message);
            }
        }

        /**
         * Returns the frame to process, the whole message once its final fragment arrives, or null while a fragmented
         * message is still incomplete. Guarded because the connection may reset the draft from another thread.
         */
        private Framedata reassemble(Framedata frame) throws InvalidDataException {
            Opcode opcode = frame.getOpcode();
            boolean data = opcode == Opcode.TEXT || opcode == Opcode.BINARY;
            boolean starts = data && !frame.isFin();
            synchronized (lock) {
                if (opcode != Opcode.CONTINUOUS && !starts) {
                    if (data && fragmentedOpcode != null) {
                        throw protocolError("Continuous frame sequence not completed.");
                    }
                    return frame;
                }
                if (starts && fragmentedOpcode != null) {
                    throw protocolError("Previous continuous frame sequence not completed.");
                }
                if (!starts && fragmentedOpcode == null) {
                    throw protocolError("Continuous frame sequence was not started.");
                }

                ByteBuffer payload = frame.getPayloadData();
                long total = fragmentedBytes + payload.remaining();
                if (total > getMaxFrameSize()) {
                    discardFragments();
                    throw new LimitExceededException(getMaxFrameSize());
                }
                if (starts) {
                    fragmentedOpcode = opcode;
                }
                append(payload);
                fragmentedBytes = total;
                if (!frame.isFin()) {
                    return null;
                }

                ByteBuffer payloads = ByteBuffer.allocate((int) total);
                for (ByteBuffer chunk : chunks) {
                    payloads.put(chunk.flip());
                }
                payloads.flip();
                FramedataImpl1 whole = FramedataImpl1.get(fragmentedOpcode);
                whole.setFin(true);
                whole.setPayload(payloads);
                discardFragments();
                return whole;
            }
        }

        /**
         * Copies a fragment's payload into the chunks, filling the last one before allocating another. The caller has
         * already checked that the message stays within the size limit.
         */
        private void append(ByteBuffer payload) {
            long written = fragmentedBytes;
            while (payload.hasRemaining()) {
                ByteBuffer last = chunks.isEmpty() ? null : chunks.get(chunks.size() - 1);
                if (last == null || !last.hasRemaining()) {
                    // Every chunk is full here, so capping the new one at the bytes left under the limit keeps the
                    // chunks' total capacity within it.
                    last = ByteBuffer.allocate((int) Math.min(CHUNK_BYTES, getMaxFrameSize() - written));
                    chunks.add(last);
                }
                int count = Math.min(last.remaining(), payload.remaining());
                last.put(payload.slice(payload.position(), count));
                payload.position(payload.position() + count);
                written += count;
            }
        }

        @Override
        public void reset() {
            super.reset();
            synchronized (lock) {
                discardFragments();
            }
        }

        long bufferedBytes() {
            synchronized (lock) {
                return fragmentedBytes;
            }
        }

        int bufferedChunks() {
            synchronized (lock) {
                return chunks.size();
            }
        }

        private InvalidDataException protocolError(String message) {
            discardFragments();
            return new InvalidDataException(CloseFrame.PROTOCOL_ERROR, message);
        }

        private void discardFragments() {
            // A new list, so the old one's backing array is released too.
            chunks = new ArrayList<>();
            fragmentedOpcode = null;
            fragmentedBytes = 0;
        }

        @Override
        public Draft copyInstance() {
            return new BoundedDraft(getMaxFrameSize());
        }
    }
}
