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
import org.java_websocket.handshake.ServerHandshake;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

/**
 * A WebSocket connection to a running Wherobots SQL Session instance.
 * <p>
 * This class wraps a WebSocket connection to a Wherobots SQL Session server and presents itself as an iterable of
 * {@link Frame} messages.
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
        this.forward(new Frame(null, null, new IOException(message)));
    }

    @Override
    public void onError(Exception e) {
        this.forward(new Frame(null, null, e));
    }

    @Override
    public void send(String text) {
        logger.debug("> {}", text);
        super.send(text);
    }

    @Override
    public Iterator<Frame> iterator() {
        return this.queue.iterator();
    }

    /**
     * Draft_6455 checks a fragmented message against the size limit only on its first and final fragments, so the
     * fragments in between are buffered without bound. This checks the running size before each one is buffered.
     */
    static final class BoundedDraft extends Draft_6455 {
        private long fragmentedBytes;

        BoundedDraft(int maxMessageSizeBytes) {
            super(Collections.emptyList(), maxMessageSizeBytes);
        }

        @Override
        public void processFrame(WebSocketImpl webSocket, Framedata frame) throws InvalidDataException {
            Opcode opcode = frame.getOpcode();
            boolean continuation = opcode == Opcode.CONTINUOUS;
            if (continuation || (!frame.isFin() && (opcode == Opcode.TEXT || opcode == Opcode.BINARY))) {
                long total = (continuation ? fragmentedBytes : 0) + frame.getPayloadData().remaining();
                if (total > getMaxFrameSize()) {
                    fragmentedBytes = 0;
                    throw new LimitExceededException(getMaxFrameSize());
                }
                fragmentedBytes = frame.isFin() ? 0 : total;
            }
            super.processFrame(webSocket, frame);
        }

        @Override
        public void reset() {
            super.reset();
            fragmentedBytes = 0;
        }

        @Override
        public Draft copyInstance() {
            return new BoundedDraft(getMaxFrameSize());
        }
    }
}
