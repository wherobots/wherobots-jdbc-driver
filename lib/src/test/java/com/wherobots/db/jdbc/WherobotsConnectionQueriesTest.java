package com.wherobots.db.jdbc;

import com.fasterxml.jackson.core.type.TypeReference;
import com.wherobots.db.DataCompression;
import com.wherobots.db.DataFormat;
import com.wherobots.db.jdbc.internal.ExecutionResult;
import com.wherobots.db.jdbc.internal.Frame;
import com.wherobots.db.jdbc.internal.Query;
import com.wherobots.db.jdbc.models.Event;
import com.wherobots.db.jdbc.models.QueryState;
import com.wherobots.db.jdbc.serde.ArrowUtil;
import com.wherobots.db.jdbc.serde.JsonUtil;
import com.wherobots.db.jdbc.session.WherobotsSession;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.java_websocket.exceptions.WebsocketNotConnectedException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class WherobotsConnectionQueriesTest {

    @Mock
    private WherobotsSession session;

    private WherobotsJdbcConnection connection;
    private Map<String, Query> queries;
    private Method handle;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws Exception {
        lenient().when(session.isClosed()).thenReturn(true);
        lenient().when(session.iterator()).thenReturn(Collections.emptyIterator());

        connection = new WherobotsJdbcConnection(session, new Properties());
        awaitEventLoop(connection);

        Field field = WherobotsJdbcConnection.class.getDeclaredField("queries");
        field.setAccessible(true);
        queries = (Map<String, Query>) field.get(connection);

        handle = WherobotsJdbcConnection.class.getDeclaredMethod("handle", Event.class);
        handle.setAccessible(true);
    }

    @Test
    void finishedQueriesAreNotRetained() throws Exception {
        AtomicInteger executions = new AtomicInteger();
        onRequest(request -> {
            String id = (String) request.get("execution_id");
            switch ((String) request.get("kind")) {
                case "execute_sql" -> {
                    switch (executions.getAndIncrement() % 3) {
                        case 0 -> deliver(stateUpdated(id, QueryState.succeeded));
                        case 1 -> {
                            deliver(stateUpdated(id, QueryState.failed));
                            deliver(error(id));
                        }
                        default -> deliver(stateUpdated(id, QueryState.cancelled));
                    }
                }
                case "retrieve_results" -> deliver(executionResult(id));
                default -> throw new IllegalStateException(request.toString());
            }
        });

        for (int i = 0; i < 3000; i++) {
            try (WherobotsStatement statement = new WherobotsStatement(connection)) {
                try {
                    statement.execute("SELECT " + i);
                } catch (SQLException expected) {
                    // failed queries surface their error event
                }
            }
        }

        assertTrue(queries.isEmpty(), queries.size() + " queries retained");
    }

    @Test
    void closingStatementReleasesUnfinishedQuery() throws Exception {
        WherobotsStatement statement = new WherobotsStatement(connection);
        statement.setQueryTimeout(0);

        assertThrows(SQLTimeoutException.class, () -> statement.execute("SELECT 1"));
        assertEquals(1, queries.size());

        statement.close();
        assertTrue(queries.isEmpty());
    }

    @Test
    void failedSendIsNotRetained() {
        doThrow(new WebsocketNotConnectedException()).when(session).send(anyString());

        assertThrows(WebsocketNotConnectedException.class,
                () -> new WherobotsStatement(connection).execute("SELECT 1"));
        assertTrue(queries.isEmpty());
    }

    @Test
    void closingConnectionFailsPendingQueries() throws Exception {
        WherobotsStatement statement = new WherobotsStatement(connection);
        CompletableFuture<Boolean> execution = CompletableFuture.supplyAsync(() -> {
            try {
                return statement.execute("SELECT 1");
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        });
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (queries.isEmpty()) {
            assertTrue(System.nanoTime() < deadline, "query was never registered");
            Thread.sleep(5);
        }

        connection.close();

        ExecutionException failure = assertThrows(ExecutionException.class, () -> execution.get(5, TimeUnit.SECONDS));
        SQLException error = assertInstanceOf(SQLException.class, failure.getCause().getCause());
        assertTrue(error.getMessage().contains("Connection closed"), error.getMessage());
        assertTrue(queries.isEmpty());
    }

    @Test
    void lateResultDoesNotBlockAndIsReleased() throws Exception {
        WherobotsStatement statement = new WherobotsStatement(connection);
        statement.onConnectionClosed(new SQLException("Connection closed"));
        ArrowStreamReader reader = mock(ArrowStreamReader.class);

        assertTimeoutPreemptively(Duration.ofSeconds(5),
                () -> statement.onExecutionResult(new ExecutionResult(reader, null, null)));
        verify(reader).close();
    }

    @Test
    void resultForClosedStatementIsReleased() throws Exception {
        WherobotsStatement statement = new WherobotsStatement(connection);
        statement.close();
        ArrowStreamReader reader = mock(ArrowStreamReader.class);

        statement.onExecutionResult(new ExecutionResult(reader, null, null));

        verify(reader).close();
    }

    @Test
    void eventsForReleasedQueriesAreIgnored() throws Exception {
        WherobotsStatement statement = new WherobotsStatement(connection);
        statement.setQueryTimeout(0);
        assertThrows(SQLTimeoutException.class, () -> statement.execute("SELECT 1"));
        String id = queries.keySet().iterator().next();
        statement.close();

        handle.invoke(connection, stateUpdated(id, QueryState.succeeded));

        assertTrue(queries.isEmpty());
        verify(session, never()).send(contains("retrieve_results"));
    }

    @Test
    void closedSessionFailsPendingQueryWithQueuedCloseReason() throws Exception {
        WherobotsSession closing = mock(WherobotsSession.class);
        CountDownLatch sent = new CountDownLatch(1);
        when(closing.isClosed()).thenAnswer(invocation -> sent.await(5, TimeUnit.SECONDS));
        doAnswer(invocation -> {
            sent.countDown();
            return null;
        }).when(closing).send(anyString());
        Frame closeFrame = new Frame(null, null, new IOException("WebSocket connection closed (1009: too big)"));
        when(closing.iterator()).thenReturn(new ArrayList<>(List.of(closeFrame)).iterator());
        WherobotsJdbcConnection closingConnection = new WherobotsJdbcConnection(closing, new Properties());

        SQLException error = executeUntilFailure(closingConnection);

        assertTrue(error.getMessage().contains("1009"), error.getMessage());
        awaitEventLoop(closingConnection);
        assertTrue(queriesOf(closingConnection).isEmpty());
    }

    @Test
    void closedSessionFailsPendingQueryWithNothingQueued() throws Exception {
        WherobotsSession closing = mock(WherobotsSession.class);
        CountDownLatch sent = new CountDownLatch(1);
        when(closing.isClosed()).thenAnswer(invocation -> sent.await(5, TimeUnit.SECONDS));
        doAnswer(invocation -> {
            sent.countDown();
            return null;
        }).when(closing).send(anyString());
        when(closing.iterator()).thenReturn(Collections.emptyIterator());
        WherobotsJdbcConnection closingConnection = new WherobotsJdbcConnection(closing, new Properties());

        SQLException error = executeUntilFailure(closingConnection);

        assertTrue(error.getMessage().contains("Connection closed"), error.getMessage());
        awaitEventLoop(closingConnection);
        assertTrue(queriesOf(closingConnection).isEmpty());
    }

    @Test
    void closingStatementWakesPendingExecute() throws Exception {
        CountDownLatch sent = new CountDownLatch(1);
        doAnswer(invocation -> {
            sent.countDown();
            return null;
        }).when(session).send(anyString());
        WherobotsStatement statement = new WherobotsStatement(connection);
        CompletableFuture<Boolean> execution = CompletableFuture.supplyAsync(() -> {
            try {
                return statement.execute("SELECT 1");
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        });
        assertTrue(sent.await(5, TimeUnit.SECONDS));

        statement.close();

        ExecutionException failure = assertThrows(ExecutionException.class, () -> execution.get(5, TimeUnit.SECONDS));
        SQLException error = assertInstanceOf(SQLException.class, failure.getCause().getCause());
        assertTrue(error.getMessage().contains("Statement closed"), error.getMessage());
        assertTrue(queries.isEmpty());
    }

    @Test
    void closingStatementDuringSendReleasesQuery() {
        WherobotsStatement statement = new WherobotsStatement(connection);
        onRequest(request -> {
            try {
                statement.close();
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        });

        SQLException error = assertThrows(SQLException.class, () -> statement.execute("SELECT 1"));

        assertTrue(error.getMessage().contains("Statement closed"), error.getMessage());
        assertTrue(queries.isEmpty());
    }

    @Test
    void resultQueuedBeforeCloseIsReleased() throws Exception {
        WherobotsStatement statement = new WherobotsStatement(connection);
        ArrowStreamReader reader = mock(ArrowStreamReader.class);
        onRequest(request -> {
            String id = (String) request.get("execution_id");
            ExecutionResult result = new ExecutionResult(reader, null, null);
            queries.remove(id);
            statement.onExecutionResult(result);
            try {
                statement.close();
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        });

        SQLException error = assertThrows(SQLException.class, () -> statement.execute("SELECT 1"));

        assertTrue(error.getMessage().contains("Statement closed"), error.getMessage());
        verify(reader).close();
    }

    @Test
    void resultArrivingAfterTimeoutIsReleased() throws Exception {
        Set<BufferAllocator> allocators = resultAllocators();
        WherobotsStatement statement = new WherobotsStatement(connection);
        statement.setQueryTimeout(0);
        assertThrows(SQLTimeoutException.class, () -> statement.execute("SELECT 1"));
        String id = queries.keySet().iterator().next();

        deliver(executionResult(id, arrowStream()));
        connection.close();

        assertEquals(allocators, resultAllocators());
    }

    @Test
    void resultArrivingAfterInterruptIsReleased() throws Exception {
        Set<BufferAllocator> allocators = resultAllocators();
        CompletableFuture<String> sent = new CompletableFuture<>();
        onRequest(request -> sent.complete((String) request.get("execution_id")));
        WherobotsStatement statement = new WherobotsStatement(connection);
        CompletableFuture<SQLException> failure = new CompletableFuture<>();
        Thread execution = new Thread(() -> {
            try {
                statement.execute("SELECT 1");
                failure.complete(null);
            } catch (SQLException e) {
                failure.complete(e);
            }
        });
        execution.start();
        String id = sent.get(5, TimeUnit.SECONDS);

        execution.interrupt();
        assertInstanceOf(SQLTimeoutException.class, failure.get(5, TimeUnit.SECONDS));
        deliver(executionResult(id, arrowStream()));
        connection.close();

        assertEquals(allocators, resultAllocators());
    }

    @Test
    void executingClosedStatementFails() throws Exception {
        WherobotsStatement statement = new WherobotsStatement(connection);
        statement.close();

        assertThrows(SQLException.class, () -> statement.execute("SELECT 1"));
        verify(session, never()).send(anyString());
        assertTrue(queries.isEmpty());
    }

    private static SQLException executeUntilFailure(WherobotsJdbcConnection connection) {
        WherobotsStatement statement = new WherobotsStatement(connection);
        statement.setQueryTimeout(10);
        CompletableFuture<Boolean> execution = CompletableFuture.supplyAsync(() -> {
            try {
                return statement.execute("SELECT 1");
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
        });
        ExecutionException failure = assertThrows(ExecutionException.class, () -> execution.get(5, TimeUnit.SECONDS));
        return assertInstanceOf(SQLException.class, failure.getCause().getCause());
    }

    static void awaitEventLoop(WherobotsJdbcConnection connection) throws Exception {
        Field field = WherobotsJdbcConnection.class.getDeclaredField("eventLoop");
        field.setAccessible(true);
        Thread eventLoop = (Thread) field.get(connection);
        eventLoop.join(TimeUnit.SECONDS.toMillis(5));
        assertFalse(eventLoop.isAlive(), "event loop did not exit");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Query> queriesOf(WherobotsJdbcConnection connection) throws Exception {
        Field field = WherobotsJdbcConnection.class.getDeclaredField("queries");
        field.setAccessible(true);
        return (Map<String, Query>) field.get(connection);
    }

    private void onRequest(Consumer<Map<String, Object>> responder) {
        doAnswer(invocation -> {
            responder.accept(JsonUtil.deserialize(invocation.getArgument(0), new TypeReference<>() {}));
            return null;
        }).when(session).send(anyString());
    }

    private void deliver(Event event) {
        try {
            handle.invoke(connection, event);
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    private static Event stateUpdated(String id, QueryState state) {
        Event.StateUpdatedEvent event = new Event.StateUpdatedEvent();
        event.kind = Event.STATE_UPDATED;
        event.executionId = id;
        event.state = state;
        return event;
    }

    private static Event error(String id) {
        Event.ErrorEvent event = new Event.ErrorEvent();
        event.kind = Event.ERROR;
        event.executionId = id;
        event.message = "boom";
        return event;
    }

    private static Event executionResult(String id) {
        Event.ExecutionResultEvent event = new Event.ExecutionResultEvent();
        event.kind = Event.EXECUTION_RESULT;
        event.executionId = id;
        event.state = QueryState.succeeded;
        return event;
    }

    private static Event executionResult(String id, byte[] arrow) {
        Event.ExecutionResultEvent event = (Event.ExecutionResultEvent) executionResult(id);
        event.results = new Event.Results();
        event.results.resultBytes = arrow;
        event.results.compression = DataCompression.none;
        event.results.format = DataFormat.arrow;
        return event;
    }

    private static byte[] arrowStream() throws IOException {
        try (BufferAllocator allocator = new RootAllocator();
             IntVector values = new IntVector("value", allocator)) {
            values.allocateNew(1);
            values.set(0, 42);
            values.setValueCount(1);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            try (VectorSchemaRoot root = new VectorSchemaRoot(List.of(values.getField()), List.of(values), 1);
                 ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out)) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            return out.toByteArray();
        }
    }

    private static Set<BufferAllocator> resultAllocators() throws ReflectiveOperationException {
        Method root = ArrowUtil.class.getDeclaredMethod("rootAllocator");
        root.setAccessible(true);
        return new HashSet<>(((BufferAllocator) root.invoke(null)).getChildAllocators());
    }
}
