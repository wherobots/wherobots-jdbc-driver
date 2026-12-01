package com.wherobots.db.jdbc;

import com.fasterxml.jackson.core.type.TypeReference;
import com.wherobots.db.jdbc.internal.ExecutionResult;
import com.wherobots.db.jdbc.internal.Query;
import com.wherobots.db.jdbc.models.Event;
import com.wherobots.db.jdbc.models.QueryState;
import com.wherobots.db.jdbc.serde.JsonUtil;
import com.wherobots.db.jdbc.session.WherobotsSession;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.java_websocket.exceptions.WebsocketNotConnectedException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
}
