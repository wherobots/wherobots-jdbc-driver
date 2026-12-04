package com.wherobots.db.jdbc;

import com.wherobots.db.jdbc.internal.ExecutionResult;
import com.wherobots.db.jdbc.models.Store;
import com.wherobots.db.jdbc.models.StoreResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTimeoutException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

public class WherobotsStatement implements Statement {

    private static final Logger logger = LoggerFactory.getLogger(WherobotsStatement.class);

    public static final int DEFAULT_QUERY_TIMEOUT_SECONDS = 300;

    private final BlockingQueue<ExecutionResult> queue;
    private final WherobotsJdbcConnection connection;
    // Makes execute()'s publication of a result set atomic with close()'s check of closed.
    private final Object lock = new Object();

    private int timeoutSeconds = DEFAULT_QUERY_TIMEOUT_SECONDS;
    private int maxRows = 0;

    private volatile String executionId;
    private ResultSet results;
    private int updateCount = -1;

    private boolean closeOnCompletion = false;
    private volatile boolean closed = false;
    // Set once execute() stops waiting for a result (timeout or interrupt); no result is accepted after that.
    private volatile boolean handoffEnded = false;

    // Store configuration and result
    private Store store;
    private StoreResult storeResult;

    public WherobotsStatement(WherobotsJdbcConnection connection) {
        this.connection = connection;
        this.queue = new ArrayBlockingQueue<>(1);
    }

    /**
     * Hands the final result to {@link #execute}. Never blocks the connection's event loop: a result that cannot be
     * read, because the statement is closed, execute() stopped waiting, or a result is already queued, is discarded.
     */
    void onExecutionResult(ExecutionResult result) {
        if (!acceptsResult() || !this.queue.offer(result)) {
            discard(result);
        } else if (!acceptsResult() && this.queue.remove(result)) {
            // close() or endHandoff() ran between the check and the offer, so nothing will read this result.
            discard(result);
        }
    }

    private boolean acceptsResult() {
        return !this.closed && !this.handoffEnded;
    }

    /**
     * Stops accepting a result once execute() gives up waiting, and releases one that arrived in the meantime.
     * Paired with the re-check in {@link #onExecutionResult}: whichever side runs second sees the other's write.
     */
    private void endHandoff() {
        this.handoffEnded = true;
        discardUnread();
    }

    void onConnectionClosed(SQLException error) {
        // If a result is already queued, the caller gets that one instead.
        this.queue.offer(new ExecutionResult(null, error, null));
    }

    private void discardUnread() {
        ExecutionResult unread = this.queue.poll();
        if (unread != null) {
            discard(unread);
        }
    }

    private static void discard(ExecutionResult result) {
        if (result.result() != null) {
            try {
                result.result().close();
            } catch (IOException | RuntimeException e) {
                logger.warn("Failed to release unread query result", e);
            }
        }
    }

    // ==================== Store Configuration (Wherobots extension) ====================

    /**
     * Set the store configuration for this statement.
     * <p>
     * When configured, query results will be stored to cloud storage and the
     * result URI can be retrieved via {@link #getStoreResult()} after execution.
     * <p>
     * This is a Wherobots-specific extension. Access via {@code statement.unwrap(WherobotsStatement.class)}.
     *
     * @param store the store configuration
     */
    public void setStore(Store store) {
        this.store = store;
    }

    /**
     * Get the store configuration for this statement.
     *
     * @return the store configuration, or null if not configured
     */
    public Store getStore() {
        return this.store;
    }

    /**
     * Get the result of storing query results to cloud storage.
     * <p>
     * This method returns the URI (or presigned URL) and size of the stored result
     * after a query has been executed with store configuration.
     * <p>
     * This is a Wherobots-specific extension. Access via {@code statement.unwrap(WherobotsStatement.class)}.
     *
     * @return the store result containing the URI and size, or null if the query
     *         was not configured to store results or has not been executed yet
     */
    public StoreResult getStoreResult() {
        return this.storeResult;
    }

    // ==================== JDBC Statement Implementation ====================

    @Override
    public ResultSet executeQuery(String sql) throws SQLException {
        boolean result = execute(sql);
        if (result) {
            return getResultSet();
        }
        throw new IllegalStateException();
    }

    @Override
    public int executeUpdate(String sql) throws SQLException {
        boolean result = execute(sql);
        if (!result) {
            return getUpdateCount();
        }
        throw new IllegalStateException();
    }

    @Override
    public void close() throws SQLException {
        ResultSet results;
        synchronized (this.lock) {
            if (this.closed) {
                return;
            }
            this.closed = true;
            results = this.results;
        }
        if (this.executionId != null) {
            this.connection.release(this.executionId);
        }
        // Release any result nobody will read, and wake an execute() still waiting so it fails now instead of
        // waiting out its timeout. A result may land between the drain and the offer, hence the retry.
        ExecutionResult closedSignal = new ExecutionResult(null, new SQLException("Statement closed"), null);
        do {
            discardUnread();
        } while (!this.queue.offer(closedSignal));
        if (results != null) {
            results.close();
        }
    }

    @Override
    public int getMaxFieldSize() {
        return 0;
    }

    @Override
    public void setMaxFieldSize(int max) throws SQLException {
        // Ignored
    }

    @Override
    public int getMaxRows() {
        return this.maxRows;
    }

    @Override
    public void setMaxRows(int max) {
        if (max < 0) {
            throw new IllegalArgumentException("Invalid maxRows value");
        }

        this.maxRows = max;
    }

    @Override
    public void setEscapeProcessing(boolean enable) throws SQLException {
        if (enable) {
            throw new SQLFeatureNotSupportedException("setEscapeProcessing: escape processing is not supported");
        }
    }

    @Override
    public int getQueryTimeout() {
        return this.timeoutSeconds;
    }

    @Override
    public void setQueryTimeout(int seconds) {
        if (seconds < 0) {
            throw new IllegalArgumentException("Invalid queryTimeout value");
        }

        this.timeoutSeconds = seconds;
    }

    @Override
    public void cancel() throws SQLException {
        if (this.executionId != null) {
            this.connection.cancel(this.executionId);
        }
    }

    @Override
    public SQLWarning getWarnings() {
        return null;
    }

    @Override
    public void clearWarnings() {
    }

    @Override
    public void setCursorName(String name) {
        // No-op
    }

    @Override
    public boolean execute(String sql) throws SQLException {
        if (this.closed) {
            throw new SQLException("Statement closed");
        }
        if (this.executionId != null) {
            throw new IllegalStateException("This statement has already been executed");
        }

        this.executionId = this.connection.execute(sql, this, this.store);
        if (this.closed) {
            // close() ran before the execution id was known, so it could not release the query.
            this.connection.release(this.executionId);
            throw new SQLException("Statement closed");
        }

        try {
            ExecutionResult result = this.queue.poll(this.timeoutSeconds, TimeUnit.SECONDS);
            if (result == null) {
                endHandoff();
                throw new SQLTimeoutException(
                        String.format("No results received after %d second(s)", this.timeoutSeconds));
            }

            if (result.error() != null) {
                throw new SQLException(result.error());
            }

            // Capture store result if present
            this.storeResult = result.storeResult();

            if (result.result() == null) {
                return false;
            }

            synchronized (this.lock) {
                if (this.closed) {
                    discard(result);
                    throw new SQLException("Statement closed");
                }
                // TODO: differentiate between queries and insert/update/delete results
                this.results = new WherobotsResultSet(this, result.result());
            }
            return true;
        } catch (InterruptedException e) {
            endHandoff();
        } catch (IOException e) {
            throw new SQLException(e);
        }

        throw new SQLTimeoutException();
    }

    @Override
    public ResultSet getResultSet() {
        return this.results;
    }

    @Override
    public int getUpdateCount() {
        return this.updateCount;
    }

    @Override
    public boolean getMoreResults() throws SQLException {
        if (this.results != null) {
            this.results.close();
            if (this.closeOnCompletion) {
                close();
            }
        }
        return false;
    }

    @Override
    public void setFetchDirection(int direction) throws SQLException {
        // Ignored
    }

    @Override
    public int getFetchDirection() {
        return ResultSet.FETCH_FORWARD;
    }

    @Override
    public void setFetchSize(int rows) throws SQLException {
        // Ignored
    }

    @Override
    public int getFetchSize() {
        return 0;
    }

    @Override
    public int getResultSetConcurrency() {
        return ResultSet.CONCUR_READ_ONLY;
    }

    @Override
    public int getResultSetType() {
        return ResultSet.TYPE_FORWARD_ONLY;
    }

    @Override
    public void addBatch(String sql) throws SQLException {
        throw new SQLFeatureNotSupportedException("Batches are not supported");
    }

    @Override
    public void clearBatch() throws SQLException {
        throw new SQLFeatureNotSupportedException("Batches are not supported");
    }

    @Override
    public int[] executeBatch() throws SQLException {
        throw new SQLFeatureNotSupportedException("Batches are not supported");
    }

    @Override
    public Connection getConnection() {
        return this.connection;
    }

    @Override
    public boolean getMoreResults(int current) throws SQLException {
        return getMoreResults();
    }

    @Override
    public ResultSet getGeneratedKeys() {
        return null;
    }

    @Override
    public int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public int executeUpdate(String sql, int[] columnIndexes) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public int executeUpdate(String sql, String[] columnNames) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public boolean execute(String sql, int autoGeneratedKeys) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public boolean execute(String sql, int[] columnIndexes) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public boolean execute(String sql, String[] columnNames) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public int getResultSetHoldability() throws SQLException {
        throw new SQLFeatureNotSupportedException("Cursor holdability is not supported");
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void setPoolable(boolean poolable) throws SQLException {
        // Ignored
    }

    @Override
    public boolean isPoolable() {
        return false;
    }

    @Override
    public void closeOnCompletion() throws SQLException {
        this.closeOnCompletion = true;
    }

    @Override
    public boolean isCloseOnCompletion() {
        return closeOnCompletion;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T unwrap(Class<T> iface) throws SQLException {
        if (isWrapperFor(iface)) {
            return (T) this;
        }
        throw new SQLException("Cannot unwrap to " + iface.getName());
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) throws SQLException {
        return iface != null && iface.isAssignableFrom(getClass());
    }
}
