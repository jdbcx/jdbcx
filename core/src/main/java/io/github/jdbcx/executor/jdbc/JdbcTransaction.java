/*
 * Copyright 2022-2026, Zhichun Wu
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.jdbcx.executor.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import io.github.jdbcx.Logger;
import io.github.jdbcx.LoggerFactory;
import io.github.jdbcx.Threads;
import io.github.jdbcx.Utils;

/**
 * Owns the JDBC transaction for one query scope. It performs at most one
 * terminal commit or rollback and closes the connection afterwards.
 */
public final class JdbcTransaction implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(JdbcTransaction.class);

    @FunctionalInterface
    public interface Cancellable {
        void cancel();
    }

    @FunctionalInterface
    public interface TimeoutScheduler {
        Cancellable schedule(Runnable task, long delayMillis);
    }

    private static final class DefaultTimeoutScheduler implements TimeoutScheduler {
        private static final ScheduledExecutorService SCHEDULER;
        private static final ExecutorService WORKER;

        static {
            final ScheduledExecutorService scheduler = Threads
                    .newSingleThreadScheduler("JdbcxTransactionTimeout-");
            if (scheduler instanceof ScheduledThreadPoolExecutor) {
                ((ScheduledThreadPoolExecutor) scheduler).setRemoveOnCancelPolicy(true);
            }
            SCHEDULER = scheduler;
            WORKER = Threads.newCachedPool("JdbcxTransactionTimeoutWorker-", 60000L);
        }

        @Override
        public Cancellable schedule(Runnable task, long delayMillis) {
            final ScheduledFuture<?> future = SCHEDULER.schedule(() -> WORKER.execute(task), delayMillis,
                    TimeUnit.MILLISECONDS);
            return () -> future.cancel(false);
        }
    }

    private static final class SchedulerHolder {
        private static final TimeoutScheduler INSTANCE = new DefaultTimeoutScheduler();
    }

    public static JdbcTransaction begin(Connection conn, Boolean readOnly, long timeoutMillis) throws SQLException {
        return begin(conn, readOnly, timeoutMillis, SchedulerHolder.INSTANCE, null);
    }

    public static JdbcTransaction begin(Connection conn, Boolean readOnly, long timeoutMillis, Runnable onTimeout)
            throws SQLException {
        return begin(conn, readOnly, timeoutMillis, SchedulerHolder.INSTANCE, onTimeout, null);
    }

    public static JdbcTransaction begin(Connection conn, Boolean readOnly, long timeoutMillis, Runnable onTimeout,
            Consumer<Connection> discarder) throws SQLException {
        return begin(conn, readOnly, timeoutMillis, SchedulerHolder.INSTANCE, onTimeout, discarder);
    }

    static JdbcTransaction begin(Connection conn, Boolean readOnly, long timeoutMillis, TimeoutScheduler scheduler,
            Runnable onTimeout) throws SQLException {
        return begin(conn, readOnly, timeoutMillis, scheduler, onTimeout, null);
    }

    static JdbcTransaction begin(Connection conn, Boolean readOnly, long timeoutMillis, TimeoutScheduler scheduler,
            Runnable onTimeout, Consumer<Connection> discarder) throws SQLException {
        if (conn == null) {
            throw new SQLException("Non-null connection is required");
        }
        try {
            if (readOnly != null) {
                conn.setReadOnly(readOnly.booleanValue());
            }
            conn.setAutoCommit(false);
        } catch (SQLException e) {
            Utils.closeQuietly(conn);
            throw e;
        }

        final JdbcTransaction tx = new JdbcTransaction(conn, onTimeout, discarder);
        if (timeoutMillis > 0L) {
            try {
                final TimeoutScheduler s = scheduler != null ? scheduler : SchedulerHolder.INSTANCE;
                tx.timeoutTask = s.schedule(tx::onTimeoutFired, timeoutMillis);
            } catch (RuntimeException e) {
                tx.rollback();
                final SQLException ex = new SQLException("Failed to schedule transaction timeout", e);
                throw ex;
            }
        }
        return tx;
    }

    private final Connection connection;
    private final Runnable onTimeout;
    private final Consumer<Connection> discarder;

    private final Set<Statement> activeStatements;

    private volatile boolean active;
    private volatile boolean timedOut;
    private Cancellable timeoutTask;

    private JdbcTransaction(Connection connection, Runnable onTimeout, Consumer<Connection> discarder) {
        this.connection = connection;
        this.onTimeout = onTimeout;
        this.discarder = discarder;
        this.activeStatements = Collections.newSetFromMap(new ConcurrentHashMap<Statement, Boolean>());
        this.active = true;
    }

    private void cancelTimeout() {
        final Cancellable task = timeoutTask;
        timeoutTask = null;
        if (task != null) {
            try {
                task.cancel();
            } catch (RuntimeException e) {
                log.debug("Failed to cancel transaction timeout", e);
            }
        }
    }

    private void onTimeoutFired() {
        synchronized (this) {
            if (!active) {
                return;
            }
            timedOut = true;
        }
        for (Statement stmt : activeStatements) {
            try {
                stmt.cancel();
            } catch (Throwable t) { // NOSONAR
                log.debug("Failed to cancel statement on transaction timeout", t);
            }
        }
        rollback();
        if (onTimeout != null) {
            try {
                onTimeout.run();
            } catch (Throwable t) { // NOSONAR
                log.warn("Transaction timeout callback failed", t);
            }
        }
    }

    private void closeConnection(boolean discard) {
        if (discard) {
            try {
                if (discarder != null) {
                    discarder.accept(connection);
                } else {
                    connection.abort(Runnable::run);
                }
            } catch (Throwable t) { // NOSONAR
                log.warn("Failed to discard connection after rollback failure; not returning it to the pool", t);
            }
            return;
        }
        try {
            connection.close();
        } catch (SQLException e) {
            log.debug("Failed to close connection after transaction completion", e);
        }
    }

    public Connection getConnection() {
        return connection;
    }

    public void register(Statement stmt) {
        if (stmt != null) {
            activeStatements.add(stmt);
        }
    }

    public void unregister(Statement stmt) {
        if (stmt != null) {
            activeStatements.remove(stmt);
        }
    }

    public boolean isActive() {
        return active;
    }

    public boolean isTimedOut() {
        return timedOut;
    }

    public void commit() throws SQLException {
        synchronized (this) {
            if (!active) {
                if (timedOut) {
                    throw new SQLException("Transaction has timed out and been rolled back");
                }
                return;
            }
            if (timedOut) {
                rollback();
                throw new SQLException("Transaction has timed out and been rolled back");
            }
            active = false;
            cancelTimeout();
            boolean rolledBack = false;
            Throwable failure = null;
            try {
                connection.commit();
            } catch (Throwable t) { // NOSONAR
                failure = t;
                try {
                    connection.rollback();
                    rolledBack = true;
                } catch (Throwable re) { // NOSONAR
                    t.addSuppressed(re);
                }
            } finally {
                closeConnection(!rolledBack && failure != null);
            }
            if (failure instanceof SQLException) {
                throw (SQLException) failure;
            } else if (failure instanceof RuntimeException) {
                throw (RuntimeException) failure;
            } else if (failure instanceof Error) {
                throw (Error) failure;
            }
        }
    }

    public void rollback() {
        synchronized (this) {
            if (!active) {
                return;
            }
            active = false;
            cancelTimeout();
            boolean failed = false;
            try {
                connection.rollback();
            } catch (Throwable t) { // NOSONAR
                failed = true;
                log.warn("Failed to roll back transaction", t);
            } finally {
                closeConnection(failed);
            }
        }
    }

    @Override
    public void close() {
        rollback();
    }
}
