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

import io.github.jdbcx.Logger;
import io.github.jdbcx.LoggerFactory;
import io.github.jdbcx.Utils;

/**
 * Reference-counted transaction scope. The transaction is committed only when
 * all retained work (query context, streamed results) has been released
 * successfully.
 */
public final class JdbcTransactionScope implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(JdbcTransactionScope.class);

    public interface ConnectionSupplier {
        Connection get() throws SQLException;
    }

    private final ConnectionSupplier supplier;
    private final Boolean readOnly;
    private final long timeoutMillis;
    private final Runnable onTimeout;

    private Connection connection;
    private JdbcTransaction transaction;
    private int pending;
    private boolean active;
    private boolean failed;
    private boolean timedOut;

    public JdbcTransactionScope(ConnectionSupplier supplier, Boolean readOnly, long timeoutMillis, Runnable onTimeout) {
        if (supplier == null) {
            throw new IllegalArgumentException("Non-null connection supplier is required");
        }
        this.supplier = supplier;
        this.readOnly = readOnly;
        this.timeoutMillis = timeoutMillis;
        this.onTimeout = onTimeout;
        this.active = true;
    }

    public synchronized Connection getConnection() throws SQLException {
        if (!active) {
            throw new SQLException("Transaction scope is no longer active");
        }
        if (connection == null) {
            final Connection conn = supplier.get();
            if (conn == null) {
                throw new SQLException("Connection supplier returned null");
            }
            transaction = JdbcTransaction.begin(conn, readOnly, timeoutMillis, null, this::handleTimeout);
            connection = conn;
        }
        return connection;
    }

    public synchronized JdbcTransaction getTransaction() {
        return transaction;
    }

    private boolean timedOutNow() {
        return timedOut || (transaction != null && transaction.isTimedOut());
    }

    public synchronized boolean retain() {
        if (!active || timedOutNow()) {
            return false;
        }
        pending++;
        return true;
    }

    private void handleTimeout() {
        final boolean notify;
        synchronized (this) {
            notify = active;
            active = false;
            failed = true;
            timedOut = true;
            pending = 0;
        }
        if (notify && onTimeout != null) {
            try {
                onTimeout.run();
            } catch (Throwable t) { // NOSONAR
                log.warn("Transaction timeout callback failed", t);
            }
        }
    }

    public void release(boolean success) {
        synchronized (this) {
            if (!active) {
                return;
            }
            if (timedOutNow()) {
                active = false;
                failed = true;
                timedOut = true;
                pending = 0;
                if (transaction != null) {
                    transaction.rollback();
                }
                if (success) {
                    throw new IllegalStateException("Transaction has timed out");
                }
                return;
            }
            if (!success) {
                active = false;
                failed = true;
                pending = 0;
                if (transaction != null) {
                    transaction.rollback();
                } else if (connection != null) {
                    Utils.closeQuietly(connection);
                }
                return;
            }
            if (pending > 0) {
                pending--;
            }
            if (pending > 0) {
                return;
            }
            active = false;
            if (transaction != null) {
                if (failed || timedOut) {
                    transaction.rollback();
                } else {
                    try {
                        transaction.commit();
                    } catch (SQLException e) {
                        throw new IllegalStateException("Failed to commit transaction", e);
                    }
                }
            } else if (connection != null) {
                Utils.closeQuietly(connection);
            }
        }
    }

    public synchronized boolean isActive() {
        return active && !timedOutNow();
    }

    public synchronized boolean isTimedOut() {
        return timedOutNow();
    }

    @Override
    public void close() {
        release(false);
    }
}
