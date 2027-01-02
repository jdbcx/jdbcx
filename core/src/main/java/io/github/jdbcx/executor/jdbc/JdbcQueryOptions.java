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

import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

import io.github.jdbcx.Checker;
import io.github.jdbcx.Option;

/**
 * Parser and applier for optional JDBC query execution settings.
 */
public final class JdbcQueryOptions {
    public static Integer getFetchSize(Properties props) throws SQLException {
        final String value = props != null ? props.getProperty(Option.FETCH_SIZE.getName()) : null;
        if (Checker.isNullOrBlank(value)) {
            return null;
        }
        try {
            final int size = Integer.parseInt(value.trim());
            if (size < 0) {
                throw new SQLException("Invalid fetch.size: " + value);
            }
            return size;
        } catch (NumberFormatException e) {
            throw new SQLException("Invalid fetch.size: " + value, e);
        }
    }

    public static Boolean getReadOnly(Properties props) throws SQLException {
        final String value = props != null ? props.getProperty(Option.READ_ONLY.getName()) : null;
        if (Checker.isNullOrBlank(value)) {
            return null;
        }
        final String normalized = value.trim();
        if ("true".equalsIgnoreCase(normalized)) {
            return Boolean.TRUE;
        } else if ("false".equalsIgnoreCase(normalized)) {
            return Boolean.FALSE;
        }
        throw new SQLException("Invalid read.only: " + value);
    }

    public static boolean useTransaction(Properties props) {
        final String value = props != null ? props.getProperty(Option.TRANSACTION.getName()) : null;
        return !Checker.isNullOrBlank(value) && Boolean.parseBoolean(value.trim());
    }

    public static long getTimeoutMillis(Properties props) throws SQLException {
        final String value = props != null ? props.getProperty(Option.EXEC_TIMEOUT.getName()) : null;
        if (Checker.isNullOrBlank(value)) {
            return 0L;
        }
        try {
            final long timeout = Long.parseLong(value.trim());
            return timeout > 0L ? timeout : 0L;
        } catch (NumberFormatException e) {
            throw new SQLException("Invalid exec.timeout: " + value, e);
        }
    }

    public static void applyFetchSize(Statement stmt, Integer fetchSize) throws SQLException {
        if (stmt != null && fetchSize != null) {
            stmt.setFetchSize(fetchSize.intValue());
        }
    }

    private JdbcQueryOptions() {
    }
}
