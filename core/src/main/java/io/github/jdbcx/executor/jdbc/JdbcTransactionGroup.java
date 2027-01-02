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

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import io.github.jdbcx.Checker;
import io.github.jdbcx.Logger;
import io.github.jdbcx.LoggerFactory;
import io.github.jdbcx.QueryContext;

/**
 * Query-scoped registry of transaction scopes shared by pre/main/post blocks.
 */
public final class JdbcTransactionGroup {
    private static final Logger log = LoggerFactory.getLogger(JdbcTransactionGroup.class);

    public static final String PROPERTY_SCOPE = "jdbcx.transaction.scope";
    private static final String CONTEXT_KEY = "jdbcx.transaction.groups";

    private final Map<String, JdbcTransactionScope> scopes;
    private boolean finished;

    private JdbcTransactionGroup() {
        this.scopes = new LinkedHashMap<>();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, JdbcTransactionGroup> getGroups(QueryContext context, boolean create) {
        Map<String, JdbcTransactionGroup> groups = (Map<String, JdbcTransactionGroup>) context.get(CONTEXT_KEY);
        if (groups == null && create) {
            final Map<String, JdbcTransactionGroup> candidate = new ConcurrentHashMap<>();
            final Object existing = context.put(CONTEXT_KEY, candidate);
            groups = existing instanceof Map ? (Map<String, JdbcTransactionGroup>) existing : candidate;
        }
        return groups;
    }

    public static JdbcTransactionScope acquire(QueryContext context, String groupId, String targetKey,
            JdbcTransactionScope.ConnectionSupplier supplier, Boolean readOnly, long timeoutMillis,
            Runnable onTimeout) {
        if (context == null || Checker.isNullOrEmpty(groupId)) {
            return new JdbcTransactionScope(supplier, readOnly, timeoutMillis, onTimeout);
        }
        final Map<String, JdbcTransactionGroup> groups = getGroups(context, true);
        JdbcTransactionGroup group = groups.get(groupId);
        if (group == null) {
            final JdbcTransactionGroup candidate = new JdbcTransactionGroup();
            final JdbcTransactionGroup existing = ((ConcurrentHashMap<String, JdbcTransactionGroup>) groups)
                    .putIfAbsent(groupId, candidate);
            group = existing != null ? existing : candidate;
        }
        synchronized (group) {
            JdbcTransactionScope scope = group.scopes.get(targetKey);
            if (scope == null) {
                scope = new JdbcTransactionScope(supplier, readOnly, timeoutMillis, onTimeout);
                scope.retain(); // ownership of the query context
                group.scopes.put(targetKey, scope);
            }
            return scope;
        }
    }

    public static void finish(QueryContext context, boolean success) {
        if (context == null) {
            return;
        }
        final Map<String, JdbcTransactionGroup> groups = getGroups(context, false);
        if (groups == null) {
            return;
        }
        for (JdbcTransactionGroup group : groups.values()) {
            group.finish(success);
        }
    }

    private void finish(boolean success) {
        synchronized (this) {
            if (finished) {
                return;
            }
            finished = true;
        }
        for (JdbcTransactionScope scope : scopes.values()) {
            try {
                scope.release(success);
            } catch (RuntimeException e) {
                log.warn("Failed to finalize transaction scope", e);
            }
        }
    }
}
