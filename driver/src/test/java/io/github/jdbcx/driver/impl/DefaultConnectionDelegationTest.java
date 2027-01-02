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
package io.github.jdbcx.driver.impl;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.Executor;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.WrappedDriver;

public class DefaultConnectionDelegationTest {
    interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static void attempt(ThrowingRunnable task) {
        try {
            task.run();
        } catch (Exception expected) {
            // expected for unsupported operations
        }
    }

    @Test(groups = { "unit" })
    public void testDelegation() throws Exception {
        Properties props = new Properties();
        try (Connection connection = new WrappedDriver().connect("jdbcx:help", props)) {
            Assert.assertEquals(connection.getClass(), DefaultConnection.class);
            DefaultConnection conn = (DefaultConnection) connection;

            attempt(() -> conn.prepareStatement("select 1"));
            attempt(() -> conn.prepareCall("select 1"));
            attempt(() -> conn.nativeSQL("select 1"));

            Assert.assertTrue(conn.getAutoCommit());
            Assert.assertThrows(SQLException.class, () -> conn.commit());
            Assert.assertThrows(SQLException.class, () -> conn.rollback());
            conn.setAutoCommit(false);
            Assert.assertFalse(conn.getAutoCommit());
            conn.commit();
            conn.rollback();
            conn.setAutoCommit(true);

            conn.setReadOnly(true);
            Assert.assertTrue(conn.isReadOnly());
            conn.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
            Assert.assertEquals(conn.getTransactionIsolation(), Connection.TRANSACTION_SERIALIZABLE);
            conn.setHoldability(ResultSet.HOLD_CURSORS_OVER_COMMIT);
            Assert.assertEquals(conn.getHoldability(), ResultSet.HOLD_CURSORS_OVER_COMMIT);
            conn.setSchema("s");
            Assert.assertEquals(conn.getSchema(), "s");
            Assert.assertNotNull(conn.getCatalog());
            conn.setCatalog(conn.getCatalog());

            attempt(() -> conn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY));
            attempt(() -> conn.prepareStatement("select 1", ResultSet.TYPE_FORWARD_ONLY,
                    ResultSet.CONCUR_READ_ONLY));
            attempt(() -> conn.prepareCall("select 1", ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY));
            attempt(() -> conn.getTypeMap());
            attempt(() -> conn.setTypeMap(Collections.emptyMap()));
            attempt(() -> conn.setSavepoint());
            attempt(() -> conn.setSavepoint("sp"));
            attempt(() -> conn.rollback((java.sql.Savepoint) null));
            attempt(() -> conn.releaseSavepoint(null));
            attempt(() -> conn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY,
                    ResultSet.HOLD_CURSORS_OVER_COMMIT));
            attempt(() -> conn.prepareStatement("select 1", ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY,
                    ResultSet.HOLD_CURSORS_OVER_COMMIT));
            attempt(() -> conn.prepareCall("select 1", ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY,
                    ResultSet.HOLD_CURSORS_OVER_COMMIT));
            attempt(() -> conn.prepareStatement("select 1", Statement.RETURN_GENERATED_KEYS));
            attempt(() -> conn.prepareStatement("select 1", new int[] { 1 }));
            attempt(() -> conn.prepareStatement("select 1", new String[] { "id" }));
            attempt(() -> conn.createClob());
            attempt(() -> conn.createBlob());
            attempt(() -> conn.createNClob());
            attempt(() -> conn.createSQLXML());
            attempt(() -> conn.setClientInfo("name", "value"));
            attempt(() -> conn.setClientInfo(new Properties()));
            attempt(() -> conn.getClientInfo("name"));
            attempt(() -> conn.getClientInfo());
            attempt(() -> conn.createArrayOf("VARCHAR", new Object[] { "a" }));
            attempt(() -> conn.createStruct("T", new Object[] { "a" }));
            attempt(() -> conn.isValid(1));
            attempt(() -> conn.setNetworkTimeout(null, 1));
            attempt(() -> conn.setNetworkTimeout(Runnable::run, -1));
            Executor executor = Runnable::run;
            conn.setNetworkTimeout(executor, 100);
            Assert.assertEquals(conn.getNetworkTimeout(), 100);
            Assert.assertNotNull(conn.getMetaData());

            try (Statement stmt = conn.createStatement()) {
                Assert.assertNotNull(stmt);
            }
            Assert.assertThrows(SQLException.class, () -> conn.abort(null));
            conn.abort(executor);
            Assert.assertTrue(conn.isClosed());
            Assert.assertThrows(SQLException.class, () -> conn.getAutoCommit());
            Assert.assertFalse(conn.isValid(1));
        }
    }
}
