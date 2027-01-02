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
package io.github.jdbcx;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.testng.Assert;
import org.testng.annotations.Test;

public class ResultCompletionTest {
    static final class Completion implements Result.Completion {
        final AtomicInteger success = new AtomicInteger();
        final AtomicInteger failure = new AtomicInteger();
        final AtomicReference<Throwable> error = new AtomicReference<>();

        @Override
        public void onSuccess() {
            success.incrementAndGet();
        }

        @Override
        public void onFailure(Throwable t) {
            failure.incrementAndGet();
            error.compareAndSet(null, t);
        }
    }

    @Test(groups = { "unit" })
    public void testSuccessOnlyAfterFullConsumptionAndClose() throws SQLException {
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite::memory:");
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("select 1 union all select 2")) {
            Completion completion = new Completion();
            Result<ResultSet> result = Result.of(rs, completion);
            int rows = 0;
            for (Row row : result.rows()) {
                rows++;
                Assert.assertNotNull(row);
            }
            Assert.assertEquals(rows, 2);
            Assert.assertEquals(completion.success.get(), 0, "Must not complete before result close");
            result.close();
            Assert.assertEquals(completion.success.get(), 1);
            Assert.assertEquals(completion.failure.get(), 0);
            result.close();
            Assert.assertEquals(completion.success.get(), 1, "Completion must run only once");
        }
    }

    @Test(groups = { "unit" })
    public void testGetStringCompletesResultAndRunsOnlyOnce() throws SQLException {
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite::memory:");
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("select 1 union all select 2")) {
            Completion completion = new Completion();
            Result<ResultSet> result = Result.of(rs, completion);
            Assert.assertEquals(result.get(String.class), "1\n2");
            Assert.assertEquals(completion.success.get(), 1);
            Assert.assertEquals(completion.failure.get(), 0);
            result.close();
            Assert.assertEquals(completion.success.get(), 1);
        }
    }

    @Test(groups = { "unit" })
    public void testEarlyCloseFailsCompletion() throws SQLException {
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite::memory:");
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("select 1 union all select 2")) {
            Completion completion = new Completion();
            Result<ResultSet> result = Result.of(rs, completion);
            result.rows();
            result.close();
            Assert.assertEquals(completion.success.get(), 0);
            Assert.assertEquals(completion.failure.get(), 1);
        }
    }

    @Test(groups = { "unit" })
    public void testReadErrorFailsImmediatelyAndOnlyOnce() throws SQLException {
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite::memory:");
                Statement stmt = conn.createStatement();
                ResultSet real = stmt.executeQuery("select 1")) {
            ResultSet failing = (ResultSet) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[] { ResultSet.class }, new InvocationHandler() {
                        @Override
                        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                            if ("next".equals(method.getName())) {
                                throw new SQLException("read failed");
                            }
                            return method.invoke(real, args);
                        }
                    });
            Completion completion = new Completion();
            Result<ResultSet> result = Result.of(failing, completion);
            Assert.assertThrows(RuntimeException.class, () -> {
                for (Row row : result.rows()) {
                    Assert.assertNotNull(row);
                }
            });
            Assert.assertEquals(completion.failure.get(), 1);
            result.close();
            Assert.assertEquals(completion.failure.get(), 1);
            Assert.assertEquals(completion.success.get(), 0);
        }
    }
}
