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

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.testng.Assert;
import org.testng.annotations.Test;

public class UtilsExtraTest {
    @Test(groups = { "unit" })
    public void testPathsAndFiles() throws IOException, java.sql.SQLException {
        Assert.assertEquals(Utils.getPath("~/abc", false), java.nio.file.Paths.get(Constants.HOME_DIR, "abc"));
        Assert.assertTrue(Utils.getFile("pom.xml").isAbsolute());
        Assert.assertThrows(IllegalArgumentException.class, () -> Utils.getFile(null));
        Assert.assertThrows(IllegalArgumentException.class, () -> Utils.getFile(""));

        Assert.assertEquals(Utils.normalizeDirectory(null), "./");
        Assert.assertEquals(Utils.normalizeDirectory(""), "./");
        Assert.assertTrue(Utils.normalizeDirectory("some-dir").endsWith("/"));

        File f1 = Utils.createTempFile();
        Assert.assertTrue(f1.exists());
        File f2 = Utils.createTempFile("pre", ".suf");
        Assert.assertTrue(f2.getName().startsWith("pre") && f2.getName().endsWith(".suf"));
        Path dir = Files.createTempDirectory("jdbcx-utils-");
        File f3 = Utils.createTempFile(dir, null, null, true);
        Assert.assertTrue(f3.exists());
        Assert.assertEquals(f3.getParentFile().getCanonicalFile(), dir.toFile().getCanonicalFile());
        f1.delete();
        f2.delete();
        f3.delete();

        Path out = dir.resolve("a/b/out.txt");
        try (OutputStream os = Utils.getFileOutputStream(out.toString())) {
            os.write(new byte[] { 1 });
        }
        Assert.assertTrue(Files.exists(out));
        Assert.assertThrows(IllegalArgumentException.class, () -> Utils.getFileOutputStream(" "));

        try (InputStream in = Utils.getFileInputStream("pom.xml")) {
            Assert.assertTrue(in.read() >= 0);
        }
        try (InputStream in = Utils.getFileInputStream("docker-compose.yml")) {
            Assert.assertNotNull(in);
        }
        Assert.assertThrows(FileNotFoundException.class, () -> Utils.getFileInputStream("non-existing-file.txt"));

        Assert.assertEquals(Utils.removeTrailingChar(null, '/'), "");
        Assert.assertEquals(Utils.removeTrailingChar("", '/'), "");
        Assert.assertEquals(Utils.removeTrailingChar("abc/", '/'), "abc");
        Assert.assertEquals(Utils.removeTrailingChar("abc", '/'), "abc");

        ResultSetMetaData md = (ResultSetMetaData) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { ResultSetMetaData.class }, (proxy, method, args) -> {
                    if ("getColumnLabel".equals(method.getName())) {
                        return "";
                    } else if ("getColumnName".equals(method.getName())) {
                        return "col";
                    }
                    throw new UnsupportedOperationException();
                });
        Assert.assertEquals(Utils.getColumnLabel(md, 1), "col");
        ResultSetMetaData md2 = (ResultSetMetaData) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { ResultSetMetaData.class }, (proxy, method, args) -> "label");
        Assert.assertEquals(Utils.getColumnLabel(md2, 1), "label");

        Connection badConn = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { Connection.class }, (proxy, method, args) -> {
                    throw new IllegalStateException("boom");
                });
        Assert.assertNull(Utils.getCatalogName(badConn));
        Assert.assertNull(Utils.getSchemaName(badConn));

        Statement stmt = (Statement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { Statement.class }, (proxy, method, args) -> {
                    if ("getLargeUpdateCount".equals(method.getName())) {
                        throw new UnsupportedOperationException();
                    } else if ("getUpdateCount".equals(method.getName())) {
                        return 7;
                    }
                    throw new UnsupportedOperationException();
                });
        Assert.assertEquals(Utils.getAffectedRows(stmt), 7L);
    }

    @Test(groups = { "unit" })
    public void testBracketsQuotesAndUnescape() {
        Assert.assertTrue(Utils.isCloseBracket(')'));
        Assert.assertTrue(Utils.isCloseBracket(']'));
        Assert.assertTrue(Utils.isCloseBracket('}'));
        Assert.assertFalse(Utils.isCloseBracket('('));
        Assert.assertTrue(Utils.isOpenBracket('('));
        Assert.assertTrue(Utils.isOpenBracket('['));
        Assert.assertTrue(Utils.isOpenBracket('{'));
        Assert.assertFalse(Utils.isOpenBracket(')'));
        Assert.assertTrue(Utils.isQuote('\''));
        Assert.assertTrue(Utils.isQuote('`'));
        Assert.assertTrue(Utils.isQuote('"'));
        Assert.assertFalse(Utils.isQuote('a'));
        Assert.assertTrue(Utils.isSeparator(','));
        Assert.assertTrue(Utils.isSeparator(';'));
        Assert.assertFalse(Utils.isSeparator('|'));

        Assert.assertEquals(Utils.getCloseBracket('('), ')');
        Assert.assertEquals(Utils.getCloseBracket('['), ']');
        Assert.assertEquals(Utils.getCloseBracket('{'), '}');
        Assert.assertThrows(IllegalArgumentException.class, () -> Utils.getCloseBracket('<'));

        Assert.assertNull(Utils.unescape(null));
        Assert.assertEquals(Utils.unescape(""), "");
        Assert.assertEquals(Utils.unescape("abc"), "abc");
        Assert.assertEquals(Utils.unescape("'a'"), "a");
        Assert.assertEquals(Utils.unescape("\"a\\\"b\""), "a\"b");
        Assert.assertEquals(Utils.unescape("`a``b`"), "a`b");
        Assert.assertEquals(Utils.unescape("'a\\'b'"), "a'b");
        Assert.assertEquals(Utils.unescape("'abc"), "'abc");
        Assert.assertNull(Utils.escape(null, '\''));
        Assert.assertEquals(Utils.escape("a'b", '\''), "a\\'b");
    }

    @Test(groups = { "unit" })
    public void testPropertyWaitAndCloseQuietly() throws InterruptedException {
        Properties p1 = new Properties();
        Properties p2 = new Properties();
        p2.setProperty("jdbcx.test.utils.key", "value");
        Assert.assertEquals(Utils.getProperty("jdbcx.test.utils.key", p1, p2), "value");
        Assert.assertEquals(Utils.getProperty("jdbcx.test.utils.missing", "default", p1, p2), "default");
        Assert.assertNull(Utils.getProperty("jdbcx.test.utils.missing", p1, p2));
        Assert.assertThrows(NullPointerException.class, () -> Utils.getProperty("a", (Properties) null));

        Assert.assertThrows(IllegalArgumentException.class, () -> Utils.waitFor(null, 1L, TimeUnit.SECONDS));
        Assert.assertThrows(IllegalArgumentException.class,
                () -> Utils.waitFor(new AtomicBoolean(), 1L, null));
        Assert.assertTrue(Utils.waitFor(new AtomicBoolean(true), 1L, TimeUnit.SECONDS));
        Assert.assertFalse(Utils.waitFor(new AtomicBoolean(false), 10L, TimeUnit.MILLISECONDS));

        AtomicInteger count = new AtomicInteger();
        AutoCloseable ok = count::incrementAndGet;
        AutoCloseable bad = () -> {
            count.incrementAndGet();
            throw new IllegalStateException();
        };
        Utils.closeQuietly(null);
        Utils.closeQuietly((AutoCloseable) null, null, ok);
        Utils.closeQuietly(ok, bad);
        Assert.assertEquals(count.get(), 3);

        List<AutoCloseable> list = new ArrayList<>(Arrays.asList(ok, null, bad));
        Utils.closeQuietly(null, true);
        Utils.closeQuietly(Collections.emptyList(), false);
        Utils.closeQuietly(list, true);
        Assert.assertTrue(list.isEmpty());
        Assert.assertEquals(count.get(), 5);

        list = new ArrayList<>(Collections.singletonList(ok));
        Utils.closeQuietly(list, false);
        Assert.assertEquals(list.size(), 1);
        Assert.assertEquals(count.get(), 6);
    }

    @Test(groups = { "unit" })
    public void testCollectionHelpersAndServices() {
        Assert.assertEquals(Utils.getMapInitialCapacity(0), 2);
        Assert.assertEquals(Utils.getMapInitialCapacity(2), 2);
        Assert.assertEquals(Utils.getMapInitialCapacity(3), 4);
        Assert.assertEquals(Utils.getMapInitialCapacity(3000), 2048);

        Assert.assertTrue(Utils.toImmutableList(String.class, null).isEmpty());
        Assert.assertTrue(Utils.toImmutableList(null, new String[] { "a" }).isEmpty());
        Assert.assertTrue(Utils.toImmutableList(String.class, new String[0]).isEmpty());
        Assert.assertEquals(Utils.toImmutableList(String.class, new String[] { "a", null, "a", "b" }),
                Arrays.asList("a", "b"));
        Assert.assertEquals(Utils.toImmutableList(String.class, new String[] { null, "a" }, false, false).size(), 2);

        Assert.assertEquals(Utils.applyVariables((CharSequence) null, null, (Map<String, String>) null), "");
        Assert.assertEquals(Utils.applyVariables(new StringBuilder(), null, new Properties()), "");
        Map<String, String> map = new HashMap<>();
        map.put("k", "v");
        Assert.assertEquals(Utils.applyVariables(new StringBuilder("${k}"), null, map), "v");
        Assert.assertEquals(Utils.applyVariables("${k}", null, map), "v");
        Properties props = new Properties();
        props.setProperty("k", "v");
        Assert.assertEquals(Utils.applyVariables(new StringBuilder("${k}"), null, props), "v");
        Assert.assertEquals(Utils.applyVariables("${k}", null, (Properties) null), "${k}");

        Assert.assertThrows(IllegalArgumentException.class, () -> Utils.load(null, null));
        Assert.assertThrows(IllegalArgumentException.class,
                () -> Utils.load(Runnable.class, null));
        ServiceLoader<Runnable> loader = Utils.load(Runnable.class, getClass().getClassLoader());
        Assert.assertNotNull(loader);

        Runnable defaultService = () -> {
        };
        Assert.assertSame(Utils.getService(Runnable.class, defaultService), defaultService);
        Runnable supplied = () -> {
        };
        Assert.assertSame(Utils.getService(Runnable.class, () -> supplied), supplied);
        Assert.assertThrows(IllegalStateException.class, () -> Utils.getService(Runnable.class, (Runnable) null));
        Assert.assertThrows(IllegalStateException.class,
                () -> Utils.getService(Runnable.class, () -> {
                    throw new IllegalStateException("supplier failed");
                }));
    }
}
