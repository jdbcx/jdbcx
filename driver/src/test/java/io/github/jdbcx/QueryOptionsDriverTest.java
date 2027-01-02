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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.UUID;

import org.testng.Assert;
import org.testng.annotations.Test;

public class QueryOptionsDriverTest {
    private String createTarget(Path dir) throws IOException {
        final Path configDir = Paths.get("target", "test-classes", "config");
        Files.createDirectories(configDir.resolve("db"));
        final String id = "opts-" + UUID.randomUUID().toString();
        final Path config = configDir.resolve("db").resolve(id + ".properties");
        Files.write(config, ("jdbcx.url=jdbc:sqlite:" + dir.resolve("test.db").toAbsolutePath() + "\n")
                .getBytes(StandardCharsets.UTF_8));
        return id;
    }

    private Properties propsWithBaseDir() {
        Properties props = new Properties();
        props.setProperty("jdbcx.base.dir", Paths.get("target", "test-classes", "config").toString());
        return props;
    }

    private long countRows(Path dbFile) throws SQLException {
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + dbFile.toAbsolutePath());
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("select count(*) from t")) {
            Assert.assertTrue(rs.next());
            return rs.getLong(1);
        }
    }

    private long countTable(Path dbFile) throws SQLException {
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + dbFile.toAbsolutePath());
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(
                        "select count(*) from sqlite_master where type='table' and name='t'")) {
            Assert.assertTrue(rs.next());
            return rs.getLong(1);
        }
    }

    @Test(groups = { "unit" })
    public void testPreMainPostShareConnectionAndCommitTogether() throws SQLException, IOException {
        final Path dir = Files.createTempDirectory("jdbcx-driver-options-");
        final Path dbFile = dir.resolve("test.db");
        final String id = createTarget(dir);
        final String query = "{{ db." + id + "(transaction=true,pre.query='db." + id
                + ":create table t(v int)',post.query='db." + id + ":insert into t values(2)'):insert into t values(1) }}";
        WrappedDriver driver = new WrappedDriver();
        try (Connection conn = driver.connect("jdbcx:", propsWithBaseDir());
                Statement stmt = conn.createStatement()) {
            stmt.execute(query);
        }
        Assert.assertEquals(countRows(dbFile), 2L, "pre/main/post should all be committed");
    }

    @Test(groups = { "unit" })
    public void testPostFailureRollsBackPreAndMain() throws SQLException, IOException {
        final Path dir = Files.createTempDirectory("jdbcx-driver-options-");
        final Path dbFile = dir.resolve("test.db");
        final String id = createTarget(dir);
        final String query = "{{ db." + id + "(transaction=true,pre.query='db." + id
                + ":create table t(v int)',post.query='db." + id
                + ":insert into missing values(3)'):insert into t values(1) }}";
        WrappedDriver driver = new WrappedDriver();
        try (Connection conn = driver.connect("jdbcx:", propsWithBaseDir());
                Statement stmt = conn.createStatement()) {
            Assert.assertThrows(SQLException.class, () -> stmt.execute(query));
        }
        Assert.assertEquals(countTable(dbFile), 0L, "pre and main must be rolled back when post fails");
    }
}
