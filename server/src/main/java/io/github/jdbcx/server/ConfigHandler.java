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
package io.github.jdbcx.server;

import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.HttpURLConnection;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import com.zaxxer.hikari.HikariDataSource;

import io.github.jdbcx.Checker;
import io.github.jdbcx.ConfigManager;
import io.github.jdbcx.Constants;
import io.github.jdbcx.Format;
import io.github.jdbcx.Logger;
import io.github.jdbcx.LoggerFactory;
import io.github.jdbcx.Option;
import io.github.jdbcx.Utils;
import io.github.jdbcx.Version;
import io.github.jdbcx.driver.ManagedConnection;
import io.github.jdbcx.interpreter.JdbcInterpreter;
import io.github.jdbcx.interpreter.JsonHelper;

final class ConfigHandler implements RequestHandler {
    private static final Logger log = LoggerFactory.getLogger(ConfigHandler.class);

    private static final List<String> DB_EXTENSIONS = Collections.unmodifiableList(Arrays.asList("db", "sql"));

    private final HikariDataSource datasource;
    private final Properties essentials;

    ConfigHandler(HikariDataSource datasource, Properties essentials) {
        this.datasource = datasource;
        this.essentials = new Properties();
        this.essentials.putAll(essentials);
    }

    @Override
    public int handle(ServerRequest request, ServerResponse response) throws IOException {
        final String path = request.getPath();
        if (path.length() == BridgeServer.PATH_CONFIG.length()) {
            log.debug("Sending server configuration to %s", request.getClientAddress());
            try (OutputStream out = response.stream(HttpURLConnection.HTTP_OK, BridgeServer.HEADER_CONTENT_TYPE,
                    Format.TXT.mimeType())) {
                writeConfig(out);
            }
            return HttpURLConnection.HTTP_OK;
        } else if (path.charAt(BridgeServer.PATH_CONFIG.length()) == '/') {
            List<String> list = Utils.split(path.substring(BridgeServer.PATH_CONFIG.length() + 1), '/');
            switch (list.size()) {
                case 1: // list named datasources
                    try (Writer writer = getResponseWriter(response)) {
                        writeNamedDataSources(writer, list.get(0));
                    }
                    return HttpURLConnection.HTTP_OK;
                case 2: // show details of the named datasource
                    try (Writer writer = getResponseWriter(response)) {
                        writeDataSourceConfig(writer, list.get(0), list.get(1));
                    }
                    return HttpURLConnection.HTTP_OK;
                case 3: // show specific detail of the named datasource
                    try (Writer writer = getResponseWriter(response)) {
                        writeDataSourceDetail(writer, list.get(0), list.get(1), list.get(2));
                    }
                    return HttpURLConnection.HTTP_OK;
                default:
                    return NOT_HANDLED;
            }
        }
        // preserve the existing behavior for paths starting with "config"
        return HttpURLConnection.HTTP_OK;
    }

    private Writer getResponseWriter(ServerResponse response) throws IOException {
        return new OutputStreamWriter(
                response.stream(HttpURLConnection.HTTP_OK, BridgeServer.HEADER_CONTENT_TYPE, Format.JSON.mimeType()),
                Constants.DEFAULT_CHARSET);
    }

    private void writeConfig(OutputStream out) throws IOException {
        essentials.store(out, Utils.format("%s bridge server %s configuration", Constants.PRODUCT_NAME,
                Version.current().toShortString()));
    }

    private void writeNamedDataSources(Writer writer, String extension) throws IOException {
        writer.write('[');
        try (Connection conn = datasource.getConnection()) {
            ManagedConnection managedConn = conn.unwrap(ManagedConnection.class);
            if (managedConn != null) {
                ConfigManager manager = managedConn.getManager().getConfigManager();
                StringBuilder builder = new StringBuilder();
                for (String id : manager.getAllIDs(extension)) {
                    Properties props = manager.getConfig(extension, id);
                    builder.append('{').append(Constants.JSON_PROP_ID).append(JsonHelper.encode(id)).append(',')
                            .append(Constants.JSON_PROP_DESC)
                            .append(JsonHelper.encode(Option.DESCRIPTION.getJdbcxValue(props)))
                            .append('}');
                    writer.write(builder.toString());
                    builder.setLength(0);
                    builder.append(',');
                }
            }
        } catch (Exception e) {
            // ignore
        }
        writer.write(']');
    }

    private void appendJsonIfNotEmpty(Writer writer, String str, boolean encode) throws IOException {
        if (!Checker.isNullOrEmpty(str)) {
            writer.write(',');
            writer.write(encode ? JsonHelper.encode(str) : str);
        }
    }

    private void writeDataSourceConfig(Writer writer, String extension, String name) throws IOException {
        writer.write('{');
        try (Connection conn = datasource.getConnection()) {
            ManagedConnection managedConn = conn.unwrap(ManagedConnection.class);
            writer.write(Constants.JSON_PROP_TYPE);
            writer.write(JsonHelper.encode(extension));
            if (managedConn == null) {
                return;
            }

            ConfigManager manager = managedConn.getManager().getConfigManager();
            Properties props = manager.getConfig(extension, name);
            writer.write(',');
            writer.write(Constants.JSON_PROP_ID);
            writer.write(JsonHelper.encode(name));
            String str = ConfigManager.OPTION_ALIAS.getJdbcxValue(props);
            if (!Checker.isNullOrEmpty(str)) {
                writer.write(',');
                writer.write(Constants.JSON_PROP_ALIASES);
                writer.write(JsonHelper.encode(Utils.split(str, ',', true, true, true)));
            }
            str = Option.DESCRIPTION.getJdbcxValue(props);
            if (!Checker.isNullOrEmpty(str)) {
                writer.write(',');
                writer.write(Constants.JSON_PROP_DESC);
                writer.write(JsonHelper.encode(str));
            }

            if (DB_EXTENSIONS.contains(extension)) {
                try (Connection c = JdbcInterpreter.getConnectionByConfig(props, null)) {
                    final DatabaseMetaData metaData = c.getMetaData();
                    // database product
                    appendJsonIfNotEmpty(writer, JdbcInterpreter.getDatabaseProduct(metaData), false);
                    // current catalog & schema
                    appendJsonIfNotEmpty(writer, JdbcInterpreter.getCurrentDatabaseCatalogAndSchema(c, metaData),
                            false);
                    // databases
                    appendJsonIfNotEmpty(writer, JdbcInterpreter.getDatabaseCatalogs(metaData, name,
                            JdbcInterpreter.DEFAULT_TABLE_PATTERN, JdbcInterpreter.DEFAULT_TABLE_TYPES), false);
                }
            }
        } catch (Exception e) {
            log.warn("Failed to inspect datasource [%s].[%s]", extension, name, e);
        }
        writer.write('}');
    }

    private void writeDataSourceDetail(Writer writer, String extension, String name, String detail) throws IOException {
        writer.write('{');
        try (Connection conn = datasource.getConnection()) {
            ManagedConnection managedConn = conn.unwrap(ManagedConnection.class);
            writer.write(Constants.JSON_PROP_TYPE);
            writer.write(JsonHelper.encode(extension));
            if (managedConn == null) {
                return;
            }

            ConfigManager manager = managedConn.getManager().getConfigManager();
            Properties props = manager.getConfig(extension, name);
            if (DB_EXTENSIONS.contains(extension)) {
                try (Connection c = JdbcInterpreter.getConnectionByConfig(props, null)) {
                    String json = JdbcInterpreter.getDatabaseTable(c, detail);
                    if (!Checker.isNullOrEmpty(json)) {
                        writer.write(',');
                        writer.write(json);
                    }
                }
            } else {
                String value = props.getProperty(detail);
                if (!Checker.isNullOrEmpty(value)) {
                    writer.write(',');
                    writer.write(JsonHelper.encode(detail));
                    writer.write(':');
                    writer.write(JsonHelper.encode(value));
                }
            }
        } catch (Exception e) {
            log.warn("Failed to inspect [%s] of datasource [%s].[%s]", detail, extension, name, e);
        }
        writer.write('}');
    }
}
