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
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Properties;
import java.util.concurrent.Semaphore;

import com.github.benmanes.caffeine.cache.Cache;
import com.zaxxer.hikari.HikariDataSource;

import io.github.jdbcx.Checker;
import io.github.jdbcx.Compression;
import io.github.jdbcx.ConfigManager;
import io.github.jdbcx.Constants;
import io.github.jdbcx.DriverExtension;
import io.github.jdbcx.Format;
import io.github.jdbcx.Logger;
import io.github.jdbcx.LoggerFactory;
import io.github.jdbcx.QueryContext;
import io.github.jdbcx.QueryMode;
import io.github.jdbcx.RequestParameter;
import io.github.jdbcx.Result;
import io.github.jdbcx.Stream;
import io.github.jdbcx.Utils;
import io.github.jdbcx.ValueFactory;
import io.github.jdbcx.driver.ConnectionManager;
import io.github.jdbcx.driver.QueryParser;
import io.github.jdbcx.executor.JdbcExecutor;

final class QueryHandler {
    private static final Logger log = LoggerFactory.getLogger(QueryHandler.class);

    private final HikariDataSource datasource;
    private final ConfigManager cm;
    private final boolean auth;
    private final Cache<String, ServerAcl> acls;
    private final Cache<String, QueryInfo> queries;
    private final Cache<String, String> errors;
    private final Semaphore querySemaphore;
    private final String baseUrl;
    private final Format defaultFormat;
    private final Compression defaultCompress;
    private final boolean queryPassThru;

    private static final class PathInfo {
        final QueryMode mode;
        final String path;

        PathInfo(QueryMode mode, String path) {
            this.mode = mode;
            this.path = path;
        }
    }

    private static final class QueryTarget {
        final String qid;
        final Format format;
        final Compression compress;

        QueryTarget(String qid, Format format, Compression compress) {
            this.qid = qid;
            this.format = format;
            this.compress = compress;
        }
    }

    QueryHandler(BridgeServer server) {
        this.datasource = server.datasource;
        this.cm = server.cm;
        this.auth = server.auth;
        this.acls = server.acls;
        this.queries = server.queries;
        this.errors = server.errors;
        this.querySemaphore = server.querySemaphore;
        this.baseUrl = server.baseUrl;
        this.defaultFormat = server.defaultFormat;
        this.defaultCompress = server.defaultCompress;
        this.queryPassThru = server.queryPassThru;
    }

    static Properties extractConfig(Map<String, String> headers, Map<String, String> params, boolean queryPassThru) {
        Properties config = new Properties();
        config.putAll(params);
        for (RequestParameter p : RequestParameter.values()) {
            config.remove(p.parameter());
        }

        if (queryPassThru) {
            Properties passThruConf = new Properties();
            for (Entry<String, String> entry : headers.entrySet()) {
                String key = entry.getKey();
                if (key.startsWith(DriverExtension.PASS_THRU_PREFIX)) {
                    key = key.substring(DriverExtension.PASS_THRU_PREFIX.length()).replace('_', '.');
                    final String val;
                    if (!key.isEmpty() && (!Checker.isNullOrEmpty(val = entry.getValue()))) { // NOSONAR
                        passThruConf.setProperty(key, val);
                    }
                }
            }
            if (!passThruConf.isEmpty()) {
                QueryContext.getCurrentContext().put(QueryContext.KEY_PASS_THRU, passThruConf);
            }
        }
        return config;
    }

    private boolean checkAcl(String token, InetAddress address) {
        if (!auth) {
            return true;
        }

        log.debug("Checking ACL...");
        if (Checker.isNullOrEmpty(token)) {
            log.warn("Missing access token from [%s]", address);
        } else {
            Map<String, String> claims = cm.verifyToken(baseUrl, token);
            if (!claims.isEmpty()) {
                ServerAcl acl = acls.getIfPresent(token);
                if (acl == null) {
                    acl = new ServerAcl(claims.get(BridgeServer.CLAIM_ALLOWED_HOSTS),
                            claims.get(BridgeServer.CLAIM_ALLOWED_IPS));
                    acls.put(token, acl);
                }
                if (acl.isValid(address)) {
                    log.debug("Authorized request from user [%s] at [%s]", claims.get(BridgeServer.CLAIM_SUBJECT),
                            address);
                    return true;
                }
            }
            log.warn("Unauthorized request from [%s]", address);
        }
        return false;
    }

    private Request create(ServerRequest sreq, QueryMode mode, String qid, String query, Format format,
            Compression compress) throws IOException {
        if (mode != QueryMode.MUTATION && Checker.isNullOrBlank(query)) {
            query = Stream.readAllAsString(sreq.getBody());
        }

        final Map<String, String> headers = sreq.getHeaders();
        final Map<String, String> params = Utils.toKeyValuePairs(sreq.getRawQuery(), '&', true);
        final String txid = RequestParameter.TRANSACTION_ID.getValue(headers, params, Constants.EMPTY_STRING);
        final String user = RequestParameter.USER.getValue(headers, params);
        final String client = RequestParameter.AGENT.getValue(headers, params);
        final String tenant = RequestParameter.TENANT_ID.getValue(headers, params);
        String token = sreq.getAccessToken();
        final QueryInfo info;
        final Request request;
        if (Checker.isNullOrBlank(query) && !Checker.isNullOrEmpty(qid) && (info = queries.getIfPresent(qid)) != null) {
            log.debug("Loaded query from cache: %s", info);
            request = new Request(sreq.getMethod(), mode, info, ConnectionManager.findDialect(client));
        } else {
            if (!Checker.isNullOrEmpty(token)) {
                try {
                    token = new String(Base64.getDecoder().decode(token), Constants.DEFAULT_CHARSET);
                } catch (Exception e) {
                    // ignore the error for security reason
                }
            }
            request = new Request(sreq.getMethod(), mode, sreq.getRawQuery(), qid, query, txid, format, compress, token,
                    user, client, tenant, ConnectionManager.findDialect(client));
        }
        return request;
    }

    private static String getParameter(Map<String, String> params, RequestParameter parameter, String defaultValue) {
        final String value = parameter.getValue(null, params, Constants.EMPTY_STRING);
        return Checker.isNullOrEmpty(value) ? defaultValue : value;
    }

    private static PathInfo parsePath(String path) {
        final int index = path.indexOf('/');
        final QueryMode mode = QueryMode.fromPath(index > 0 ? path.substring(0, index) : path, null);
        if (mode != null) {
            return new PathInfo(mode, index > 0 ? path.substring(index + 1) : Constants.EMPTY_STRING);
        }
        return new PathInfo(null, path);
    }

    private QueryTarget resolveTarget(String path, String qid, Map<String, String> headers,
            Map<String, String> params) {
        final Compression compress = Compression.fromEncoding(headers.get(RequestParameter.COMPRESSION.header()),
                defaultCompress);
        final Format format = Format.fromMimeType(headers.get(RequestParameter.FORMAT.header()), defaultFormat);
        final List<String> parts = Utils.split(path, '.');
        final int size = parts.size();
        if (size >= 3) {
            return resolveCompound(parts, qid, compress, format, params);
        } else if (size == 2) {
            return resolveFile(parts, qid, compress, format, params);
        }
        return resolveSimple(path, qid, compress, format, params);
    }

    private static QueryTarget resolveCompound(List<String> parts, String qid, Compression compress, Format format,
            Map<String, String> params) {
        final int size = parts.size();
        compress = Compression.fromFileExtension(
                getParameter(params, RequestParameter.COMPRESSION, parts.get(size - 1)), compress);
        format = Format.fromFileExtension(getParameter(params, RequestParameter.FORMAT, parts.get(size - 2)), format);
        if (Checker.isNullOrEmpty(qid)) {
            qid = String.join(".", parts.subList(0, size - 2));
        }
        return new QueryTarget(qid, format, compress);
    }

    private static QueryTarget resolveFile(List<String> parts, String qid, Compression compress, Format format,
            Map<String, String> params) {
        final String ext = parts.get(1);
        final Compression c = Compression.fromFileExtension(ext, null);
        if (c != null) {
            final String compressParam = RequestParameter.COMPRESSION.getValue(null, params, Constants.EMPTY_STRING);
            compress = Checker.isNullOrEmpty(compressParam) ? c
                    : Compression.fromFileExtension(compressParam, compress);
        } else {
            format = Format.fromFileExtension(getParameter(params, RequestParameter.FORMAT, ext), format);
        }
        if (Checker.isNullOrEmpty(qid)) {
            qid = parts.get(0);
        }
        return new QueryTarget(qid, format, compress);
    }

    private static QueryTarget resolveSimple(String path, String qid, Compression compress, Format format,
            Map<String, String> params) {
        if (Checker.isNullOrEmpty(qid)) {
            qid = path;
            final String compressParam = RequestParameter.COMPRESSION.getValue(null, params, Constants.EMPTY_STRING);
            if (!Checker.isNullOrEmpty(compressParam)) {
                compress = Compression.fromFileExtension(compressParam, compress);
            }
            final String formatParam = RequestParameter.FORMAT.getValue(null, params, Constants.EMPTY_STRING);
            if (!Checker.isNullOrEmpty(formatParam)) {
                format = Format.fromFileExtension(formatParam, format);
            }
        }
        return new QueryTarget(qid, format, compress);
    }

    private static QueryMode resolveMode(QueryMode defaultMode, String qid, Map<String, String> headers,
            Map<String, String> params) {
        final String queryMode = RequestParameter.MODE.getValue(headers, params, Constants.EMPTY_STRING);
        if (!queryMode.isEmpty()) {
            return QueryMode.of(queryMode);
        }
        if (defaultMode != null) {
            return defaultMode;
        }
        return Checker.isNullOrEmpty(qid) ? QueryMode.SUBMIT : QueryMode.DIRECT;
    }

    private static boolean requiresAcl(Request request) {
        final QueryMode mode = request.getQueryMode();
        return mode == QueryMode.ASYNC || mode == QueryMode.BATCH || mode == QueryMode.DIRECT
                || mode == QueryMode.MUTATION;
    }

    int handleEncrypt(ServerRequest request, ServerResponse response) throws IOException {
        final Map<String, String> params = Utils.toKeyValuePairs(request.getRawQuery(), '&', true);
        final Map<String, String> headers = request.getHeaders();
        final String qid = RequestParameter.QUERY_ID.getValue(headers, params, Constants.EMPTY_STRING);
        return respondEncrypt(request.getClientAddress(),
                create(request, QueryMode.DIRECT, qid, Constants.EMPTY_STRING, Format.JSON, Compression.NONE),
                response);
    }

    int handleRegister(ServerRequest request, ServerResponse response) throws IOException {
        final Map<String, String> params = Utils.toKeyValuePairs(request.getRawQuery(), '&', true);
        final Map<String, String> headers = request.getHeaders();
        final String qid = RequestParameter.QUERY_ID.getValue(headers, params, Constants.EMPTY_STRING);
        return respondRegister(request.getClientAddress(),
                create(request, QueryMode.DIRECT, qid, Constants.EMPTY_STRING, Format.JSON, Compression.NONE),
                response);
    }

    int handleQuery(ServerRequest request, ServerResponse response) throws IOException {
        final Map<String, String> headers = request.getHeaders();
        final Map<String, String> params = Utils.toKeyValuePairs(request.getRawQuery(), '&', true);
        final String qid = RequestParameter.QUERY_ID.getValue(headers, params, Constants.EMPTY_STRING);
        final PathInfo pathInfo = parsePath(request.getPath());
        final QueryTarget target = resolveTarget(pathInfo.path, qid, headers, params);
        final QueryMode mode = resolveMode(pathInfo.mode, target.qid, headers, params);
        final Request queryRequest = create(request, mode, target.qid,
                RequestParameter.QUERY.getValue(headers, params, Constants.EMPTY_STRING), target.format,
                target.compress);
        return executeQuery(request, headers, params, queryRequest, response);
    }

    private int executeQuery(ServerRequest request, Map<String, String> headers, Map<String, String> params,
            Request queryRequest, ServerResponse response) throws IOException {
        if (Checker.isNullOrBlank(queryRequest.getQuery())) {
            log.warn("Non-existent or expired %s", queryRequest);
            return response.send(HttpURLConnection.HTTP_NOT_FOUND);
        } else if (BridgeServer.METHOD_HEAD.equals(queryRequest.getMethod())) {
            return response.send(HttpURLConnection.HTTP_OK);
        } else if (requiresAcl(queryRequest)
                && !checkAcl(queryRequest.getQueryInfo().token, request.getClientAddress().getAddress())) {
            return response.send(HttpURLConnection.HTTP_FORBIDDEN);
        }

        if (querySemaphore != null && !querySemaphore.tryAcquire()) {
            return response.send(BridgeServer.TOO_MANY_REQUESTS, BridgeServer.OVERLOAD_MSG);
        }
        try {
            return respondQuery(extractConfig(headers, params, queryPassThru), queryRequest, response);
        } finally {
            if (querySemaphore != null) {
                querySemaphore.release();
            }
        }
    }

    private void setResponseHeaders(Request request, ServerResponse response) {
        response.setHeader(BridgeServer.HEADER_ACCEPT_RANGES, BridgeServer.RANGE_NONE);
        response.setHeader(BridgeServer.HEADER_CONNECTION, BridgeServer.CONNECTION_CLOSE);
        response.setHeader(BridgeServer.HEADER_CONTENT_TYPE, request.getFormat().mimeType());
        if (request.hasCompression()) {
            response.setHeader(BridgeServer.HEADER_CONTENT_ENCODING, request.getCompression().encoding());
        }
    }

    private int redirect(Request request, ServerResponse response) throws IOException {
        StringBuilder builder = new StringBuilder(baseUrl).append(request.getQueryId())
                .append(request.getFormat().fileExtension(true));
        if (request.hasCompression()) {
            builder.append(request.getCompression().fileExtension(true));
        }

        final String newUrl = builder.toString();
        log.debug("Redirecting to %s", newUrl);
        response.setHeader(BridgeServer.HEADER_LOCATION, newUrl);
        return response.send(HttpURLConnection.HTTP_MOVED_TEMP, newUrl);
    }

    private int batch(Request request, Properties config, ServerResponse response) throws IOException {
        final QueryInfo info = request.getQueryInfo();
        final List<String[]> list = QueryParser.split(info.query);
        final int len = list.size();
        log.debug("Executing batch query [%s] (%d queries)...", info.qid, len);

        int responesCode = HttpURLConnection.HTTP_OK;
        boolean success = false;
        int i = 1;
        String name = null;
        try (Connection conn = datasource.getConnection(); Statement stmt = conn.createStatement()) {
            if (request.hasTenantId()) {
                QueryContext.getCurrentContext().put(QueryContext.KEY_TENANT, request.getTenant());
            }

            Result<?> lastResult = null;
            for (String[] q : list) {
                name = q[0];
                log.debug("Executing batch query [%s] %d/%d [%s]...", info.qid, i, len, name);
                // don't use executeBatch as we need mixed queries
                boolean isResultSet = stmt.execute(q[1]); // NOSONAR
                final SQLWarning warning = stmt.getWarnings();
                if (warning != null) {
                    log.warn("SQLWarning from [%s]", stmt, warning);
                }
                if (i < len) {
                    if (isResultSet) {
                        stmt.getResultSet().close();
                    }
                } else {
                    lastResult = isResultSet ? Result.of(stmt.getResultSet())
                            : Result.of(JdbcExecutor.getUpdateCount(stmt));
                }
                i++;
            }

            try (Result<?> result = lastResult;
                    OutputStream out = request.getCompression().provider().compress(
                            response.stream(HttpURLConnection.HTTP_OK))) {
                success = true;
                Result.writeTo(result, info.format, config, out);
            }
        } catch (SQLException e) {
            log.error("Failed to execute batch query [%s] %d/%d [%s].", info.qid, i, len, name, e);
            throw new IOException(e);
        } finally {
            if (!success) {
                responesCode = response.send(HttpURLConnection.HTTP_INTERNAL_ERROR);
            }
        }
        log.debug("Batch query [%s] (%d queries) finished successfully", info.qid, len);
        return responesCode;
    }

    private int query(Request request, Properties config, ServerResponse response) throws IOException {
        final QueryInfo info = request.getQueryInfo();
        log.debug("Executing query [%s]...", info.qid);
        int responseCode = HttpURLConnection.HTTP_OK;
        String errorMessage = "Unknown error";
        boolean responded = false;
        try (Connection conn = datasource.getConnection(); Statement stmt = conn.createStatement()) {
            if (request.hasTenantId()) {
                QueryContext.getCurrentContext().put(QueryContext.KEY_TENANT, request.getTenant());
            }
            // request.isMutation()
            try (Result<?> result = stmt.execute(info.query) ? Result.of(stmt.getResultSet())
                    : Result.of(JdbcExecutor.getUpdateCount(stmt))) {
                try (OutputStream out = request.getCompression().provider().compress(
                        response.stream(HttpURLConnection.HTTP_OK))) {
                    errorMessage = null;
                    final SQLWarning warning = stmt.getWarnings();
                    if (warning != null) {
                        log.warn("SQLWarning from [%s]", stmt, warning);
                    }
                    responded = true;
                    Result.writeTo(result, info.format, config, out);
                }
            }
            // in case the query took too long
            queries.put(info.qid, info);
        } catch (SQLException e) {
            errorMessage = e.getMessage();
            // invalidate the query now so that client-side retry later will end up with 404
            queries.invalidate(info.qid);
            log.debug("Invalidated query [%s] due to error: %s", info.qid, errorMessage);
            throw new IOException(e);
        } catch (Exception e) {
            errorMessage = e.getMessage();
            throw e;
        } finally {
            if (errorMessage != null && !responded) {
                responseCode = response.send(HttpURLConnection.HTTP_INTERNAL_ERROR, errorMessage);
            }
        }
        log.debug("Query [%s] finished successfully", info.qid);
        return responseCode;
    }

    private int queryAsync(Request request, ServerResponse response) throws IOException {
        final QueryInfo info = request.getQueryInfo();
        log.debug("Executing async query [%s]...", info.qid);

        Connection conn = null;
        Statement stmt = null;
        ResultSet rs = null;
        try {
            conn = datasource.getConnection();
            stmt = conn.createStatement();

            if (request.hasTenantId()) {
                QueryContext.getCurrentContext().put(QueryContext.KEY_TENANT, request.getTenant());
            }

            final Result<?> result;
            if (stmt.execute(info.query)) {
                rs = stmt.getResultSet();
                result = Result.of(rs);
            } else {
                result = Result.of(JdbcExecutor.getUpdateCount(stmt));
            }
            info.setResources(rs, stmt, conn);
            rs = null;
            stmt = null;
            conn = null;

            queries.put(info.qid, info.setResult(result));
            log.debug("Async query [%s] returned successfully", info.qid);
            return response.send(HttpURLConnection.HTTP_OK, request.toUrl(baseUrl));
        } catch (SQLException e) {
            final String errorMsg = e.getMessage();
            errors.put(info.qid, errorMsg);
            log.warn("Failed to execute query [%s] due to error: %s", info.qid, errorMsg);
            throw new IOException(e);
        } catch (Exception e) {
            errors.put(info.qid, e.getMessage());
            throw e;
        } finally {
            if (rs != null || stmt != null || conn != null) {
                Utils.closeQuietly(rs, stmt, conn);
                log.debug("Invalidated query [%s] due to error", info.qid);
                queries.invalidate(info.qid);
            }
        }
    }

    private int respondEncrypt(InetSocketAddress clientAddress, Request request, ServerResponse response)
            throws IOException {
        log.debug("Sending encrypted secrets to %s", clientAddress);
        final String tenant = request.getTenant();
        if (tenant.isEmpty()) {
            return response.send(HttpURLConnection.HTTP_BAD_REQUEST);
        } else if (!checkAcl(request.getQueryInfo().token, clientAddress.getAddress())) {
            return response.send(HttpURLConnection.HTTP_FORBIDDEN);
        }

        try (Writer writer = new OutputStreamWriter(
                response.stream(HttpURLConnection.HTTP_OK, BridgeServer.HEADER_CONTENT_TYPE, Format.JSON.mimeType()),
                Constants.DEFAULT_CHARSET)) {
            Map<String, String> secrets = ValueFactory.flatMapFromJson(request.getQuery());
            Map<String, String> encrypted = new LinkedHashMap<>();
            for (Entry<String, String> s : secrets.entrySet()) {
                final String key = s.getKey();
                final String val = s.getValue();
                if (Checker.isNullOrEmpty(val)) {
                    continue;
                }

                if (key.endsWith(ConfigManager.PROPERTY_ENCRYPTED_SUFFIX)) {
                    encrypted.put(key, val);
                } else {
                    encrypted.put(key + ConfigManager.PROPERTY_ENCRYPTED_SUFFIX, cm.encrypt(val, tenant, null));
                }
            }
            writer.write(ValueFactory.toJson(encrypted));
        }
        return HttpURLConnection.HTTP_OK;
    }

    private int respondRegister(InetSocketAddress clientAddress, Request request, ServerResponse response)
            throws IOException {
        log.debug("Sending registration to %s", clientAddress);
        final String tenant = request.getTenant();
        if (tenant.isEmpty()) {
            return response.send(HttpURLConnection.HTTP_BAD_REQUEST);
        } else if (!checkAcl(request.getQueryInfo().token, clientAddress.getAddress())) {
            return response.send(HttpURLConnection.HTTP_FORBIDDEN);
        }

        try (Writer writer = new OutputStreamWriter(
                response.stream(HttpURLConnection.HTTP_OK, BridgeServer.HEADER_CONTENT_TYPE, Format.JSON.mimeType()),
                Constants.DEFAULT_CHARSET)) {
            Map<String, String> encryptedSecrets = ValueFactory.flatMapFromJson(request.getQuery());
            Properties secrets = new Properties();
            for (Entry<String, String> s : encryptedSecrets.entrySet()) {
                final String key = s.getKey();
                final String val = s.getValue();
                if (Checker.isNullOrEmpty(val)) {
                    continue;
                }

                if (key.endsWith(ConfigManager.PROPERTY_ENCRYPTED_SUFFIX)) {
                    secrets.put(key.substring(0, key.length() - ConfigManager.PROPERTY_ENCRYPTED_SUFFIX.length()),
                            cm.decrypt(val, tenant, null));
                }
            }
            if (secrets.size() > 0) {
                cm.register(tenant, secrets);
            }
        }
        return HttpURLConnection.HTTP_OK;
    }

    private int respondQuery(Properties config, Request request, ServerResponse response) throws IOException {
        log.debug("Executing query request %s", request);
        final int responseCode;
        switch (request.getQueryMode()) {
            case SUBMIT: {
                queries.put(request.getQueryId(), request.getQueryInfo());
                responseCode = response.send(HttpURLConnection.HTTP_OK, request.toUrl(baseUrl));
                break;
            }
            case REDIRECT: {
                queries.put(request.getQueryId(), request.getQueryInfo());
                responseCode = redirect(request, response);
                break;
            }
            case ASYNC: {
                setResponseHeaders(request, response);
                responseCode = queryAsync(request, response);
                break;
            }
            case BATCH:
                setResponseHeaders(request, response);
                responseCode = batch(request, config, response);
                break;
            case DIRECT:
            case MUTATION: {
                setResponseHeaders(request, response);
                final int state = request.getResultState();
                if (state == 1) {
                    log.debug("Reusing cached query [%s]...", request.getQueryId());
                    try (QueryInfo info = request.getQueryInfo();
                            Result<?> result = info.getResult();
                            OutputStream out = request.getCompression().provider().compress(
                                    response.stream(HttpURLConnection.HTTP_OK))) {
                        Result.writeTo(result, info.format, config, out);
                        log.debug("Query [%s] finished successfully", info.qid);
                    }
                    responseCode = HttpURLConnection.HTTP_OK;
                } else if (state == 0) {
                    responseCode = query(request, config, response);
                } else {
                    responseCode = response.send(HttpURLConnection.HTTP_NO_CONTENT);
                }
                break;
            }
            default:
                log.warn("Unsupported %s", request);
                responseCode = response.send(HttpURLConnection.HTTP_BAD_REQUEST,
                        "Unsupported query mode: " + request.getQueryMode());
                break;
        }
        return responseCode;
    }
}
