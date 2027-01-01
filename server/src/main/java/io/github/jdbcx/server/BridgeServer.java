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
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.RemovalListener;
import com.github.benmanes.caffeine.cache.Scheduler;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import io.github.jdbcx.Checker;
import io.github.jdbcx.Compression;
import io.github.jdbcx.ConfigManager;
import io.github.jdbcx.Constants;
import io.github.jdbcx.Format;
import io.github.jdbcx.Logger;
import io.github.jdbcx.LoggerFactory;
import io.github.jdbcx.Option;
import io.github.jdbcx.Result;
import io.github.jdbcx.Threads;
import io.github.jdbcx.Utils;
import io.github.jdbcx.Version;
import io.github.jdbcx.WrappedDriver;
import io.github.jdbcx.driver.ConnectionManager;
import io.github.jdbcx.driver.ManagedConnection;
import io.github.jdbcx.driver.WrappedConnection;
import io.github.jdbcx.executor.WebExecutor;
import io.micrometer.core.instrument.binder.cache.CaffeineCacheMetrics;
import io.micrometer.core.instrument.binder.system.UptimeMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

public abstract class BridgeServer implements RemovalListener<String, QueryInfo> {
    private static final Logger log = LoggerFactory.getLogger(BridgeServer.class);

    public static final String CLAIM_ALLOWED_HOSTS = "allowed_hosts";
    public static final String CLAIM_ALLOWED_IPS = "allowed_ips";
    public static final String CLAIM_SUBJECT = "sub";

    public static final String HEADER_ACCEPT_RANGES = "accept-ranges";
    public static final String HEADER_AUTHORIZATION = WebExecutor.HEADER_AUTHORIZATION.toLowerCase(Locale.ROOT);
    public static final String HEADER_CONNECTION = "connection";
    public static final String HEADER_CONTENT_ENCODING = "content-encoding";
    public static final String HEADER_CONTENT_TYPE = "content-type";
    public static final String HEADER_LOCATION = "location";

    public static final String METHOD_HEAD = "HEAD";

    public static final String PARAM_SUBJECT = "subject";
    public static final String PARAM_HOSTS = "hosts";
    public static final String PARAM_IPS = "ips";
    public static final String PARAM_EXPIRES = "expires";

    public static final String PATH_CONFIG = "config";
    public static final String PATH_ENCRYPT = "encrypt";
    public static final String PATH_ERROR = "error/";
    public static final String PATH_LLMS_TXT = "llms.txt";
    public static final String PATH_METRICS = "metrics";
    public static final String PATH_REGISTER = "register";

    public static final String CONNECTION_CLOSE = "close";
    public static final String RANGE_NONE = "none";

    public static final int MAX_DB_POOL_SIZE = 1024;
    public static final String THREAD_PREFIX = "JdbcxServer-";
    public static final int TOO_MANY_REQUESTS = 429;
    public static final String OVERLOAD_MSG = "Server is overloaded, please retry in a few seconds. "
            + "Consider using async query mode and polling for results.";

    public static final long DEFAULT_USER_LIMIT = 100L;
    public static final long DEFAULT_REQUEST_LIMIT = 10000L;

    public static final Option OPTION_DATASOURCE_CONFIG = Option.of("server.datasource.config",
            "Path to HikariCP configuration file, defaults to datasource.properties in current directory",
            "datasource.properties");
    public static final Option OPTION_USER_LIMIT = Option.ofLong("server.user.limit",
            "Maximum number of authorized users will be kept in memory, zero or negative number means "
                    + DEFAULT_USER_LIMIT + ".",
            DEFAULT_USER_LIMIT);
    public static final Option OPTION_REQUEST_LIMIT = Option.ofLong("server.request.limit",
            "Maximum submitted requests will be kept in memory, zero or negative number means " + DEFAULT_REQUEST_LIMIT
                    + ".",
            DEFAULT_REQUEST_LIMIT);
    public static final Option OPTION_REQUEST_TIMEOUT = Option.of("server.request.timeout",
            "Milliseconds before a submitted request expires, zero or negative number means no expiration.", "10000");
    public static final Option OPTION_QUERY_TIMEOUT = Option.of("server.query.timeout",
            "Maximum query execution time in millisecond.", "30000");
    public static final Option OPTION_QUERY_PASSTHRU = Option.ofBool("server.passthru",
            "Whether to enable query configuration pass-through or not.", false);

    public static final Option OPTION_BACKLOG = Option.of("server.backlog", "Server backlog", "0");
    public static final Option OPTION_THREADS = Option.of("server.threads",
            "Maximum size of the thread pool, also applied to HikariCP max pool size.",
            String.valueOf(Math.max(Threads.DEFAULT_POOL_SIZE, Constants.MIN_CORE_THREADS * 2)));

    private final PrometheusMeterRegistry promRegistry;

    private final Cache<String, ServerAcl> acls;
    private final Cache<String, String> errors;
    private final Cache<String, QueryInfo> queries;

    protected final HikariDataSource datasource;
    protected final long queryTimeout;
    protected final boolean queryPassThru;

    protected final boolean auth;
    protected final String host;
    protected final int port;
    protected final String baseUrl;
    protected final String context;
    protected final int backlog;
    protected final int threads;

    protected final ExecutorService fastPool;
    protected final Semaphore querySemaphore;

    protected final String tag;

    protected final Format defaultFormat;
    protected final Compression defaultCompress;

    private final ConfigManager cm;
    private final Properties essentials;
    private final RequestRouter router;

    protected BridgeServer(Properties props) {
        auth = Boolean.parseBoolean(Option.SERVER_AUTH.getJdbcxValue(props));
        host = Option.SERVER_HOST.getJdbcxValue(props);
        port = Integer.parseInt(Option.SERVER_PORT.getJdbcxValue(props));

        final String url = Option.SERVER_URL.getJdbcxValue(props);
        if (Checker.isNullOrEmpty(url)) {
            String path = Option.SERVER_CONTEXT.getJdbcxValue(props);
            if (Checker.isNullOrEmpty(path)) {
                path = "/";
            } else {
                if (path.charAt(0) != '/') {
                    path = "/".concat(path);
                }
                if (path.charAt(path.length() - 1) != '/') {
                    path = path.concat("/");
                }
            }
            context = path;
            baseUrl = Utils.format("http://%s:%d%s", Checker.isNullOrEmpty(host) ? "127.0.0.1" : host, port, context);
        } else {
            int index = url.indexOf(Constants.PROTOCOL_DELIMITER);
            if (index == -1) {
                throw new IllegalArgumentException(Utils.format("Invalid %s [%s]", Option.SERVER_URL.getName(), url));
            }
            index = url.indexOf('/', index + 3);
            if (index == -1) {
                context = "/";
                baseUrl = url.concat(context);
            } else {
                baseUrl = url.charAt(url.length() - 1) == '/' ? url : url.concat("/");
                context = baseUrl.substring(index);
            }
        }

        log.debug("Instantiating configuration manager...");
        final ConfigManager configManager = ConfigManager.newInstance(props);
        configManager.decrypt(props, null); // in case there's anything encrypted

        log.debug("Initializing metrics registry...");
        promRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        promRegistry.config().commonTags("instance", baseUrl);
        new UptimeMetrics().bindTo(promRegistry);

        int confThreads = Integer.parseInt(OPTION_THREADS.getJdbcxValue(props));
        if (confThreads > 0) {
            threads = Math.max(Constants.MIN_CORE_THREADS, confThreads);
            int maxSize = threads * 2;
            int queueSize = threads * 4;
            fastPool = Threads.newPool(THREAD_PREFIX, threads, maxSize, queueSize, Duration.ofSeconds(60L).toMillis(),
                    true, new ThreadPoolExecutor.CallerRunsPolicy());
            querySemaphore = new Semaphore(threads);
            log.debug("Pools: fast[core=%d,max=%d,queue=%d], querySemaphore=%d",
                    threads, maxSize, queueSize, threads);
        } else {
            threads = 0;
            fastPool = null;
            querySemaphore = null;
        }

        log.debug("Initializing connection pool...");
        final String dsConfigFile = OPTION_DATASOURCE_CONFIG.getJdbcxValue(props);
        HikariConfig config = null;
        if (!Checker.isNullOrEmpty(dsConfigFile)) {
            log.debug("Loading HikariConfig from [%s]...", dsConfigFile);
            try {
                config = new HikariConfig(configManager.load(dsConfigFile, props));
            } catch (Exception e) {
                log.warn(e.getMessage());
            }
        }
        if (config == null) {
            Properties properties = new Properties(props);
            String key = "jdbcUrl";
            properties.setProperty(key, properties.getProperty(key, ConnectionManager.JDBCX_PREFIX));
            config = new HikariConfig(properties);
        }
        if (config.getPoolName() == null || config.getPoolName().startsWith("HikariPool-")) {
            config.setPoolName("default");
        }
        config.setMetricRegistry(promRegistry);
        if (threads > 0) {
            config.setMaximumPoolSize(threads * 2);
            config.setMinimumIdle(threads);
        } else {
            config.setMaximumPoolSize(Math.max(Constants.DETECTED_PROCESSORS * 2, MAX_DB_POOL_SIZE));
            config.setMinimumIdle(0);
        }
        log.debug("HikariCP pool configured from server.threads: maxPoolSize=%d, minIdle=%d",
                config.getMaximumPoolSize(), config.getMinimumIdle());
        if (Utils.startsWith(config.getJdbcUrl(), ConnectionManager.JDBCX_PREFIX, true)) {
            config.setDriverClassName(WrappedDriver.class.getName()); // activate the driver
            // FIXME needs a better way to pass all JDBCX properties from server to driver
            for (Option o : new Option[] { Option.CONFIG_PATH, Option.SERVER_AUTH, Option.SERVER_URL,
                    Option.SERVER_TOKEN, Option.TENANT }) {
                config.addDataSourceProperty(o.getJdbcxName(), o.getJdbcxValue(props));
            }
        }
        datasource = new HikariDataSource(config);
        try (Connection conn = datasource.getConnection()) {
            WrappedConnection wrappedConn = conn.unwrap(WrappedConnection.class);
            cm = wrappedConn != null ? wrappedConn.getManager().getConfigManager() : configManager;
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }

        queryTimeout = Long.parseLong(OPTION_QUERY_TIMEOUT.getJdbcxValue(props));
        queryPassThru = Boolean.parseBoolean(OPTION_QUERY_PASSTHRU.getJdbcxValue(props));

        final long userLimit = Long.parseLong(OPTION_USER_LIMIT.getJdbcxValue(props));
        final long requestLimit = Long.parseLong(OPTION_REQUEST_LIMIT.getJdbcxValue(props));
        final long requestTimeout = Long.parseLong(OPTION_REQUEST_TIMEOUT.getJdbcxValue(props));

        log.debug("Initializing query cache...");
        acls = Caffeine.newBuilder().maximumSize(userLimit > 0L ? userLimit : DEFAULT_USER_LIMIT).recordStats().build();
        CaffeineCacheMetrics.monitor(promRegistry, acls, "acl");

        // TODO load persistent requests from disk file or database
        errors = Caffeine.newBuilder().maximumSize(requestLimit > 0L ? requestLimit : DEFAULT_REQUEST_LIMIT)
                .recordStats().build();
        CaffeineCacheMetrics.monitor(promRegistry, errors, "error");

        Caffeine<String, QueryInfo> builder = Caffeine.newBuilder()
                .maximumSize(requestLimit > 0L ? requestLimit : DEFAULT_REQUEST_LIMIT).removalListener(this);
        if (requestTimeout > 0L) {
            builder.expireAfterWrite(requestTimeout, TimeUnit.MILLISECONDS).scheduler(Scheduler.systemScheduler());
        }
        queries = builder.recordStats().build();
        CaffeineCacheMetrics.monitor(promRegistry, queries, "query");

        backlog = Integer.parseInt(OPTION_BACKLOG.getJdbcxValue(props));

        tag = Option.TAG.getJdbcxValue(props);

        defaultFormat = Format.valueOf(Option.SERVER_FORMAT.getJdbcxValue(props));
        defaultCompress = Compression.valueOf(Option.SERVER_COMPRESSION.getJdbcxValue(props));

        essentials = new Properties();
        Option.SERVER_AUTH.setValue(essentials, Boolean.toString(auth));
        Option.SERVER_URL.setValue(essentials, baseUrl);
        if (!Checker.isNullOrEmpty(tag)) {
            Option.TAG.setValue(essentials, tag);
        }
        if (defaultFormat != null) {
            Option.SERVER_FORMAT.setValue(essentials, defaultFormat.name());
        }
        if (defaultCompress != null && defaultCompress != Compression.NONE) {
            Option.SERVER_COMPRESSION.setValue(essentials, defaultCompress.name());
        }

        final QueryHandler queryHandler = new QueryHandler(datasource, cm, auth, acls, queries, errors, querySemaphore,
                baseUrl, defaultFormat, defaultCompress, queryPassThru);
        final ConfigHandler configHandler = new ConfigHandler(datasource, essentials);
        final StatusHandler statusHandler = new StatusHandler(promRegistry, errors);
        router = new RequestRouter().addExact(null, PATH_METRICS, statusHandler::handleMetrics)
                .addPrefix(null, PATH_CONFIG, configHandler).addPrefix(null, PATH_ERROR, statusHandler::handleError)
                .addExact(null, PATH_LLMS_TXT, statusHandler::handleLlmsTxt)
                .addExact(null, PATH_ENCRYPT, queryHandler::handleEncrypt)
                .addExact(null, PATH_REGISTER, queryHandler::handleRegister).setFallback(queryHandler::handleQuery);

        log.info("Initialized bridge server with below configuration:\n%s", essentials);
    }

    protected final int dispatch(ServerRequest request, ServerResponse response) throws IOException {
        String path = request.getPath();
        if (!path.startsWith(context)) {
            throw new IOException(Utils.format("Request URI must starts with [%s]", context));
        }
        path = path.substring(context.length());
        if (!path.isEmpty() && path.charAt(0) == '/') {
            path = path.substring(1);
        }
        return router.handle(request.withPath(path), response);
    }

    protected final Properties getConfig() {
        Properties props = new Properties();
        props.putAll(essentials);
        return props;
    }

    public final String getBaseUrl() {
        return baseUrl;
    }

    public abstract void start();

    public void stop() {
        log.debug("Invaliding query cache: %s", queries.stats());
        queries.invalidateAll();
        log.debug("Remaining entries in query cache: %s", queries.asMap());

        log.debug("Stoping connection pool: %s", datasource);
        datasource.close();
    }

    public static void main(String[] args) {
        final BridgeServer server = Utils.getService(BridgeServer.class);

        Runtime.getRuntime().addShutdownHook(new Thread(server::stop));

        server.start();
    }

    @Override
    public void onRemoval(String key, QueryInfo value, RemovalCause cause) {
        if (value != null) {
            log.debug("Releasing cached query [%s] due to %s", key, cause);
            final Result<?> result = value.getResult();
            if (result != null && result.isActive()) {
                log.debug(
                        "Released cached query [%s] without closing associated resources as they are currently in use by other processes",
                        key);
            } else {
                value.close();
                log.debug("Released cached query [%s] and all associated resources", key);
            }
        }
    }
}
