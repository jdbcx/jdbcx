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
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URL;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Properties;

import org.testcontainers.containers.ContainerState;
import org.testcontainers.containers.DockerComposeContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testng.SkipException;
import org.testng.annotations.AfterSuite;
import org.testng.annotations.BeforeSuite;

import eu.rekawek.toxiproxy.ToxiproxyClient;

/**
 * Adaptive integration test environment.
 */
@SuppressWarnings("squid:S2187")
public class BaseIntegrationTest {
    static final class ServiceConfig {
        final String name;
        final int port;
        final String healthCheck;
        final boolean container;
        final String address;

        ServiceConfig(String name, int port, Properties props) {
            this(name, port, null, props);
        }

        ServiceConfig(String name, int port, String heathCheck, Properties props) {
            this.name = name;
            this.port = port;
            this.healthCheck = heathCheck == null ? Constants.EMPTY_STRING : heathCheck;

            Option option = Option.of(new String[] { name + ".server", name + " server address", "" });
            String value = option.getValue(props, option.getEffectiveDefaultValue(Constants.EMPTY_STRING));
            if (Checker.isNullOrEmpty(value)) {
                this.container = true;
                this.address = new StringBuilder(name).append(':').append(port).toString();
            } else {
                this.container = false;
                this.address = value;
            }
        }

        String getAddress(DockerComposeContainer<?> containers) {
            return container
                    ? new StringBuilder(containers.getServiceHost(name, port)).append(':')
                            .append(containers.getServicePort(name, port)).toString()
                    : address;
        }
    }

    private static final ServiceConfig CLICKHOUSE;
    private static final ServiceConfig FLIGHTSQL;
    private static final ServiceConfig MARIADB;
    private static final ServiceConfig MYSQL;
    private static final ServiceConfig NEO4J;
    private static final ServiceConfig POSTGRESQL;
    private static final ServiceConfig PROXY; // control port

    private static final List<ServiceConfig> services;
    private static final DockerComposeContainer<?> containers;

    private static final String serverUrl;
    private static final String proxyAddress;
    private static final String proxyTarget;

    static {
        Properties props = new Properties();
        try (InputStream in = Utils.getFileInputStream("test.properties")) {
            props.load(in);
        } catch (Exception e) {
            // ignore
        }
        final String testProperties = System.getenv("JDBCX_TEST_PROPERTIES");
        if (!Checker.isNullOrEmpty(testProperties)) {
            try (InputStream in = new FileInputStream(testProperties)) {
                props.load(in);
            } catch (Exception e) {
                throw new IllegalStateException("Failed to load test properties from " + testProperties, e);
            }
        }

        List<ServiceConfig> list = new ArrayList<>();
        list.add(CLICKHOUSE = new ServiceConfig("clickhouse", 8123, "/ping", props));
        list.add(FLIGHTSQL = new ServiceConfig("flightsql", 31337, props));
        list.add(MARIADB = new ServiceConfig("mariadb", 3306, props));
        list.add(MYSQL = new ServiceConfig("mysql", 3306, props));
        list.add(NEO4J = new ServiceConfig("neo4j", 7687, props));
        list.add(POSTGRESQL = new ServiceConfig("postgresql", 5432, props));
        list.add(PROXY = new ServiceConfig("toxiproxy", 8474, props)); // control port
        services = Collections.unmodifiableList(new ArrayList<>(list));
        proxyAddress = props.getProperty("toxiproxy.proxy", Constants.EMPTY_STRING);
        proxyTarget = props.getProperty("toxiproxy.target", CLICKHOUSE.address);

        String url = Option.SERVER_URL.getValue(props,
                Option.SERVER_URL.getEffectiveDefaultValue(Constants.EMPTY_STRING));
        // https://java.testcontainers.org/features/networking/#exposing-host-ports-to-the-container?
        if (Checker.isNullOrEmpty(url)) {
            // wild guess since host.docker.internal does not work on Linux by default
            url = Utils.getHost("172.17.0.1");
            serverUrl = Utils.format("http://%s:%s%s", Option.SERVER_HOST.getValue(props, url),
                    Option.SERVER_PORT.getValue(props, Option.SERVER_PORT.getEffectiveDefaultValue("8080")),
                    Option.SERVER_CONTEXT.getValue(props, Option.SERVER_CONTEXT.getEffectiveDefaultValue("/")));
        } else {
            serverUrl = url;
        }

        if (!services.stream().anyMatch(s -> s.container)) {
            containers = null;
        } else {
            final File file = new File("target/test-classes/docker-compose.yml");
            if (!file.exists()) {
                try (InputStream in = BaseIntegrationTest.class.getClassLoader()
                        .getResourceAsStream("docker-compose.yml"); OutputStream out = new FileOutputStream(file)) {
                    Stream.pipe(in, out);
                } catch (IOException e) {
                    e.printStackTrace();
                }
            }

            final int defaultTimeout = 30; // seconds
            DockerComposeContainer<?> cc = new DockerComposeContainer<>(file).withOptions("--compatibility");
            for (ServiceConfig s : services) {
                cc = cc.withExposedService(s.name, s.port,
                        s.healthCheck.isEmpty()
                                ? Wait.forListeningPort().withStartupTimeout(Duration.ofSeconds(defaultTimeout))
                                : Wait.forHttp(s.healthCheck).forStatusCode(200)
                                        .withStartupTimeout(Duration.ofSeconds(defaultTimeout)));
            }
            containers = cc.withExposedService(PROXY.name, CLICKHOUSE.port);
        }
    }

    public static String getDeclaredClickHouseServer() {
        return CLICKHOUSE.address;
    }

    public static String getClickHouseServer() {
        return CLICKHOUSE.getAddress(containers);
    }

    public static String getFlightSqlServer() {
        return FLIGHTSQL.getAddress(containers);
    }

    public static String getMariaDbServer() {
        return MARIADB.getAddress(containers);
    }

    public static String getMySqlServer() {
        return MYSQL.getAddress(containers);
    }

    public static String getNeo4JServer() {
        return NEO4J.getAddress(containers);
    }

    public static String getPostgreSqlServer() {
        return POSTGRESQL.getAddress(containers);
    }

    public static String getProxyControlServer() {
        return PROXY.getAddress(containers);
    }

    public static String getProxyServer() {
        if (!Checker.isNullOrEmpty(proxyAddress)) {
            return proxyAddress;
        }
        return PROXY.container && CLICKHOUSE.container
                ? new StringBuilder(containers.getServiceHost(PROXY.name, CLICKHOUSE.port)).append(':')
                        .append(containers.getServicePort(PROXY.name, CLICKHOUSE.port)).toString()
                : PROXY.address;
    }

    public static String getServerUrl() {
        return serverUrl;
    }

    private static String[] splitAddress(String address) {
        final int index = address.lastIndexOf(':');
        if (index <= 0 || index == address.length() - 1) {
            throw new IllegalArgumentException("Invalid address: " + address);
        }
        return new String[] { address.substring(0, index), address.substring(index + 1) };
    }

    private static boolean isReady(ServiceConfig service) {
        final String[] parts = splitAddress(service.address);
        final String host = parts[0];
        final int port = Integer.parseInt(parts[1]);
        if (!service.healthCheck.isEmpty()) {
            HttpURLConnection conn = null;
            try {
                conn = (HttpURLConnection) new URL("http://" + host + ":" + port + service.healthCheck)
                        .openConnection();
                conn.setConnectTimeout(1000);
                conn.setReadTimeout(1000);
                return conn.getResponseCode() == 200;
            } catch (Exception e) {
                return false;
            } finally {
                if (conn != null) {
                    conn.disconnect();
                }
            }
        }
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), 1000);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private static void waitForExternalServices() {
        final long deadline = System.currentTimeMillis() + 180_000L;
        for (ServiceConfig service : services) {
            if (service.container) {
                continue;
            }
            while (!isReady(service)) {
                if (System.currentTimeMillis() > deadline) {
                    throw new IllegalStateException("Timed out waiting for " + service.name + " at " + service.address);
                }
                try {
                    Thread.sleep(500L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while waiting for " + service.name, e);
                }
            }
        }
    }

    private static void initToxiproxy() throws IOException {
        final String[] parts = splitAddress(PROXY.getAddress(containers));
        final ToxiproxyClient client = new ToxiproxyClient(parts[0], Integer.parseInt(parts[1]));
        if (client.getProxyOrNull(CLICKHOUSE.name) == null) {
            client.createProxy(CLICKHOUSE.name, "0.0.0.0:" + CLICKHOUSE.port, proxyTarget);
        }
    }

    @BeforeSuite(groups = { "integration" })
    public static void beforeSuite() {
        try {
            if (containers != null) {
                boolean running = false;
                for (ServiceConfig s : services) {
                    Optional<ContainerState> state = containers.getContainerByServiceName(s.name);
                    if (state.isPresent() && state.get().isRunning()) {
                        running = true;
                        break;
                    }
                }
                if (!running) {
                    containers.start();
                }
            } else {
                waitForExternalServices();
            }
            initToxiproxy();
        } catch (Exception e) {
            throw new IllegalStateException(new StringBuilder()
                    .append("Failed to initialize integration test environment.\r\n")
                    .append("If you prefer to run tests without docker, ")
                    .append("please follow instructions at https://github.com/jdbcx/jdbcx#testing")
                    .toString(), e);
        }
    }

    @AfterSuite(groups = { "integration" })
    public static void afterSuite() {
        if (containers != null) {
            containers.stop();
        }
    }

    protected final void skipTestsIfJdkIsOlderThan(float jdkVersion) {
        if (Float.parseFloat(System.getProperty("java.specification.version")) < jdkVersion) {
            throw new SkipException("Skip the test for JDK older than " + jdkVersion);
        }
    }
}
