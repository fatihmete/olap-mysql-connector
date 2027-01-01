/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.fatihmete.trino.olap;

import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.function.BooleanSupplier;

import static com.google.common.base.Preconditions.checkArgument;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

/**
 * StarRocks or Apache Doris all-in-one container (one FE and one BE), reached over the MySQL protocol.
 * <p>
 * Set the environment variable {@code OLAP_TEST_STARROCKS_URL} or {@code OLAP_TEST_DORIS_URL}
 * (e.g. {@code jdbc:mysql://127.0.0.1:9030}) to run the tests against an already running server instead of starting a container;
 * the Stream Load tests then also need {@code OLAP_TEST_<DIALECT>_FE_HTTP_URL} and {@code OLAP_TEST_<DIALECT>_BE_HTTP_URL}.
 */
public final class TestingOlapServer
        implements AutoCloseable
{
    public static final String STARROCKS_IMAGE = "starrocks/allin1-ubuntu:4.2.1";
    public static final String DORIS_IMAGE = "apache/doris:all-in-one-4.1.5";

    private static final int FE_QUERY_PORT = 9030;
    private static final int FE_HTTP_PORT = 8030;
    private static final int FE_HTTPS_PORT = 8443;
    private static final int BE_HTTP_PORT = 8040;
    private static final int BE_HEARTBEAT_PORT = 9050;
    private static final String DORIS_FRONTEND_ALIAS = "fe";
    private static final Duration STARTUP_TIMEOUT = Duration.ofMinutes(5);

    private static final Map<OlapDialectType, TestingOlapServer> SHARED = new EnumMap<>(OlapDialectType.class);
    private static final Map<OlapDialectType, Integer> SHARED_USERS = new EnumMap<>(OlapDialectType.class);

    private final OlapDialectType dialect;

    private final GenericContainer<?> container;
    private final List<GenericContainer<?>> clusterContainers = new ArrayList<>();
    private final Network clusterNetwork;
    private final List<String> backendHttpUrls;
    private final String jdbcUrl;
    private final String frontendHttpUrl;
    private final String backendHttpUrl;

    /**
     * A server shared by the test classes that are running at the same time.
     * Every call must be paired with {@link #releaseShared}; the server stops when its last user releases it.
     */
    public static synchronized TestingOlapServer acquireShared(OlapDialectType dialect)
    {
        TestingOlapServer server = SHARED.computeIfAbsent(dialect, TestingOlapServer::new);
        SHARED_USERS.merge(dialect, 1, Integer::sum);
        return server;
    }

    public static synchronized void releaseShared(OlapDialectType dialect)
    {
        if (SHARED_USERS.merge(dialect, -1, Integer::sum) == 0) {
            SHARED_USERS.remove(dialect);
            SHARED.remove(dialect).close();
        }
    }

    /**
     * A cluster of one frontend and several backends, each in a container of its own.
     * The containers are reached at their addresses in the container network, which are the addresses the backends
     * register with, so the redirects of the frontend can be followed as they are. This needs a host that routes
     * to container networks, which Linux does.
     */
    public static TestingOlapServer cluster(OlapDialectType dialect, int backends)
    {
        return new TestingOlapServer(dialect, backends);
    }

    private TestingOlapServer(OlapDialectType dialect, int backends)
    {
        this.dialect = dialect;
        this.container = null;
        this.backendHttpUrl = null;
        this.clusterNetwork = Network.newNetwork();
        try {
            List<String> backendAddresses = new ArrayList<>();
            String frontendAddress;
            if (dialect == OlapDialectType.STARROCKS) {
                // one process of the all-in-one image per container; the entrypoint of the image only wraps the command
                frontendAddress = startClusterNode(new GenericContainer<>(STARROCKS_IMAGE).withCommand("bash", "-c", "/data/deploy/starrocks/fe/bin/start_fe.sh"));
                for (int backend = 0; backend < backends; backend++) {
                    backendAddresses.add(startClusterNode(new GenericContainer<>(STARROCKS_IMAGE).withCommand("bash", "-c", "/data/deploy/starrocks/be/bin/start_be.sh")));
                }
            }
            else {
                // the image has a role per process; a backend registers itself with the frontend it is given
                frontendAddress = startClusterNode(new GenericContainer<>(DORIS_IMAGE)
                        .withNetworkAliases(DORIS_FRONTEND_ALIAS)
                        .withEnv("DORIS_ROLE", "fe"));
                for (int backend = 0; backend < backends; backend++) {
                    backendAddresses.add(startClusterNode(new GenericContainer<>(DORIS_IMAGE)
                            .withEnv("DORIS_ROLE", "be")
                            .withEnv("FE_MASTER", DORIS_FRONTEND_ALIAS)
                            .withEnv("BE_CONFIG_EXTRA", "enable_file_cache = false")));
                }
            }
            jdbcUrl = format("jdbc:mysql://%s:%s", frontendAddress, FE_QUERY_PORT);
            frontendHttpUrl = format("http://%s:%s", frontendAddress, FE_HTTP_PORT);
            if (dialect == OlapDialectType.STARROCKS) {
                waitFor("frontend", () -> !query("SELECT 1").isEmpty());
                for (String backendAddress : backendAddresses) {
                    execute(format("ALTER SYSTEM ADD BACKEND '%s:%s'", backendAddress, BE_HEARTBEAT_PORT));
                }
            }
            waitFor("backends", () -> aliveBackends() == backends);
            backendHttpUrls = backendAddresses.stream().map(address -> format("http://%s:%s", address, BE_HTTP_PORT)).toList();
            if (dialect == OlapDialectType.STARROCKS) {
                relaxDiskUsageLimits();
            }
            waitForStorage(backends);
        }
        catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    /**
     * Starts a container of the cluster and returns its address in the cluster network.
     */
    private String startClusterNode(GenericContainer<?> node)
    {
        node.withNetwork(clusterNetwork);
        clusterContainers.add(node);
        node.start();
        try {
            return node.execInContainer("hostname", "-i").getStdout().strip();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    /**
     * A server of its own that also accepts TLS connections on its query port and serves HTTPS on a second
     * HTTP port of the frontend, with the certificate and key of the given PKCS #12 keystore.
     */
    public static TestingOlapServer withTls(OlapDialectType dialect, Path keystore, String password)
    {
        checkArgument(dialect == OlapDialectType.STARROCKS, "Not implemented for %s", dialect);
        return new TestingOlapServer(dialect, Optional.of(new GenericContainer<>(STARROCKS_IMAGE)
                .withCopyFileToContainer(MountableFile.forHostPath(keystore, 0644), "/data/deploy/server.p12")
                // the image starts the frontend from this file; the entrypoint is its default command
                .withExposedPorts(FE_HTTPS_PORT)
                .withCommand("bash", "-c", ("printf '\\nssl_keystore_location = /data/deploy/server.p12\\nssl_keystore_password = %s\\nssl_key_password = %s\\nenable_https = true\\n'" +
                        " >> /data/deploy/starrocks/fe/conf/fe.conf && exec ./entrypoint.sh").formatted(password, password))));
    }

    public TestingOlapServer(OlapDialectType dialect)
    {
        this(dialect, Optional.empty());
    }

    private TestingOlapServer(OlapDialectType dialect, Optional<GenericContainer<?>> customContainer)
    {
        this.dialect = dialect;
        this.clusterNetwork = null;
        String externalUrl = System.getenv("OLAP_TEST_" + dialect.name() + "_URL");
        if (customContainer.isEmpty() && externalUrl != null && !externalUrl.isBlank()) {
            container = null;
            jdbcUrl = externalUrl;
            frontendHttpUrl = System.getenv("OLAP_TEST_" + dialect.name() + "_FE_HTTP_URL");
            backendHttpUrl = System.getenv("OLAP_TEST_" + dialect.name() + "_BE_HTTP_URL");
        }
        else {
            container = customContainer
                    .orElseGet(() -> switch (dialect) {
                        case STARROCKS -> new GenericContainer<>(STARROCKS_IMAGE);
                        // The file cache is only used with remote storage, and sizing it divides by the inode count of the
                        // file system, which is zero on some overlay file systems and crashes the backend at startup
                        case DORIS -> new GenericContainer<>(DORIS_IMAGE).withEnv("BE_CONFIG_EXTRA", "enable_file_cache = false");
                    })
                    .withStartupTimeout(STARTUP_TIMEOUT);
            container.addExposedPorts(FE_QUERY_PORT, FE_HTTP_PORT, BE_HTTP_PORT);
            container.start();
            jdbcUrl = format("jdbc:mysql://%s:%s", container.getHost(), container.getMappedPort(FE_QUERY_PORT));
            frontendHttpUrl = format("http://%s:%s", container.getHost(), container.getMappedPort(FE_HTTP_PORT));
            backendHttpUrl = format("http://%s:%s", container.getHost(), container.getMappedPort(BE_HTTP_PORT));
        }
        backendHttpUrls = backendHttpUrl == null ? List.of() : List.of(backendHttpUrl);
        waitFor("backend", () -> aliveBackends() > 0);
        if (dialect == OlapDialectType.STARROCKS) {
            relaxDiskUsageLimits();
        }
        waitForStorage(1);
    }

    /**
     * Whether this is a single container that the tests started, so that commands can be run in it.
     */
    public boolean runsInContainer()
    {
        return container != null;
    }

    /**
     * Runs a command in the container of a server that the tests started, and returns what it printed.
     */
    public String executeInContainer(String... command)
    {
        try {
            Container.ExecResult result = container.execInContainer(command);
            if (result.getExitCode() != 0) {
                throw new RuntimeException("Command failed: " + String.join(" ", command) + "\n" + result.getStdout() + result.getStderr());
            }
            return result.getStdout();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    public void copyToContainer(Path file, String containerPath)
    {
        container.copyFileToContainer(MountableFile.forHostPath(file, 0644), containerPath);
    }

    /**
     * HTTPS address of the frontend of a server created by {@link #withTls}.
     */
    public String getFrontendHttpsUrl()
    {
        return format("https://%s:%s", container.getHost(), container.getMappedPort(FE_HTTPS_PORT));
    }

    /**
     * HTTP addresses of all backends, as reachable from the tests.
     */
    public List<String> getBackendHttpUrls()
    {
        return backendHttpUrls;
    }

    public OlapDialectType getDialect()
    {
        return dialect;
    }

    public String getJdbcUrl()
    {
        return jdbcUrl;
    }

    /**
     * HTTP address of the frontend, for Stream Load.
     */
    public String getFrontendHttpUrl()
    {
        return requireNonNull(frontendHttpUrl, "Set OLAP_TEST_" + dialect.name() + "_FE_HTTP_URL to test Stream Load against an external server");
    }

    /**
     * HTTP address of the backend as reachable from the tests. The backend registers under its address inside the container,
     * so the redirects of the frontend cannot be followed from outside.
     */
    public String getBackendHttpUrl()
    {
        return requireNonNull(backendHttpUrl, "Set OLAP_TEST_" + dialect.name() + "_BE_HTTP_URL to test Stream Load against an external server");
    }

    public String getUsername()
    {
        return "root";
    }

    public Connection createConnection()
            throws SQLException
    {
        Properties properties = new Properties();
        properties.setProperty("user", getUsername());
        properties.setProperty("password", "");
        properties.setProperty("characterEncoding", "utf8");
        properties.setProperty("tinyInt1isBit", "false");
        return DriverManager.getConnection(jdbcUrl, properties);
    }

    public void execute(String sql)
    {
        try (Connection connection = createConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to execute statement: " + sql, e);
        }
    }

    /**
     * Runs a query directly in the remote database and returns the rows as JDBC objects.
     */
    public List<List<Object>> query(String sql)
    {
        try (Connection connection = createConnection();
                Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery(sql)) {
            ResultSetMetaData metadata = resultSet.getMetaData();
            List<List<Object>> rows = new ArrayList<>();
            while (resultSet.next()) {
                List<Object> row = new ArrayList<>();
                for (int column = 1; column <= metadata.getColumnCount(); column++) {
                    row.add(resultSet.getObject(column));
                }
                rows.add(row);
            }
            return rows;
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to execute query: " + sql, e);
        }
    }

    /**
     * A backend is alive before it has reported its disks, and until then no table can be created on it.
     */
    private void waitForStorage(int replicas)
    {
        waitFor("storage", () -> {
            execute("CREATE DATABASE IF NOT EXISTS olap_startup_probe");
            execute("CREATE TABLE IF NOT EXISTS olap_startup_probe.probe (id INT) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '" + replicas + "')");
            execute("DROP DATABASE IF EXISTS olap_startup_probe FORCE");
            return true;
        });
    }

    private void waitFor(String what, BooleanSupplier ready)
    {
        long deadline = System.nanoTime() + STARTUP_TIMEOUT.toNanos();
        RuntimeException lastFailure = null;
        while (System.nanoTime() < deadline) {
            try {
                if (ready.getAsBoolean()) {
                    return;
                }
            }
            catch (RuntimeException e) {
                lastFailure = e;
            }
            try {
                Thread.sleep(2_000);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }
        throw new IllegalStateException("%s %s did not become ready within %s".formatted(dialect, what, STARTUP_TIMEOUT), lastFailure);
    }

    private int aliveBackends()
    {
        try (Connection connection = createConnection();
                Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery("SHOW BACKENDS")) {
            int alive = 0;
            while (resultSet.next()) {
                if (Boolean.parseBoolean(resultSet.getString("Alive"))) {
                    alive++;
                }
            }
            return alive;
        }
        catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * StarRocks refuses to create tablets or load data when the disk holding the container is more than 90-95% full.
     * A test database is tiny, so let it run on a nearly full development machine.
     */
    private void relaxDiskUsageLimits()
    {
        execute("ADMIN SET FRONTEND CONFIG ('storage_usage_soft_limit_percent' = '100')");
        execute("ADMIN SET FRONTEND CONFIG ('storage_usage_hard_limit_percent' = '100')");
        execute("ADMIN SET FRONTEND CONFIG ('storage_usage_soft_limit_reserve_bytes' = '1073741824')");
        execute("ADMIN SET FRONTEND CONFIG ('storage_usage_hard_limit_reserve_bytes' = '1073741824')");
        execute("UPDATE information_schema.be_configs SET value = '100' WHERE name = 'storage_flood_stage_usage_percent'");
        execute("UPDATE information_schema.be_configs SET value = '1073741824' WHERE name = 'storage_flood_stage_left_capacity_bytes'");
    }

    @Override
    public void close()
    {
        if (container != null) {
            container.close();
        }
        clusterContainers.forEach(GenericContainer::close);
        if (clusterNetwork != null) {
            clusterNetwork.close();
        }
    }
}
