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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A catalog whose user StarRocks authenticates against an LDAP directory, with StarRocks reaching the directory
 * over LDAP and over LDAPS.
 * <p>
 * For such a user StarRocks asks the client for the password in clear text, which the MySQL driver only sends
 * over a TLS connection. The test therefore runs against a StarRocks container with a keystore, next to an
 * OpenLDAP container. The StarRocks container reaches the directory at its address on the Docker bridge network,
 * which works on Linux only.
 */
@EnabledOnOs(OS.LINUX)
class TestOlapMySqlLdapLogin
        extends BaseOlapMySqlTest
{
    private static final String PASSWORD = "changeit";
    private static final String LDAP_USER = "alice";
    private static final String LDAP_USER_PASSWORD = "alice-secret";
    private static final String LDAP_ADMIN_DN = "cn=admin,dc=example,dc=org";
    private static final String LDAP_ADMIN_PASSWORD = "admin";

    private Path directory;
    private GenericContainer<?> ldap;
    private String ldapHost;

    @Override
    protected TestingOlapServer acquireServer()
    {
        try {
            directory = Files.createTempDirectory("olap-ldap-test");
            keytool("-genkeypair",
                    "-alias",
                    "server",
                    "-keyalg",
                    "RSA",
                    "-keysize",
                    "2048",
                    "-validity",
                    "30",
                    "-dname",
                    "CN=starrocks-test",
                    "-ext",
                    "SAN=dns:localhost,ip:127.0.0.1",
                    "-keystore",
                    "server.p12",
                    "-storetype",
                    "PKCS12",
                    "-storepass",
                    PASSWORD,
                    "-keypass",
                    PASSWORD);
            keytool("-exportcert", "-alias", "server", "-keystore", "server.p12", "-storepass", PASSWORD, "-file", "server.crt");
            keytool("-importcert", "-noprompt", "-alias", "server", "-file", "server.crt", "-keystore", "trusted.p12", "-storetype", "PKCS12", "-storepass", PASSWORD);
            // a certificate authority that the certificate of the directory does not come from
            keytool("-genkeypair",
                    "-alias",
                    "other",
                    "-keyalg",
                    "RSA",
                    "-keysize",
                    "2048",
                    "-validity",
                    "30",
                    "-dname",
                    "CN=someone-else",
                    "-keystore",
                    "other.p12",
                    "-storetype",
                    "PKCS12",
                    "-storepass",
                    PASSWORD,
                    "-keypass",
                    PASSWORD);
            keytool("-exportcert", "-rfc", "-alias", "other", "-keystore", "other.p12", "-storepass", PASSWORD, "-file", "other-ca.pem");

            // the image creates the directory dc=example,dc=org and a certificate for the host name of its container
            ldap = new GenericContainer<>("osixia/openldap:1.5.0")
                    .withEnv("LDAP_TLS_VERIFY_CLIENT", "never")
                    .waitingFor(Wait.forLogMessage(".*slapd starting.*", 1));
            ldap.start();
            ldapHost = inLdap("hostname").strip();
            String ldapAddress = inLdap("bash", "-c", "hostname -I | cut -d' ' -f1").strip();
            inLdap("bash", "-c", ("printf 'dn: uid=%s,dc=example,dc=org\\nobjectClass: inetOrgPerson\\ncn: Alice\\nsn: Test\\nuid: %s\\nuserPassword: %s\\n'" +
                    " | ldapadd -x -H ldap://localhost -D %s -w %s").formatted(LDAP_USER, LDAP_USER, LDAP_USER_PASSWORD, LDAP_ADMIN_DN, LDAP_ADMIN_PASSWORD));
            Files.writeString(directory.resolve("ldap-ca.pem"), inLdap("cat", "/container/service/slapd/assets/certs/ca.crt"));

            TestingOlapServer tlsServer = TestingOlapServer.withTls(dialect(), directory.resolve("server.p12"), PASSWORD);
            // the certificate of the directory names its host
            tlsServer.executeInContainer("bash", "-c", "echo '%s %s' >> /etc/hosts".formatted(ldapAddress, ldapHost));
            tlsServer.copyToContainer(directory.resolve("ldap-ca.pem"), "/data/deploy/ldap-ca.pem");
            tlsServer.copyToContainer(directory.resolve("other-ca.pem"), "/data/deploy/other-ca.pem");
            return tlsServer;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    protected void releaseServer()
    {
        server.close();
    }

    @AfterAll
    void stopLdap()
    {
        if (ldap != null) {
            ldap.close();
        }
    }

    @Override
    protected void setUpTables()
    {
        onRemote("CREATE TABLE ${schema}.ldap_seed (id BIGINT, name VARCHAR(40)) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        onRemote("INSERT INTO ${schema}.ldap_seed VALUES (1, 'one'), (2, 'two')");
        onRemote("CREATE USER '" + LDAP_USER + "' IDENTIFIED WITH authentication_ldap_simple AS 'uid=" + LDAP_USER + ",dc=example,dc=org'");
        onRemote("GRANT ALL ON DATABASE ${schema} TO USER '" + LDAP_USER + "'");
        onRemote("GRANT ALL ON ALL TABLES IN DATABASE ${schema} TO USER '" + LDAP_USER + "'");
        frontendConfig("authentication_ldap_simple_server_host", ldapHost);
        frontendConfig("authentication_ldap_simple_bind_base_dn", "dc=example,dc=org");
        frontendConfig("authentication_ldap_simple_user_search_attr", "uid");
        frontendConfig("authentication_ldap_simple_bind_root_dn", LDAP_ADMIN_DN);
        frontendConfig("authentication_ldap_simple_bind_root_pwd", LDAP_ADMIN_PASSWORD);
    }

    /**
     * One test, because the way StarRocks reaches the directory is a setting of the whole frontend.
     */
    @Test
    void testLoginOverLdapAndLdaps()
    {
        // plain LDAP between StarRocks and the directory
        frontendConfig("authentication_ldap_simple_server_port", "389");
        frontendConfig("authentication_ldap_simple_ssl_conn_allow_insecure", "true");
        assertLoginWorks();
        assertLoginIsRefused();

        // LDAPS, with the certificate of the directory checked against its certificate authority
        frontendConfig("authentication_ldap_simple_server_port", "636");
        frontendConfig("authentication_ldap_simple_ssl_conn_allow_insecure", "false");
        frontendConfig("authentication_ldap_simple_ssl_conn_trust_store_path", "/data/deploy/ldap-ca.pem");
        assertLoginWorks();
        assertLoginIsRefused();

        // LDAPS with another certificate authority: StarRocks does not accept the directory, so nobody logs in.
        // This shows that the connection above was encrypted and its certificate verified
        frontendConfig("authentication_ldap_simple_ssl_conn_trust_store_path", "/data/deploy/other-ca.pem");
        String catalog = createCatalog(LDAP_USER_PASSWORD, "sslMode=VERIFY_IDENTITY" + truststore());
        assertThat(query("SELECT count(*) FROM " + catalog + "." + schema + ".ldap_seed")).failure().rootCause().hasMessageContaining(ldapHost + ":636");
    }

    private void assertLoginWorks()
    {
        String catalog = createCatalog(LDAP_USER_PASSWORD, "sslMode=VERIFY_IDENTITY" + truststore());
        String table = catalog + "." + schema + ".ldap_" + randomNameSuffix();
        assertThat(query("SELECT count(*) FROM " + catalog + "." + schema + ".ldap_seed")).matches("VALUES BIGINT '2'").isFullyPushedDown();
        // the statements run as the LDAP user
        assertThat(query("SELECT CAST(u AS varchar) FROM TABLE(" + catalog + ".system.query(query => 'SELECT current_user() AS u'))"))
                .matches("VALUES CAST('''" + LDAP_USER + "''@''%''' AS varchar)");
        assertUpdate("CREATE TABLE " + table + " WITH (distributed_by = ARRAY['nationkey']) AS SELECT nationkey, name FROM tpch.tiny.nation", 25);
        assertUpdate("INSERT INTO " + table + " VALUES (100, 'extra')", 1);
        assertThat(query("SELECT count(*) FROM " + table)).matches("VALUES BIGINT '26'");
        assertUpdate("DROP TABLE " + table);
        // the frontend is asked first and checks the password; the backend it names is reached at the address given here
        assertStreamLoadWorks(ImmutableMap.of("olap.stream-load.fe-urls", server.getFrontendHttpUrl(), "olap.stream-load.be-urls", server.getBackendHttpUrl()));
    }

    /**
     * Stream Load sends the user and the password to the HTTP ports, where StarRocks checks them against the
     * directory as well.
     */
    private void assertStreamLoadWorks(Map<String, String> addresses)
    {
        String catalog = "olap_" + randomNameSuffix();
        getQueryRunner().createCatalog(catalog, "olap_mysql", ImmutableMap.<String, String>builder()
                .put("connection-url", server.getJdbcUrl() + "?sslMode=VERIFY_IDENTITY" + truststore())
                .put("connection-user", LDAP_USER)
                .put("connection-password", LDAP_USER_PASSWORD)
                .put("olap.insert-mode", "STREAM_LOAD")
                .put("olap.stream-load.batch-size", "16kB")
                .putAll(addresses)
                .buildOrThrow());
        String table = catalog + "." + schema + ".ldap_load_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + table + " WITH (distributed_by = ARRAY['custkey']) AS SELECT custkey, name, 'ok' AS comment FROM tpch.tiny.customer", 1500);
        assertUpdate("INSERT INTO " + table + " SELECT custkey + 1500, name, 'ok' FROM tpch.tiny.customer", 1500);
        assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM " + table)).matches("VALUES (BIGINT '3000', BIGINT '3000')");
        // a rejected row, five characters in ten bytes for a column of eight bytes: the transactions are aborted as the LDAP user, nothing stays
        assertThat(query("INSERT INTO " + table + " SELECT custkey, name, IF(custkey = 1500, 'üüüüü', 'no') FROM tpch.tiny.customer"))
                .failure().hasMessageContaining("Stream Load failed to load into");
        assertThat(query("SELECT count(*) FROM " + table + " WHERE comment = 'no'")).matches("VALUES BIGINT '0'");
        assertUpdate("DROP TABLE " + table);
    }

    private void assertLoginIsRefused()
    {
        String wrongPassword = createCatalog("not-the-password", "sslMode=VERIFY_IDENTITY" + truststore());
        assertThat(query("SELECT count(*) FROM " + wrongPassword + "." + schema + ".ldap_seed")).failure().rootCause().hasMessageContaining("Invalid Credentials");
        // StarRocks would accept the password on a plain connection, but the driver does not send it in clear text
        String withoutTls = createCatalog(LDAP_USER_PASSWORD, "sslMode=DISABLED");
        assertThat(query("SELECT count(*) FROM " + withoutTls + "." + schema + ".ldap_seed")).failure().rootCause().hasMessageContaining("SSL connection required for plugin");
    }

    private void frontendConfig(String name, String value)
    {
        server.execute("ADMIN SET FRONTEND CONFIG ('%s' = '%s')".formatted(name, value));
    }

    private String truststore()
    {
        return "&trustCertificateKeyStoreUrl=" + directory.resolve("trusted.p12").toUri() + "&trustCertificateKeyStoreType=PKCS12&trustCertificateKeyStorePassword=" + PASSWORD;
    }

    private String createCatalog(String password, String urlParameters)
    {
        String catalog = "olap_" + randomNameSuffix();
        getQueryRunner().createCatalog(catalog, "olap_mysql", ImmutableMap.of(
                "connection-url", server.getJdbcUrl() + "?" + urlParameters,
                "connection-user", LDAP_USER,
                "connection-password", password));
        return catalog;
    }

    private String inLdap(String... command)
    {
        try {
            Container.ExecResult result = ldap.execInContainer(command);
            assertThat(result.getExitCode()).describedAs(result.getStdout() + result.getStderr()).isZero();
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

    private void keytool(String... arguments)
    {
        try {
            List<String> command = ImmutableList.<String>builder().add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString()).add(arguments).build();
            Process process = new ProcessBuilder(command)
                    .directory(directory.toFile())
                    .redirectErrorStream(true)
                    .start();
            String output = new String(process.getInputStream().readAllBytes(), ISO_8859_1);
            assertThat(process.waitFor()).describedAs(output).isZero();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }
}
