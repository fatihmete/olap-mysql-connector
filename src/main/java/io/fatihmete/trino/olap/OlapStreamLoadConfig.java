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

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.ConfigSecuritySensitive;
import io.airlift.configuration.validation.FileExists;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxDataSize;
import io.airlift.units.MinDataSize;
import io.airlift.units.MinDuration;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import java.io.File;
import java.net.URI;
import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

public class OlapStreamLoadConfig
{
    private OlapInsertMode insertMode = OlapInsertMode.JDBC;
    private List<URI> frontendUrls = ImmutableList.of();
    private List<URI> backendUrls = ImmutableList.of();
    private DataSize batchSize = DataSize.of(32, MEGABYTE);
    private Duration timeout = new Duration(10, MINUTES);
    private Duration connectTimeout = new Duration(10, SECONDS);
    private Duration requestTimeout = new Duration(1, MINUTES);
    private Duration loadRequestTimeout = new Duration(5, MINUTES);
    private int maxRetries = 1;
    private Optional<File> truststorePath = Optional.empty();
    private Optional<String> truststorePassword = Optional.empty();

    @NotNull
    public OlapInsertMode getInsertMode()
    {
        return insertMode;
    }

    @Config("olap.insert-mode")
    @ConfigDescription("How INSERT and CREATE TABLE AS write rows: JDBC or STREAM_LOAD")
    public OlapStreamLoadConfig setInsertMode(OlapInsertMode insertMode)
    {
        this.insertMode = insertMode;
        return this;
    }

    @NotNull
    public List<URI> getFrontendUrls()
    {
        return frontendUrls;
    }

    @Config("olap.stream-load.fe-urls")
    @ConfigDescription("Comma-separated HTTP URLs of the frontends, for example http://fe1:8030,http://fe2:8030")
    public OlapStreamLoadConfig setFrontendUrls(String frontendUrls)
    {
        this.frontendUrls = parseUrls(frontendUrls);
        return this;
    }

    @NotNull
    public List<URI> getBackendUrls()
    {
        return backendUrls;
    }

    @Config("olap.stream-load.be-urls")
    @ConfigDescription("Comma-separated HTTP URLs of the backends. When set, data is sent to these addresses instead of the ones the frontend redirects to")
    public OlapStreamLoadConfig setBackendUrls(String backendUrls)
    {
        this.backendUrls = parseUrls(backendUrls);
        return this;
    }

    @NotNull
    @MinDataSize("1kB")
    @MaxDataSize("90MB")
    public DataSize getBatchSize()
    {
        return batchSize;
    }

    @Config("olap.stream-load.batch-size")
    @ConfigDescription("Amount of encoded data a writer sends in one load transaction")
    public OlapStreamLoadConfig setBatchSize(DataSize batchSize)
    {
        this.batchSize = batchSize;
        return this;
    }

    @NotNull
    @MinDuration("1s")
    public Duration getTimeout()
    {
        return timeout;
    }

    @Config("olap.stream-load.timeout")
    @ConfigDescription("Time after which the remote database aborts a load transaction that is not committed")
    public OlapStreamLoadConfig setTimeout(Duration timeout)
    {
        this.timeout = timeout;
        return this;
    }

    @NotNull
    @MinDuration("1ms")
    public Duration getConnectTimeout()
    {
        return connectTimeout;
    }

    @Config("olap.stream-load.connect-timeout")
    @ConfigDescription("Time to wait for a connection to a frontend or a backend")
    public OlapStreamLoadConfig setConnectTimeout(Duration connectTimeout)
    {
        this.connectTimeout = connectTimeout;
        return this;
    }

    @NotNull
    @MinDuration("1ms")
    public Duration getRequestTimeout()
    {
        return requestTimeout;
    }

    @Config("olap.stream-load.request-timeout")
    @ConfigDescription("Time a request that begins, commits or aborts a load transaction may take")
    public OlapStreamLoadConfig setRequestTimeout(Duration requestTimeout)
    {
        this.requestTimeout = requestTimeout;
        return this;
    }

    @NotNull
    @MinDuration("1ms")
    public Duration getLoadRequestTimeout()
    {
        return loadRequestTimeout;
    }

    @Config("olap.stream-load.load-request-timeout")
    @ConfigDescription("Time a request that sends or prepares one batch may take")
    public OlapStreamLoadConfig setLoadRequestTimeout(Duration loadRequestTimeout)
    {
        this.loadRequestTimeout = loadRequestTimeout;
        return this;
    }

    @Min(0)
    @Max(10)
    public int getMaxRetries()
    {
        return maxRetries;
    }

    @Config("olap.stream-load.max-retries")
    @ConfigDescription("How often a batch is loaded again, in a new transaction and on another backend, after a connection failure or a timeout")
    public OlapStreamLoadConfig setMaxRetries(int maxRetries)
    {
        this.maxRetries = maxRetries;
        return this;
    }

    @NotNull
    public Optional<@FileExists File> getTruststorePath()
    {
        return truststorePath;
    }

    @Config("olap.stream-load.truststore-path")
    @ConfigDescription("Truststore with the certificates to accept from https frontend and backend addresses, instead of the trust store of the JVM")
    public OlapStreamLoadConfig setTruststorePath(File truststorePath)
    {
        this.truststorePath = Optional.ofNullable(truststorePath);
        return this;
    }

    @NotNull
    public Optional<String> getTruststorePassword()
    {
        return truststorePassword;
    }

    @Config("olap.stream-load.truststore-password")
    @ConfigSecuritySensitive
    @ConfigDescription("Password of the truststore")
    public OlapStreamLoadConfig setTruststorePassword(String truststorePassword)
    {
        this.truststorePassword = Optional.ofNullable(truststorePassword);
        return this;
    }

    @AssertTrue(message = "olap.stream-load.fe-urls must be set when olap.insert-mode is STREAM_LOAD")
    public boolean isFrontendUrlsValid()
    {
        return insertMode != OlapInsertMode.STREAM_LOAD || !frontendUrls.isEmpty();
    }

    @AssertTrue(message = "olap.stream-load.fe-urls and olap.stream-load.be-urls must be http or https URLs without a path")
    public boolean isUrlsValid()
    {
        return ImmutableList.<URI>builder().addAll(frontendUrls).addAll(backendUrls).build().stream()
                .allMatch(url -> url.getHost() != null &&
                        ("http".equals(url.getScheme()) || "https".equals(url.getScheme())) &&
                        (url.getPath() == null || url.getPath().isEmpty() || url.getPath().equals("/")));
    }

    private static List<URI> parseUrls(String urls)
    {
        if (urls == null) {
            return ImmutableList.of();
        }
        return Splitter.on(',').trimResults().omitEmptyStrings().splitToStream(urls)
                .map(URI::create)
                .collect(toImmutableList());
    }
}
