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

import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

final class TestOlapMySqlConfig
{
    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(OlapMySqlConfig.class)
                .setDialect(OlapDialectType.STARROCKS)
                .setCaseSensitiveStrings(true)
                .setConvertAvgToSumCount(false));
    }

    @Test
    void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("olap.dialect", "doris")
                .put("olap.case-sensitive-strings", "false")
                .put("olap.convert-avg-to-sum-count", "true")
                .buildOrThrow();

        OlapMySqlConfig expected = new OlapMySqlConfig()
                .setDialect(OlapDialectType.DORIS)
                .setCaseSensitiveStrings(false)
                .setConvertAvgToSumCount(true);

        assertFullMapping(properties, expected);
    }

    @Test
    void testStreamLoadDefaults()
    {
        assertRecordedDefaults(recordDefaults(OlapStreamLoadConfig.class)
                .setInsertMode(OlapInsertMode.JDBC)
                .setFrontendUrls(null)
                .setBackendUrls(null)
                .setBatchSize(DataSize.of(32, MEGABYTE))
                .setTimeout(new Duration(10, MINUTES))
                .setConnectTimeout(new Duration(10, SECONDS))
                .setRequestTimeout(new Duration(1, MINUTES))
                .setLoadRequestTimeout(new Duration(5, MINUTES))
                .setMaxRetries(1)
                .setTruststorePath(null)
                .setTruststorePassword(null));
    }

    @Test
    void testStreamLoadExplicitPropertyMappings()
            throws IOException
    {
        Path truststore = Files.createTempFile("truststore", ".p12");
        truststore.toFile().deleteOnExit();
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("olap.insert-mode", "STREAM_LOAD")
                .put("olap.stream-load.fe-urls", "http://fe1:8030, http://fe2:8030")
                .put("olap.stream-load.be-urls", "http://be1:8040")
                .put("olap.stream-load.batch-size", "8MB")
                .put("olap.stream-load.timeout", "1m")
                .put("olap.stream-load.connect-timeout", "3s")
                .put("olap.stream-load.request-timeout", "20s")
                .put("olap.stream-load.load-request-timeout", "40s")
                .put("olap.stream-load.max-retries", "3")
                .put("olap.stream-load.truststore-path", truststore.toString())
                .put("olap.stream-load.truststore-password", "secret")
                .buildOrThrow();

        OlapStreamLoadConfig expected = new OlapStreamLoadConfig()
                .setInsertMode(OlapInsertMode.STREAM_LOAD)
                .setFrontendUrls("http://fe1:8030,http://fe2:8030")
                .setBackendUrls("http://be1:8040")
                .setBatchSize(DataSize.of(8, MEGABYTE))
                .setTimeout(new Duration(1, MINUTES))
                .setConnectTimeout(new Duration(3, SECONDS))
                .setRequestTimeout(new Duration(20, SECONDS))
                .setLoadRequestTimeout(new Duration(40, SECONDS))
                .setMaxRetries(3)
                .setTruststorePath(truststore.toFile())
                .setTruststorePassword("secret");

        assertFullMapping(properties, expected);
    }

    @Test
    void testStreamLoadValidation()
    {
        assertThat(new OlapStreamLoadConfig().isFrontendUrlsValid()).isTrue();
        assertThat(new OlapStreamLoadConfig().setInsertMode(OlapInsertMode.STREAM_LOAD).isFrontendUrlsValid()).isFalse();
        assertThat(new OlapStreamLoadConfig().setInsertMode(OlapInsertMode.STREAM_LOAD).setFrontendUrls("http://fe:8030").isFrontendUrlsValid()).isTrue();
        assertThat(new OlapStreamLoadConfig().setFrontendUrls("http://fe:8030/").isUrlsValid()).isTrue();
        assertThat(new OlapStreamLoadConfig().setFrontendUrls("fe:8030").isUrlsValid()).isFalse();
        assertThat(new OlapStreamLoadConfig().setBackendUrls("http://be:8040/api").isUrlsValid()).isFalse();
    }
}
