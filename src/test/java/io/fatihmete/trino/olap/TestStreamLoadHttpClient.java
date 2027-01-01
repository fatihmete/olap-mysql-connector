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
import com.google.common.collect.ImmutableSet;
import com.sun.net.httpserver.HttpServer;
import io.airlift.units.Duration;
import io.trino.plugin.jdbc.credential.StaticCredentialProvider;
import io.trino.spi.TrinoException;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * The time limits and the failure classification of Stream Load requests, against local servers that misbehave.
 */
@TestInstance(PER_CLASS)
class TestStreamLoadHttpClient
{
    private static final ConnectorIdentity IDENTITY = ConnectorIdentity.ofUser("test");

    // accepts connections and never reads or answers
    private ServerSocket silent;
    private HttpServer http;
    private final AtomicInteger requests = new AtomicInteger();

    @BeforeAll
    void start()
            throws IOException
    {
        silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        http = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        http.createContext("/", exchange -> {
            try (exchange) {
                requests.incrementAndGet();
                exchange.getRequestBody().readAllBytes();
                String path = exchange.getRequestURI().getPath();
                int status = path.startsWith("/unavailable") ? 503 : path.startsWith("/forbidden") ? 403 : 200;
                byte[] response = "{\"Status\":\"OK\"}".getBytes(UTF_8);
                exchange.sendResponseHeaders(status, response.length);
                exchange.getResponseBody().write(response);
            }
        });
        http.start();
    }

    @AfterAll
    void stop()
            throws IOException
    {
        silent.close();
        http.stop(0);
    }

    @Test
    void testRequestWithoutAnswerTimesOut()
    {
        URI backend = URI.create("http://127.0.0.1:" + silent.getLocalPort());
        StreamLoadHttpClient client = client(backend, new Duration(1, SECONDS), new Duration(2, SECONDS), 0);

        long start = System.nanoTime();
        assertThatThrownBy(() -> client.backend(IDENTITY, Optional.of(backend), "POST", "/api/transaction/begin", ImmutableMap.of(), Optional.empty()))
                .isInstanceOfSatisfying(StreamLoadTransportException.class, e -> assertThat(e.endpoint()).isEqualTo(backend))
                .hasMessageContaining("got no answer within 1.00s");
        assertThat(elapsedMillis(start)).isBetween(900L, 10_000L);
    }

    @Test
    void testBlockedWriteTimesOut()
    {
        // far more than the socket buffers take, so the write blocks: the socket timeouts do not cover that
        byte[] body = new byte[256 * 1024 * 1024];
        URI backend = URI.create("http://127.0.0.1:" + silent.getLocalPort());
        StreamLoadHttpClient client = client(backend, new Duration(1, SECONDS), new Duration(2, SECONDS), 0);

        long start = System.nanoTime();
        assertThatThrownBy(() -> client.backend(IDENTITY, Optional.of(backend), "PUT", "/api/transaction/load", ImmutableMap.of(), Optional.of(body), true, ImmutableSet.of()))
                .isInstanceOf(StreamLoadTransportException.class)
                .hasMessageContaining("got no answer within 2.00s");
        assertThat(elapsedMillis(start)).isBetween(1900L, 15_000L);
    }

    @Test
    void testRefusedConnection()
            throws IOException
    {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            closedPort = socket.getLocalPort();
        }
        URI backend = URI.create("http://127.0.0.1:" + closedPort);
        StreamLoadHttpClient client = client(backend, new Duration(1, SECONDS), new Duration(2, SECONDS), 0);
        assertThatThrownBy(() -> client.backend(IDENTITY, Optional.of(backend), "POST", "/api/transaction/begin", ImmutableMap.of(), Optional.empty()))
                .isInstanceOf(StreamLoadTransportException.class)
                .hasMessageContaining("failed:");
    }

    /**
     * A backend can answer a request before it has read its body, for example when it refuses a load. What it
     * then finds on the connection is not a request, and it answers that with 400. On a connection that is used
     * again, this would be taken for the answer to the next request, so every request has a connection of its own.
     */
    @Test
    void testAnswerBeforeTheBodyIsReadDoesNotAffectTheNextRequest()
            throws Exception
    {
        try (EarlyAnsweringServer server = new EarlyAnsweringServer(OK, Optional.of(BAD_REQUEST))) {
            StreamLoadHttpClient client = client(server.uri(), new Duration(5, SECONDS), new Duration(5, SECONDS), 0);
            for (int i = 0; i < 5; i++) {
                assertThat(client.backend(IDENTITY, Optional.of(server.uri()), "PUT", "/api/transaction/load", ImmutableMap.of(), Optional.of(new byte[100_000])).text("Status")).isEqualTo("OK");
                assertThat(client.backend(IDENTITY, Optional.of(server.uri()), "POST", "/api/transaction/begin", ImmutableMap.of(), Optional.empty()).text("Status")).isEqualTo("OK");
            }
        }
    }

    /**
     * The same backend, with answers that announce no length and come in chunks. The end of such an answer is the
     * last chunk, and the connection stays open after it.
     */
    @Test
    void testChunkedAnswerBeforeTheBodyIsReadDoesNotAffectTheNextRequest()
            throws Exception
    {
        try (EarlyAnsweringServer server = new EarlyAnsweringServer(CHUNKED_OK, Optional.of(CHUNKED_BAD_REQUEST))) {
            StreamLoadHttpClient client = client(server.uri(), new Duration(5, SECONDS), new Duration(5, SECONDS), 0);
            for (int i = 0; i < 5; i++) {
                assertThat(client.backend(IDENTITY, Optional.of(server.uri()), "PUT", "/api/transaction/load", ImmutableMap.of(), Optional.of(new byte[100_000])).text("Status")).isEqualTo("OK");
                assertThat(client.backend(IDENTITY, Optional.of(server.uri()), "POST", "/api/transaction/begin", ImmutableMap.of(), Optional.empty()).text("Status")).isEqualTo("OK");
            }
        }
    }

    /**
     * Page sinks of one query send their requests at the same time, to the same backend.
     */
    @Test
    void testAnswersOfConcurrentRequests()
            throws Exception
    {
        testAnswersOfConcurrentRequests(OK, BAD_REQUEST);
    }

    @Test
    void testChunkedAnswersOfConcurrentRequests()
            throws Exception
    {
        testAnswersOfConcurrentRequests(CHUNKED_OK, CHUNKED_BAD_REQUEST);
    }

    private static void testAnswersOfConcurrentRequests(String answer, String answerToWhatFollows)
            throws Exception
    {
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try (EarlyAnsweringServer server = new EarlyAnsweringServer(answer, Optional.of(answerToWhatFollows))) {
            StreamLoadHttpClient client = client(server.uri(), new Duration(10, SECONDS), new Duration(10, SECONDS), 0);
            List<Future<Void>> futures = new ArrayList<>();
            for (int thread = 0; thread < 8; thread++) {
                futures.add(executor.submit(() -> {
                    for (int i = 0; i < 25; i++) {
                        assertThat(client.backend(IDENTITY, Optional.of(server.uri()), "PUT", "/api/transaction/load", ImmutableMap.of(), Optional.of(new byte[100_000])).text("Status")).isEqualTo("OK");
                        assertThat(client.backend(IDENTITY, Optional.of(server.uri()), "POST", "/api/transaction/begin", ImmutableMap.of(), Optional.empty()).text("Status")).isEqualTo("OK");
                    }
                    return null;
                }));
            }
            for (Future<Void> future : futures) {
                future.get(60, SECONDS);
            }
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testChunkedAnswerThatReportsAFailure()
            throws Exception
    {
        String unavailable = "HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nbusy\r\n7\r\n server\r\n0\r\n\r\n";
        try (EarlyAnsweringServer server = new EarlyAnsweringServer(unavailable, Optional.of(CHUNKED_BAD_REQUEST))) {
            StreamLoadHttpClient client = client(server.uri(), new Duration(5, SECONDS), new Duration(5, SECONDS), 0);
            assertThatThrownBy(() -> client.backend(IDENTITY, Optional.of(server.uri()), "POST", "/api/transaction/begin", ImmutableMap.of(), Optional.empty()))
                    .isInstanceOf(StreamLoadTransportException.class)
                    .hasMessageContaining("HTTP status 503: busy server");
        }
    }

    /**
     * An answer with neither a length nor chunks ends where the backend closes the connection.
     */
    @Test
    void testAnswerThatEndsWithTheConnection()
            throws Exception
    {
        try (EarlyAnsweringServer server = new EarlyAnsweringServer("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"Status\":\"OK\"}", Optional.empty())) {
            StreamLoadHttpClient client = client(server.uri(), new Duration(5, SECONDS), new Duration(5, SECONDS), 0);
            for (int i = 0; i < 5; i++) {
                assertThat(client.backend(IDENTITY, Optional.of(server.uri()), "POST", "/api/transaction/begin", ImmutableMap.of(), Optional.empty()).text("Status")).isEqualTo("OK");
            }
        }
    }

    @Test
    void testServerErrorIsATransportFailureAndClientErrorIsNot()
    {
        URI backend = URI.create("http://127.0.0.1:" + http.getAddress().getPort());
        StreamLoadHttpClient client = client(backend, new Duration(5, SECONDS), new Duration(5, SECONDS), 0);

        assertThat(client.backend(IDENTITY, Optional.of(backend), "POST", "/ok", ImmutableMap.of(), Optional.empty()).text("Status")).isEqualTo("OK");
        assertThatThrownBy(() -> client.backend(IDENTITY, Optional.of(backend), "POST", "/unavailable", ImmutableMap.of(), Optional.empty()))
                .isInstanceOf(StreamLoadTransportException.class)
                .hasMessageContaining("HTTP status 503");
        assertThatThrownBy(() -> client.backend(IDENTITY, Optional.of(backend), "POST", "/forbidden", ImmutableMap.of(), Optional.empty()))
                .isInstanceOf(TrinoException.class)
                .isNotInstanceOf(StreamLoadTransportException.class)
                .hasMessageContaining("HTTP status 403");
    }

    @Test
    void testBackendThatFailedIsAvoided()
    {
        URI failed = URI.create("http://127.0.0.1:" + silent.getLocalPort());
        URI healthy = URI.create("http://127.0.0.1:" + http.getAddress().getPort());
        OlapStreamLoadConfig config = new OlapStreamLoadConfig()
                .setFrontendUrls(healthy.toString())
                .setBackendUrls(failed + "," + healthy)
                .setRequestTimeout(new Duration(1, SECONDS));
        StreamLoadHttpClient client = new StreamLoadHttpClient(config, new StaticCredentialProvider(Optional.of("root"), Optional.of("")));
        for (int i = 0; i < 20; i++) {
            assertThat(client.backend(IDENTITY, Optional.empty(), "POST", "/ok", ImmutableMap.of(), Optional.empty(), false, ImmutableSet.of(failed)).endpoint()).isEqualTo(healthy);
        }
        // with nothing else left, a backend that failed is used again
        StreamLoadHttpClient single = client(healthy, new Duration(5, SECONDS), new Duration(5, SECONDS), 0);
        assertThat(single.backend(IDENTITY, Optional.empty(), "POST", "/ok", ImmutableMap.of(), Optional.empty(), false, ImmutableSet.of(healthy)).endpoint()).isEqualTo(healthy);
    }

    @Test
    void testRetry()
    {
        URI backend = URI.create("http://127.0.0.1:" + http.getAddress().getPort());
        AtomicInteger attempts = new AtomicInteger();

        client(backend, new Duration(1, SECONDS), new Duration(1, SECONDS), 2).retry(() -> {
            if (attempts.incrementAndGet() < 3) {
                throw new StreamLoadTransportException("no answer", backend, null);
            }
        });
        assertThat(attempts.get()).isEqualTo(3);

        attempts.set(0);
        assertThatThrownBy(() -> client(backend, new Duration(1, SECONDS), new Duration(1, SECONDS), 1).retry(() -> {
            attempts.incrementAndGet();
            throw new StreamLoadTransportException("no answer", backend, null);
        })).isInstanceOf(StreamLoadTransportException.class);
        assertThat(attempts.get()).isEqualTo(2);

        // an answer that reports a failure is final
        attempts.set(0);
        assertThatThrownBy(() -> client(backend, new Duration(1, SECONDS), new Duration(1, SECONDS), 3).retry(() -> {
            attempts.incrementAndGet();
            throw new IllegalStateException("rejected");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(attempts.get()).isEqualTo(1);
    }

    private static StreamLoadHttpClient client(URI backend, Duration requestTimeout, Duration loadRequestTimeout, int maxRetries)
    {
        OlapStreamLoadConfig config = new OlapStreamLoadConfig()
                .setFrontendUrls(backend.toString())
                .setBackendUrls(backend.toString())
                .setRequestTimeout(requestTimeout)
                .setLoadRequestTimeout(loadRequestTimeout)
                .setMaxRetries(maxRetries);
        return new StreamLoadHttpClient(config, new StaticCredentialProvider(Optional.of("root"), Optional.of("")));
    }

    private static final String OK = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 15\r\n\r\n{\"Status\":\"OK\"}";
    private static final String BAD_REQUEST = "HTTP/1.1 400 Bad Request\r\nContent-Type: text/html\r\nContent-Length: 11\r\n\r\nBad Request";
    private static final String CHUNKED_OK = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n7\r\n{\"Statu\r\n8\r\ns\":\"OK\"}\r\n0\r\n\r\n";
    private static final String CHUNKED_BAD_REQUEST = "HTTP/1.1 400 Bad Request\r\nContent-Type: text/html\r\nTransfer-Encoding: chunked\r\n\r\nb\r\nBad Request\r\n0\r\n\r\n";

    /**
     * Answers every request as soon as it has read the headers. With an answer to what follows, it keeps the
     * connection open and gives that answer to everything it reads from then on, which is the body of the request;
     * without one, it closes the connection after the first answer.
     */
    private static class EarlyAnsweringServer
            implements AutoCloseable
    {
        private final ServerSocket serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        private final ExecutorService executor = Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        });

        EarlyAnsweringServer(String answer, Optional<String> answerToWhatFollows)
                throws IOException
        {
            executor.submit((Callable<Void>) () -> {
                while (true) {
                    Socket socket = serverSocket.accept();
                    executor.submit(() -> {
                        try (socket) {
                            socket.setSoTimeout(10_000);
                            InputStream input = socket.getInputStream();
                            OutputStream output = socket.getOutputStream();
                            // the headers only
                            int matched = 0;
                            while (matched < 4) {
                                int read = input.read();
                                if (read < 0) {
                                    return null;
                                }
                                matched = (read == "\r\n\r\n".charAt(matched)) ? matched + 1 : (read == '\r' ? 1 : 0);
                            }
                            output.write(answer.getBytes(UTF_8));
                            output.flush();
                            if (answerToWhatFollows.isEmpty()) {
                                return null;
                            }
                            // whatever comes next on this connection is the body, which is not a request
                            byte[] buffer = new byte[8192];
                            while (input.read(buffer) > 0) {
                                output.write(answerToWhatFollows.get().getBytes(UTF_8));
                                output.flush();
                            }
                            return null;
                        }
                    });
                }
            });
        }

        URI uri()
        {
            return URI.create("http://127.0.0.1:" + serverSocket.getLocalPort());
        }

        @Override
        public void close()
                throws IOException
        {
            serverSocket.close();
            // not waited for: a thread can still be reading from a connection that the client keeps open
            executor.shutdownNow();
        }
    }

    private static long elapsedMillis(long start)
    {
        return MILLISECONDS.convert(System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
    }
}
