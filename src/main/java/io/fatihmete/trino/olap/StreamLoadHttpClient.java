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
import com.google.inject.Inject;
import io.airlift.json.JsonCodec;
import io.airlift.units.Duration;
import io.trino.plugin.jdbc.credential.CredentialProvider;
import io.trino.spi.TrinoException;
import io.trino.spi.security.ConnectorIdentity;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URLEncoder;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.json.JsonCodec.mapJsonCodec;
import static io.trino.plugin.jdbc.JdbcErrorCode.JDBC_ERROR;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * HTTP access to the frontends and backends of the remote database for Stream Load.
 * <p>
 * A frontend does not take data itself: it answers a load request with a redirect to a backend.
 * Redirects are followed here, because the request has to be repeated with its credentials, and data is only
 * ever sent to a backend: when the backend is not known yet, the frontend is first asked for one with a request without a body.
 * <p>
 * The requests are written to a socket here, one connection for each, instead of through an HTTP client of the JDK,
 * for two reasons. Header values have to be UTF-8, which is how the remote database reads the column names in them;
 * {@code java.net.http.HttpClient} replaces every non-ASCII character with a question mark. And a connection must
 * never be used for a second request: a backend can answer before it has read the body of a request, and then
 * answers those left-over bytes too. {@code HttpURLConnection} offers a connection whose answer has been read to
 * the requests of other threads, whatever the request asked for.
 */
public class StreamLoadHttpClient
{
    private static final JsonCodec<Map<String, Object>> RESPONSE_CODEC = mapJsonCodec(String.class, Object.class);
    private static final int TEMPORARY_REDIRECT = 307;
    private static final int MAX_REDIRECTS_TO_AVOIDED_BACKENDS = 5;
    private static final long MAX_RETRY_DELAY_MILLIS = 10_000;
    // closes the connection of a request that has used up its time, which the socket timeouts alone do not
    // guarantee: they do not cover a write that blocks, and they start again with every byte that arrives
    private static final ScheduledThreadPoolExecutor WATCHDOG = new ScheduledThreadPoolExecutor(1, runnable -> {
        Thread thread = new Thread(runnable, "olap-stream-load-watchdog");
        thread.setDaemon(true);
        return thread;
    });

    static {
        WATCHDOG.setRemoveOnCancelPolicy(true);
    }

    private static final int MAX_ERROR_LOG_LENGTH = 1000;
    private static final int MAX_RESPONSE_LINE_LENGTH = 64 * 1024;
    private static final int MAX_RESPONSE_HEADERS = 1000;

    private final List<URI> frontendUrls;
    private final List<URI> backendUrls;
    private final long timeoutMillis;
    private final long connectTimeoutMillis;
    private final long requestTimeoutMillis;
    private final long loadRequestTimeoutMillis;
    private final int maxRetries;
    private final Optional<SSLSocketFactory> sslSocketFactory;
    private final CredentialProvider credentialProvider;

    @Inject
    public StreamLoadHttpClient(OlapStreamLoadConfig config, CredentialProvider credentialProvider)
    {
        this.frontendUrls = config.getFrontendUrls();
        this.backendUrls = config.getBackendUrls();
        this.timeoutMillis = config.getTimeout().toMillis();
        this.connectTimeoutMillis = config.getConnectTimeout().toMillis();
        this.requestTimeoutMillis = config.getRequestTimeout().toMillis();
        // a request cannot usefully outlive its transaction
        this.loadRequestTimeoutMillis = Math.min(config.getLoadRequestTimeout().toMillis(), timeoutMillis);
        this.maxRetries = config.getMaxRetries();
        this.sslSocketFactory = config.getTruststorePath().map(path -> sslSocketFactory(path, config.getTruststorePassword()));
        this.credentialProvider = requireNonNull(credentialProvider, "credentialProvider is null");
    }

    /**
     * The configured backend addresses; empty when the backends are found through the redirects of the frontends.
     */
    public List<URI> backendUrls()
    {
        return backendUrls;
    }

    public long timeoutSeconds()
    {
        return Math.max(1, timeoutMillis / 1000);
    }

    public int maxRetries()
    {
        return maxRetries;
    }

    /**
     * Runs an action that may be repeated, such as a commit, again when its request got no answer.
     */
    public void retry(Runnable action)
    {
        for (int attempt = 0; ; attempt++) {
            try {
                action.run();
                return;
            }
            catch (StreamLoadTransportException e) {
                if (attempt >= maxRetries) {
                    throw e;
                }
                waitBeforeRetry(attempt);
            }
        }
    }

    /**
     * Waits before the retry that follows the given failed attempt, counted from zero.
     */
    public static void waitBeforeRetry(int attempt)
    {
        try {
            Thread.sleep(Math.min(1000L << Math.min(attempt, 10), MAX_RETRY_DELAY_MILLIS));
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TrinoException(JDBC_ERROR, "Interrupted while waiting to retry a Stream Load request", e);
        }
    }

    /**
     * Sends a request that begins, commits or aborts a transaction on a backend.
     *
     * @param endpoint the backend to use, for the requests of a transaction that a previous response came from; otherwise one is chosen
     */
    public Response backend(ConnectorIdentity identity, Optional<URI> endpoint, String method, String path, Map<String, String> headers, Optional<byte[]> body)
    {
        return backend(identity, endpoint, method, path, headers, body, false, ImmutableSet.of());
    }

    /**
     * Sends a request that a backend has to handle.
     *
     * @param endpoint the backend to use, for the requests of a transaction that a previous response came from; otherwise one is chosen
     * @param load whether the request sends or prepares data, which takes as long as the remote database needs to write it
     * @param avoid backends not to choose, as long as there is another one
     */
    public Response backend(ConnectorIdentity identity, Optional<URI> endpoint, String method, String path, Map<String, String> headers, Optional<byte[]> body, boolean load, Set<URI> avoid)
    {
        checkConfigured();
        long timeout = load ? loadRequestTimeoutMillis : requestTimeoutMillis;
        if (endpoint.isPresent()) {
            return send(identity, endpoint.get(), method, path, headers, body, false, timeout, avoid);
        }
        if (!backendUrls.isEmpty()) {
            return send(identity, randomBackend(avoid), method, path, headers, body, false, timeout, avoid);
        }
        if (body.isPresent()) {
            return send(identity, resolveBackend(identity, method, path, headers, avoid), method, path, headers, body, false, timeout, avoid);
        }
        return send(identity, random(frontendUrls), method, path, headers, Optional.empty(), true, timeout, avoid);
    }

    /**
     * Sends a request without a body to a frontend, which either handles it or redirects it to a backend.
     */
    public Response frontend(ConnectorIdentity identity, String method, String path, Map<String, String> headers)
    {
        checkConfigured();
        return send(identity, random(frontendUrls), method, path, headers, Optional.empty(), true, requestTimeoutMillis, ImmutableSet.of());
    }

    /**
     * The first lines of the error log a failed load points to, or empty when it cannot be fetched.
     */
    public Optional<String> fetchErrorLog(ConnectorIdentity identity, Object errorUrl)
    {
        if (!(errorUrl instanceof String url) || url.isBlank()) {
            return Optional.empty();
        }
        try {
            URI uri = URI.create(url);
            if (!backendUrls.isEmpty()) {
                // the backend advertises an address that may not be reachable from here
                uri = URI.create(stripTrailingSlash(random(backendUrls)) + uri.getRawPath() + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery()));
            }
            Exchange exchange = exchange(identity, uri, uri, "GET", ImmutableMap.of(), Optional.empty(), Math.min(requestTimeoutMillis, 10_000), ImmutableSet.of());
            if (exchange.status() != 200) {
                return Optional.empty();
            }
            String log = exchange.body().strip();
            if (log.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(abbreviate(log));
        }
        catch (RuntimeException e) {
            return Optional.empty();
        }
    }

    public static String encodePathSegment(String segment)
    {
        return URLEncoder.encode(segment, UTF_8).replace("+", "%20");
    }

    private void checkConfigured()
    {
        if (frontendUrls.isEmpty()) {
            throw new TrinoException(JDBC_ERROR, "olap.stream-load.fe-urls is not set");
        }
    }

    /**
     * Asks a frontend which backend takes a load, without sending the data to the frontend.
     */
    private URI resolveBackend(ConnectorIdentity identity, String method, String path, Map<String, String> headers, Set<URI> avoid)
    {
        for (int attempt = 0; ; attempt++) {
            URI frontend = random(frontendUrls);
            URI uri = URI.create(stripTrailingSlash(frontend) + path);
            // announces a body, which a frontend demands before it redirects
            Map<String, String> probeHeaders = ImmutableMap.<String, String>builder().putAll(headers).put("Expect", "100-continue").buildOrThrow();
            Exchange exchange = exchange(identity, frontend, uri, method, probeHeaders, Optional.empty(), requestTimeoutMillis, avoid);
            if (exchange.redirect().isEmpty()) {
                throw new TrinoException(JDBC_ERROR, "Stream Load request to %s was not redirected to a backend (HTTP status %s): %s".formatted(uri, exchange.status(), abbreviate(exchange.body())));
            }
            if (!avoid.contains(exchange.redirect().get()) || attempt >= MAX_REDIRECTS_TO_AVOIDED_BACKENDS) {
                return exchange.redirect().get();
            }
        }
    }

    private Response send(ConnectorIdentity identity, URI endpoint, String method, String path, Map<String, String> headers, Optional<byte[]> body, boolean followRedirect, long requestTimeoutMillis, Set<URI> avoid)
    {
        checkArgument(body.isEmpty() || !followRedirect, "A request with a body cannot be redirected");
        URI uri = URI.create(stripTrailingSlash(endpoint) + path);
        Exchange exchange = exchange(identity, endpoint, uri, method, headers, body, requestTimeoutMillis, avoid);
        for (int attempt = 0; followRedirect && exchange.redirect().isPresent(); attempt++) {
            if (!avoid.contains(exchange.redirect().get()) || attempt >= MAX_REDIRECTS_TO_AVOIDED_BACKENDS) {
                return send(identity, exchange.redirect().get(), method, path, headers, body, false, requestTimeoutMillis, avoid);
            }
            // the frontend chose a backend that has just failed: ask again
            endpoint = random(frontendUrls);
            uri = URI.create(stripTrailingSlash(endpoint) + path);
            exchange = exchange(identity, endpoint, uri, method, headers, body, requestTimeoutMillis, avoid);
        }
        int status = exchange.status();
        String responseBody = exchange.body();
        if (status >= 500) {
            throw new StreamLoadTransportException("Stream Load request to %s failed with HTTP status %s: %s".formatted(uri, status, abbreviate(responseBody)), endpoint, null);
        }
        if (status != 200) {
            throw new TrinoException(JDBC_ERROR, "Stream Load request to %s failed with HTTP status %s: %s".formatted(uri, status, abbreviate(responseBody)));
        }
        try {
            return new Response(removeNulls(RESPONSE_CODEC.fromJson(responseBody)), endpoint);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(JDBC_ERROR, "Stream Load request to %s returned an unexpected response: %s".formatted(uri, abbreviate(responseBody)), e);
        }
    }

    /**
     * Sends one request and reads its answer, within the given time, on a connection of its own.
     */
    private Exchange exchange(ConnectorIdentity identity, URI endpoint, URI uri, String method, Map<String, String> headers, Optional<byte[]> body, long requestTimeoutMillis, Set<URI> avoid)
    {
        byte[] head = requestHead(identity, uri, method, headers, body);
        AtomicBoolean timedOut = new AtomicBoolean();
        ScheduledFuture<?> watchdog = null;
        Socket socket = new Socket();
        try {
            watchdog = WATCHDOG.schedule(
                    () -> {
                        timedOut.set(true);
                        closeQuietly(socket);
                    },
                    requestTimeoutMillis,
                    MILLISECONDS);
            String host = host(uri);
            boolean https = "https".equalsIgnoreCase(uri.getScheme());
            int port = uri.getPort() >= 0 ? uri.getPort() : (https ? 443 : 80);
            socket.connect(new InetSocketAddress(host, port), toIntExact(Math.min(Math.min(connectTimeoutMillis, requestTimeoutMillis), Integer.MAX_VALUE)));
            socket.setSoTimeout(toIntExact(Math.min(requestTimeoutMillis, Integer.MAX_VALUE)));
            Socket connection = https ? secure(socket, host, port) : socket;

            OutputStream output = connection.getOutputStream();
            output.write(head);
            if (body.isPresent()) {
                output.write(body.get());
            }
            output.flush();

            InputStream input = new BufferedInputStream(connection.getInputStream());
            int status;
            Map<String, String> responseHeaders;
            do {
                status = readStatus(input);
                responseHeaders = readHeaders(input);
            }
                // an interim answer, such as 100 Continue, comes before the answer itself
            while (status >= 100 && status < 200 && status != 101);
            String responseBody = new String(readBody(input, status, responseHeaders), UTF_8);
            Optional<URI> redirect = status == TEMPORARY_REDIRECT ? Optional.of(redirectLocation(responseHeaders.get("location"), uri, avoid)) : Optional.empty();
            return new Exchange(status, responseBody, redirect);
        }
        catch (IOException e) {
            String reason = timedOut.get() || e instanceof SocketTimeoutException
                    ? "got no answer within " + Duration.succinctDuration(requestTimeoutMillis, MILLISECONDS)
                    : "failed: " + e.getMessage();
            throw new StreamLoadTransportException("Stream Load request to %s %s".formatted(uri, reason), endpoint, e);
        }
        finally {
            if (watchdog != null) {
                watchdog.cancel(false);
            }
            closeQuietly(socket);
        }
    }

    private Socket secure(Socket socket, String host, int port)
            throws IOException
    {
        SSLSocketFactory factory = sslSocketFactory.orElseGet(() -> (SSLSocketFactory) SSLSocketFactory.getDefault());
        SSLSocket secured = (SSLSocket) factory.createSocket(socket, host, port, true);
        SSLParameters parameters = secured.getSSLParameters();
        // the certificate has to name the host of the address
        parameters.setEndpointIdentificationAlgorithm("HTTPS");
        secured.setSSLParameters(parameters);
        secured.startHandshake();
        return secured;
    }

    private byte[] requestHead(ConnectorIdentity identity, URI uri, String method, Map<String, String> headers, Optional<byte[]> body)
    {
        String target = (uri.getRawPath() == null || uri.getRawPath().isEmpty() ? "/" : uri.getRawPath()) + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery());
        StringBuilder head = new StringBuilder();
        head.append(method).append(' ').append(target).append(" HTTP/1.1\r\n");
        appendHeader(head, "Host", uri.getHost() + (uri.getPort() < 0 ? "" : ":" + uri.getPort()));
        appendHeader(head, "Accept", "*/*");
        appendHeader(head, "Authorization", authorization(identity));
        // The backend is asked to close the connection too. It can answer before it has read the body of a request,
        // and on a connection that is used again its answer to those left-over bytes (400 Bad Request) would be
        // taken for the answer to the next request
        appendHeader(head, "Connection", "close");
        headers.forEach((name, value) -> appendHeader(head, name, value));
        body.ifPresent(bytes -> appendHeader(head, "Content-Length", Integer.toString(bytes.length)));
        head.append("\r\n");
        // UTF-8 is how the remote database reads the column names in the headers
        return head.toString().getBytes(UTF_8);
    }

    private static void appendHeader(StringBuilder head, String name, String value)
    {
        checkArgument(!name.isEmpty() && name.chars().allMatch(c -> c > ' ' && c < 0x7F && c != ':'), "Invalid HTTP header name: %s", name);
        checkArgument(value.chars().noneMatch(c -> c == '\r' || c == '\n' || c == 0), "Invalid value of HTTP header %s", name);
        head.append(name).append(": ").append(value).append("\r\n");
    }

    private static String host(URI uri)
            throws IOException
    {
        String host = uri.getHost();
        if (host == null) {
            throw new IOException("address has no host");
        }
        // an IPv6 address is written in brackets
        return host.startsWith("[") && host.endsWith("]") ? host.substring(1, host.length() - 1) : host;
    }

    private static int readStatus(InputStream input)
            throws IOException
    {
        String line = readLine(input);
        if (line == null) {
            throw new IOException("connection was closed without an answer");
        }
        String[] parts = line.split(" ", 3);
        if (parts.length >= 2 && parts[0].startsWith("HTTP/1.") && parts[1].length() == 3) {
            try {
                return Integer.parseInt(parts[1]);
            }
            catch (NumberFormatException ignored) {
                // reported below
            }
        }
        throw new IOException("answer is not HTTP: " + abbreviate(line));
    }

    /**
     * The headers of an answer, by their names in lower case.
     */
    private static Map<String, String> readHeaders(InputStream input)
            throws IOException
    {
        Map<String, String> headers = new HashMap<>();
        for (int count = 0; ; count++) {
            String line = readLine(input);
            if (line == null) {
                throw new IOException("connection was closed within the headers of the answer");
            }
            if (line.isEmpty()) {
                return headers;
            }
            if (count >= MAX_RESPONSE_HEADERS) {
                throw new IOException("answer has too many headers");
            }
            int colon = line.indexOf(':');
            if (colon > 0) {
                headers.put(line.substring(0, colon).strip().toLowerCase(ENGLISH), line.substring(colon + 1).strip());
            }
        }
    }

    /**
     * The body of an answer, and nothing after it: where it ends is given by its chunks, by its announced length,
     * or else by the end of the connection.
     */
    private static byte[] readBody(InputStream input, int status, Map<String, String> headers)
            throws IOException
    {
        if (status == 204 || status == 304) {
            return new byte[0];
        }
        String transferEncoding = headers.getOrDefault("transfer-encoding", "").toLowerCase(ENGLISH);
        if (transferEncoding.contains("chunked")) {
            ByteArrayOutputStream body = new ByteArrayOutputStream();
            while (true) {
                String line = readLine(input);
                if (line == null) {
                    throw new IOException("connection was closed within the answer");
                }
                int extension = line.indexOf(';');
                String size = (extension < 0 ? line : line.substring(0, extension)).strip();
                int length;
                try {
                    length = Integer.parseInt(size, 16);
                }
                catch (NumberFormatException e) {
                    throw new IOException("answer has an invalid chunk size: " + abbreviate(line));
                }
                if (length < 0) {
                    throw new IOException("answer has an invalid chunk size: " + abbreviate(line));
                }
                if (length == 0) {
                    // trailers could follow; they are not needed and the connection is not used again
                    return body.toByteArray();
                }
                body.write(readExactly(input, length));
                String end = readLine(input);
                if (end == null || !end.isEmpty()) {
                    throw new IOException("answer has a chunk that does not end with a line break");
                }
            }
        }
        String contentLength = headers.get("content-length");
        if (contentLength != null) {
            long length;
            try {
                length = Long.parseLong(contentLength);
            }
            catch (NumberFormatException e) {
                throw new IOException("answer has an invalid length: " + abbreviate(contentLength));
            }
            if (length < 0 || length > Integer.MAX_VALUE) {
                throw new IOException("answer has an invalid length: " + contentLength);
            }
            return readExactly(input, (int) length);
        }
        return input.readAllBytes();
    }

    private static byte[] readExactly(InputStream input, int length)
            throws IOException
    {
        byte[] bytes = input.readNBytes(length);
        if (bytes.length < length) {
            throw new IOException("connection was closed within the answer");
        }
        return bytes;
    }

    /**
     * A line without its line break, or null at the end of the connection.
     */
    private static String readLine(InputStream input)
            throws IOException
    {
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        while (true) {
            int read = input.read();
            if (read < 0) {
                if (line.size() == 0) {
                    return null;
                }
                throw new IOException("connection was closed within the answer");
            }
            if (read == '\n') {
                String text = line.toString(ISO_8859_1);
                return text.endsWith("\r") ? text.substring(0, text.length() - 1) : text;
            }
            if (line.size() >= MAX_RESPONSE_LINE_LENGTH) {
                throw new IOException("answer has a line that is too long");
            }
            line.write(read);
        }
    }

    private static void closeQuietly(Socket socket)
    {
        try {
            socket.close();
        }
        catch (IOException ignored) {
            // nothing to do about it
        }
    }

    /**
     * The backend a redirect points to. When backend addresses are configured, one of them is used instead,
     * because a backend advertises the address it has inside the cluster.
     */
    private URI redirectLocation(String location, URI uri, Set<URI> avoid)
    {
        if (!backendUrls.isEmpty()) {
            return randomBackend(avoid);
        }
        if (location == null) {
            throw new TrinoException(JDBC_ERROR, "Stream Load redirect from %s has no location".formatted(uri));
        }
        URI target = URI.create(location);
        // the location can carry credentials, which are sent as a header instead
        return URI.create(target.getScheme() + "://" + target.getHost() + (target.getPort() < 0 ? "" : ":" + target.getPort()));
    }

    private static SSLSocketFactory sslSocketFactory(File truststore, Optional<String> password)
    {
        try {
            KeyStore keyStore = KeyStore.getInstance(truststore, password.map(String::toCharArray).orElse(null));
            TrustManagerFactory trustManagerFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trustManagerFactory.init(keyStore);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, trustManagerFactory.getTrustManagers(), null);
            return context.getSocketFactory();
        }
        catch (IOException | GeneralSecurityException e) {
            throw new IllegalArgumentException("Cannot load olap.stream-load.truststore-path: " + truststore, e);
        }
    }

    private String authorization(ConnectorIdentity identity)
    {
        String user = credentialProvider.getConnectionUser(Optional.of(identity)).orElse("");
        String password = credentialProvider.getConnectionPassword(Optional.of(identity)).orElse("");
        return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(UTF_8));
    }

    private static Map<String, Object> removeNulls(Map<String, Object> map)
    {
        ImmutableMap.Builder<String, Object> builder = ImmutableMap.builder();
        map.forEach((key, value) -> {
            if (value != null) {
                builder.put(key, value);
            }
        });
        return builder.buildOrThrow();
    }

    private static String stripTrailingSlash(URI uri)
    {
        String value = uri.toString();
        return value.endsWith("/") ? value.substring(0, value.length() - 1) : value;
    }

    private static String abbreviate(String value)
    {
        return value.length() > MAX_ERROR_LOG_LENGTH ? value.substring(0, MAX_ERROR_LOG_LENGTH) + "..." : value;
    }

    private URI randomBackend(Set<URI> avoid)
    {
        List<URI> candidates = backendUrls.stream()
                .filter(url -> !avoid.contains(url))
                .collect(toImmutableList());
        return random(candidates.isEmpty() ? backendUrls : candidates);
    }

    private static URI random(List<URI> urls)
    {
        return urls.get(ThreadLocalRandom.current().nextInt(urls.size()));
    }

    private record Exchange(int status, String body, Optional<URI> redirect) {}

    /**
     * @param endpoint the frontend or backend that answered
     */
    public record Response(Map<String, Object> body, URI endpoint)
    {
        public Response
        {
            body = ImmutableMap.copyOf(requireNonNull(body, "body is null"));
            requireNonNull(endpoint, "endpoint is null");
        }

        public String text(String key)
        {
            return String.valueOf(body.getOrDefault(key, ""));
        }
    }
}
