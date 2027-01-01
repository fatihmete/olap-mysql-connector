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

import io.trino.spi.TrinoException;

import java.net.URI;

import static io.trino.plugin.jdbc.JdbcErrorCode.JDBC_ERROR;
import static java.util.Objects.requireNonNull;

/**
 * A Stream Load request that got no usable answer: the connection failed, the request timed out, or the server
 * answered with a server error. What the request did remotely is unknown.
 */
public class StreamLoadTransportException
        extends TrinoException
{
    private final URI endpoint;

    public StreamLoadTransportException(String message, URI endpoint, Throwable cause)
    {
        super(JDBC_ERROR, message, cause);
        this.endpoint = requireNonNull(endpoint, "endpoint is null");
    }

    /**
     * The frontend or backend that did not answer.
     */
    public URI endpoint()
    {
        return endpoint;
    }
}
