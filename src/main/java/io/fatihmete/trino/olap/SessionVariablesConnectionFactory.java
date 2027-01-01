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
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.spi.connector.ConnectorSession;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;

import static java.util.Objects.requireNonNull;

/**
 * Sets remote session variables on every connection it opens.
 */
public class SessionVariablesConnectionFactory
        implements ConnectionFactory
{
    private final ConnectionFactory delegate;
    private final Map<String, String> sessionVariables;

    public SessionVariablesConnectionFactory(ConnectionFactory delegate, Map<String, String> sessionVariables)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.sessionVariables = ImmutableMap.copyOf(requireNonNull(sessionVariables, "sessionVariables is null"));
    }

    @Override
    public Connection openConnection(ConnectorSession session)
            throws SQLException
    {
        Connection connection = delegate.openConnection(session);
        try (Statement statement = connection.createStatement()) {
            for (Map.Entry<String, String> variable : sessionVariables.entrySet()) {
                try {
                    statement.execute("SET " + variable.getKey() + " = " + variable.getValue());
                }
                catch (SQLException e) {
                    // A server version without the variable does not have the behaviour it controls either
                    if (e.getMessage() == null || !e.getMessage().contains("Unknown system variable")) {
                        throw e;
                    }
                }
            }
        }
        catch (SQLException | RuntimeException e) {
            try (connection) {
                throw e;
            }
        }
        return connection;
    }

    @Override
    public void close()
            throws SQLException
    {
        delegate.close();
    }
}
