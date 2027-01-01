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
import com.google.inject.Inject;
import io.trino.plugin.jdbc.TablePropertiesProvider;
import io.trino.spi.TrinoException;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.TypeManager;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.StandardErrorCode.INVALID_TABLE_PROPERTY;
import static io.trino.spi.session.PropertyMetadata.enumProperty;
import static io.trino.spi.session.PropertyMetadata.integerProperty;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Objects.requireNonNull;

public class OlapTableProperties
        implements TablePropertiesProvider
{
    public static final String KEY_TYPE_PROPERTY = "key_type";
    public static final String KEYS_PROPERTY = "keys";
    public static final String DISTRIBUTED_BY_PROPERTY = "distributed_by";
    public static final String BUCKETS_PROPERTY = "buckets";
    public static final String PARTITIONED_BY_PROPERTY = "partitioned_by";
    public static final String REPLICATION_NUM_PROPERTY = "replication_num";
    public static final String AGGREGATIONS_PROPERTY = "aggregations";
    public static final String PROPERTIES_PROPERTY = "properties";

    public enum KeyType
    {
        DUPLICATE,
        PRIMARY,
        UNIQUE,
        AGGREGATE,
    }

    private final List<PropertyMetadata<?>> tableProperties;

    @Inject
    public OlapTableProperties(TypeManager typeManager)
    {
        MapType mapType = new MapType(VARCHAR, VARCHAR, typeManager.getTypeOperators());
        tableProperties = ImmutableList.<PropertyMetadata<?>>builder()
                .add(enumProperty(KEY_TYPE_PROPERTY, "Table key type", KeyType.class, KeyType.DUPLICATE, false))
                .add(stringListProperty(KEYS_PROPERTY, "Key columns; must be the leading columns of the table, in table order"))
                .add(stringListProperty(DISTRIBUTED_BY_PROPERTY, "Hash distribution columns"))
                .add(integerProperty(BUCKETS_PROPERTY, "Number of hash buckets; chosen by the remote database when absent", null, value -> checkPositive(BUCKETS_PROPERTY, value), false))
                .add(stringListProperty(PARTITIONED_BY_PROPERTY, "Partition columns or partition expressions"))
                .add(integerProperty(REPLICATION_NUM_PROPERTY, "Number of replicas", null, value -> checkPositive(REPLICATION_NUM_PROPERTY, value), false))
                .add(stringMapProperty(mapType, AGGREGATIONS_PROPERTY, "Aggregate function for each non-key column of an AGGREGATE key table, e.g. MAP(ARRAY['amount'], ARRAY['SUM'])"))
                .add(stringMapProperty(mapType, PROPERTIES_PROPERTY, "Additional properties passed through to the PROPERTIES clause"))
                .build();
    }

    @Override
    public List<PropertyMetadata<?>> getTableProperties()
    {
        return tableProperties;
    }

    public static KeyType getKeyType(Map<String, Object> tableProperties)
    {
        return (KeyType) requireNonNull(tableProperties, "tableProperties is null").getOrDefault(KEY_TYPE_PROPERTY, KeyType.DUPLICATE);
    }

    public static List<String> getKeys(Map<String, Object> tableProperties)
    {
        return getStringList(tableProperties, KEYS_PROPERTY);
    }

    public static List<String> getDistributedBy(Map<String, Object> tableProperties)
    {
        return getStringList(tableProperties, DISTRIBUTED_BY_PROPERTY);
    }

    public static Optional<Integer> getBuckets(Map<String, Object> tableProperties)
    {
        return Optional.ofNullable((Integer) tableProperties.get(BUCKETS_PROPERTY));
    }

    public static List<String> getPartitionedBy(Map<String, Object> tableProperties)
    {
        return getStringList(tableProperties, PARTITIONED_BY_PROPERTY);
    }

    public static Optional<Integer> getReplicationNum(Map<String, Object> tableProperties)
    {
        return Optional.ofNullable((Integer) tableProperties.get(REPLICATION_NUM_PROPERTY));
    }

    public static Map<String, String> getAggregations(Map<String, Object> tableProperties)
    {
        return getStringMap(tableProperties, AGGREGATIONS_PROPERTY);
    }

    public static Map<String, String> getExtraProperties(Map<String, Object> tableProperties)
    {
        return getStringMap(tableProperties, PROPERTIES_PROPERTY);
    }

    @SuppressWarnings("unchecked")
    private static List<String> getStringList(Map<String, Object> tableProperties, String name)
    {
        List<String> value = (List<String>) tableProperties.get(name);
        return value == null ? ImmutableList.of() : value;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, String> getStringMap(Map<String, Object> tableProperties, String name)
    {
        Map<String, String> value = (Map<String, String>) tableProperties.get(name);
        return value == null ? ImmutableMap.of() : value;
    }

    private static void checkPositive(String name, Integer value)
    {
        if (value != null && value < 1) {
            throw new TrinoException(INVALID_TABLE_PROPERTY, "%s must be greater than 0".formatted(name));
        }
    }

    private static PropertyMetadata<List<?>> stringListProperty(String name, String description)
    {
        return new PropertyMetadata<>(
                name,
                description,
                new ArrayType(VARCHAR),
                (Class<List<?>>) (Class<?>) List.class,
                ImmutableList.of(),
                false,
                value -> {
                    List<?> list = (List<?>) value;
                    if (list.contains(null)) {
                        throw new TrinoException(INVALID_TABLE_PROPERTY, "%s must not contain NULL".formatted(name));
                    }
                    return ImmutableList.copyOf(list);
                },
                value -> value);
    }

    private static PropertyMetadata<Map<?, ?>> stringMapProperty(MapType mapType, String name, String description)
    {
        return new PropertyMetadata<>(
                name,
                description,
                mapType,
                (Class<Map<?, ?>>) (Class<?>) Map.class,
                null,
                false,
                value -> {
                    Map<?, ?> map = (Map<?, ?>) value;
                    if (map.containsKey(null) || map.containsValue(null)) {
                        throw new TrinoException(INVALID_TABLE_PROPERTY, "%s must not contain NULL keys or values".formatted(name));
                    }
                    return ImmutableMap.copyOf(map);
                },
                value -> value);
    }
}
