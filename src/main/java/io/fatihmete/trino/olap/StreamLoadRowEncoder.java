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
import io.airlift.slice.Slice;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;

/**
 * Encodes rows as the JSON objects of a Stream Load request and describes them in the request headers.
 * <p>
 * Every row is an object with the synthetic keys {@code c0}, {@code c1}, ... which the {@code jsonpaths} header
 * maps to the columns listed in the {@code columns} header, so column names never have to be valid JSON paths.
 * Values that JSON numbers cannot carry exactly (decimals, 128-bit integers, non-finite floating point numbers)
 * are sent as strings, which the remote database parses into the column type.
 */
public class StreamLoadRowEncoder
{
    private static final DateTimeFormatter TIMESTAMP_FORMAT = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS");
    private static final HexFormat HEX = HexFormat.of().withUpperCase();
    private static final int MICROSECONDS_PER_SECOND = 1_000_000;
    private static final int PICOSECONDS_PER_MICROSECOND = 1_000_000;

    private final List<String> columnNames;
    private final List<Type> columnTypes;
    private final boolean jsonAsText;
    private final Optional<String> constantColumnName;
    private final long constantValue;

    /**
     * @param jsonAsText whether a JSON column takes its value as a string holding JSON text rather than as a nested JSON value
     * @param constantColumnName an additional integer column that gets {@code constantValue} in every row
     */
    public StreamLoadRowEncoder(List<String> columnNames, List<Type> columnTypes, boolean jsonAsText, Optional<String> constantColumnName, long constantValue)
    {
        this.constantColumnName = requireNonNull(constantColumnName, "constantColumnName is null");
        this.constantValue = constantValue;
        checkArgument(columnNames.size() == columnTypes.size(), "columnNames and columnTypes sizes don't match");
        this.columnNames = ImmutableList.copyOf(columnNames);
        this.columnTypes = ImmutableList.copyOf(columnTypes);
        this.jsonAsText = jsonAsText;
        for (int column = 0; column < columnTypes.size(); column++) {
            if (!isSupported(columnTypes.get(column))) {
                throw new TrinoException(NOT_SUPPORTED, "Stream Load cannot write column '%s' of type %s".formatted(columnNames.get(column), columnTypes.get(column).getDisplayName()));
            }
        }
    }

    public Map<String, String> headers()
    {
        List<String> sources = new ArrayList<>();
        List<String> derived = new ArrayList<>();
        List<String> paths = new ArrayList<>();
        for (int column = 0; column < columnNames.size(); column++) {
            String quotedName = "`" + columnNames.get(column).replace("`", "``") + "`";
            if (VARBINARY.equals(columnTypes.get(column))) {
                // JSON cannot carry bytes, so they travel as hexadecimal text and are decoded remotely
                String temporaryName = "__olap_hex_" + column;
                sources.add(temporaryName);
                derived.add(quotedName + " = unhex(" + temporaryName + ")");
            }
            else {
                sources.add(quotedName);
            }
            paths.add("\"$.c" + column + "\"");
        }
        if (constantColumnName.isPresent()) {
            sources.add("`" + constantColumnName.get().replace("`", "``") + "`");
            paths.add("\"$.c" + columnNames.size() + "\"");
        }
        sources.addAll(derived);
        return ImmutableMap.<String, String>builder()
                .put("format", "json")
                .put("strip_outer_array", "true")
                // without strict mode a value that does not fit its column silently becomes NULL
                .put("strict_mode", "true")
                .put("max_filter_ratio", "0")
                .put("columns", String.join(", ", sources))
                .put("jsonpaths", paths.stream().collect(joining(",", "[", "]")))
                .buildOrThrow();
    }

    public void appendRow(StringBuilder output, Page page, int position)
    {
        output.append('{');
        for (int column = 0; column < columnTypes.size(); column++) {
            if (column > 0) {
                output.append(',');
            }
            output.append("\"c").append(column).append("\":");
            Block block = page.getBlock(column);
            if (block.isNull(position)) {
                output.append("null");
            }
            else {
                appendValue(output, columnTypes.get(column), block, position);
            }
        }
        if (constantColumnName.isPresent()) {
            output.append(columnTypes.isEmpty() ? "" : ",").append("\"c").append(columnTypes.size()).append("\":").append(constantValue);
        }
        output.append('}');
    }

    private static boolean isSupported(Type type)
    {
        return type == BOOLEAN || type == TINYINT || type == SMALLINT || type == INTEGER || type == BIGINT ||
                type == REAL || type == DOUBLE || type == DATE ||
                type instanceof DecimalType || type instanceof VarcharType || type instanceof TimestampType ||
                VARBINARY.equals(type) || isJson(type);
    }

    private static boolean isJson(Type type)
    {
        return type.getBaseName().equals(StandardTypes.JSON);
    }

    private void appendValue(StringBuilder output, Type type, Block block, int position)
    {
        if (type == BOOLEAN) {
            output.append(BOOLEAN.getBoolean(block, position));
        }
        else if (type == TINYINT || type == SMALLINT || type == INTEGER || type == BIGINT) {
            output.append(type.getLong(block, position));
        }
        else if (type == REAL) {
            float value = REAL.getFloat(block, position);
            appendFloatingPoint(output, Float.isFinite(value), Float.toString(value));
        }
        else if (type == DOUBLE) {
            double value = DOUBLE.getDouble(block, position);
            appendFloatingPoint(output, Double.isFinite(value), Double.toString(value));
        }
        else if (type instanceof DecimalType decimalType) {
            String value = decimalType.isShort()
                    ? Decimals.toString(decimalType.getLong(block, position), decimalType.getScale())
                    : Decimals.toString((Int128) decimalType.getObject(block, position), decimalType.getScale());
            output.append('"').append(value).append('"');
        }
        else if (type == DATE) {
            output.append('"').append(LocalDate.ofEpochDay(DATE.getInt(block, position))).append('"');
        }
        else if (type instanceof TimestampType timestampType) {
            long epochMicros;
            if (timestampType.isShort()) {
                epochMicros = timestampType.getLong(block, position);
            }
            else {
                // the remote type has microsecond precision
                LongTimestamp timestamp = (LongTimestamp) timestampType.getObject(block, position);
                epochMicros = timestamp.getEpochMicros() + (timestamp.getPicosOfMicro() >= PICOSECONDS_PER_MICROSECOND / 2 ? 1 : 0);
            }
            LocalDateTime dateTime = LocalDateTime.ofEpochSecond(
                    floorDiv(epochMicros, MICROSECONDS_PER_SECOND),
                    floorMod(epochMicros, MICROSECONDS_PER_SECOND) * 1000,
                    ZoneOffset.UTC);
            output.append('"').append(TIMESTAMP_FORMAT.format(dateTime)).append('"');
        }
        else if (type instanceof VarcharType) {
            appendString(output, type.getSlice(block, position).toStringUtf8());
        }
        else if (VARBINARY.equals(type)) {
            Slice value = type.getSlice(block, position);
            output.append('"').append(HEX.formatHex(value.getBytes())).append('"');
        }
        else if (isJson(type)) {
            String json = type.getSlice(block, position).toStringUtf8();
            if (jsonAsText) {
                appendString(output, json);
            }
            else {
                output.append(json);
            }
        }
        else {
            throw new IllegalStateException("Unsupported type: " + type);
        }
    }

    private static void appendFloatingPoint(StringBuilder output, boolean finite, String text)
    {
        if (finite) {
            output.append(text);
        }
        else {
            // NaN, Infinity and -Infinity are not JSON numbers; as strings they are parsed into the column
            output.append('"').append(text).append('"');
        }
    }

    static void appendString(StringBuilder output, String value)
    {
        output.append('"');
        for (int i = 0; i < value.length(); i++) {
            char character = value.charAt(i);
            switch (character) {
                case '"' -> output.append("\\\"");
                case '\\' -> output.append("\\\\");
                case '\n' -> output.append("\\n");
                case '\r' -> output.append("\\r");
                case '\t' -> output.append("\\t");
                default -> {
                    if (character < 0x20 || character == 0x7F) {
                        output.append(String.format("\\u%04x", (int) character));
                    }
                    else {
                        output.append(character);
                    }
                }
            }
        }
        output.append('"');
    }
}
