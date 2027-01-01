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

import java.math.BigDecimal;
import java.math.MathContext;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.List;

import static com.google.common.collect.ImmutableList.toImmutableList;

/**
 * Brings values returned by Trino and by a direct JDBC query to one textual form, so results can be compared.
 */
final class ResultNormalizer
{
    private static final DateTimeFormatter TIMESTAMP_FORMAT = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS");
    private static final MathContext FLOATING_POINT_DIGITS = new MathContext(12);

    private ResultNormalizer() {}

    static List<String> normalizeRows(List<? extends List<?>> rows, boolean ordered)
    {
        List<String> normalized = rows.stream()
                .map(row -> row.stream().map(ResultNormalizer::normalize).collect(toImmutableList()).toString())
                .collect(toImmutableList());
        return ordered ? normalized : normalized.stream().sorted().collect(toImmutableList());
    }

    static String normalize(Object value)
    {
        return switch (value) {
            case null -> "<NULL>";
            case Boolean bool -> bool ? "1" : "0";
            case Double number -> floatingPoint(number);
            case Float number -> floatingPoint(Double.parseDouble(number.toString()));
            case Number number -> new BigDecimal(number.toString()).stripTrailingZeros().toPlainString();
            case java.sql.Date date -> date.toLocalDate().toString();
            case LocalDate date -> date.toString();
            case java.sql.Timestamp timestamp -> TIMESTAMP_FORMAT.format(timestamp.toLocalDateTime());
            case LocalDateTime timestamp -> TIMESTAMP_FORMAT.format(timestamp);
            case byte[] bytes -> "x" + HexFormat.of().formatHex(bytes);
            default -> "'" + value + "'";
        };
    }

    private static String floatingPoint(double value)
    {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            return Double.toString(value);
        }
        return new BigDecimal(value).round(FLOATING_POINT_DIGITS).stripTrailingZeros().toPlainString();
    }
}
