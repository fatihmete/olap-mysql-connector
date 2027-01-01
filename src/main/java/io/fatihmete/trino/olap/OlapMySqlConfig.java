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

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import jakarta.validation.constraints.NotNull;

public class OlapMySqlConfig
{
    private OlapDialectType dialect = OlapDialectType.STARROCKS;
    private boolean caseSensitiveStrings = true;
    private boolean convertAvgToSumCount;

    @NotNull
    public OlapDialectType getDialect()
    {
        return dialect;
    }

    @Config("olap.dialect")
    @ConfigDescription("SQL dialect of the remote OLAP database")
    public OlapMySqlConfig setDialect(OlapDialectType dialect)
    {
        this.dialect = dialect;
        return this;
    }

    public boolean isCaseSensitiveStrings()
    {
        return caseSensitiveStrings;
    }

    @Config("olap.case-sensitive-strings")
    @ConfigDescription("Treat remote string columns as case-sensitive, binary-ordered and not space-padded, enabling full pushdown of string predicates, grouping, ordering and joins")
    public OlapMySqlConfig setCaseSensitiveStrings(boolean caseSensitiveStrings)
    {
        this.caseSensitiveStrings = caseSensitiveStrings;
        return this;
    }

    public boolean isConvertAvgToSumCount()
    {
        return convertAvgToSumCount;
    }

    @Config("olap.convert-avg-to-sum-count")
    @ConfigDescription("Push avg over a decimal down as sum and count, and divide in Trino")
    public OlapMySqlConfig setConvertAvgToSumCount(boolean convertAvgToSumCount)
    {
        this.convertAvgToSumCount = convertAvgToSumCount;
        return this;
    }
}
