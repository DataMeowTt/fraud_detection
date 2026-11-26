package com.frauddetection.aggregator.sink;

import com.frauddetection.ml.features.FeatureExtractor;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClickHouseSinkTest {

    @Test
    void enrichedSql_hasOneColumnPerFeature_inModelOrder() {
        String sql = ClickHouseSink.ENRICHED_SQL;
        String columns = sql.substring(sql.indexOf('(') + 1, sql.indexOf(')'));
        List<String> names = Arrays.stream(columns.split(",")).map(String::trim).toList();

        assertEquals("tx_id", names.get(0));
        assertEquals(List.of(FeatureExtractor.FEATURE_NAMES), names.subList(1, names.size() - 1));
        assertEquals("ml_score", names.get(names.size() - 1));

        long placeholders = sql.chars().filter(c -> c == '?').count();
        assertEquals(names.size(), placeholders);
    }

    @Test
    void enrichedTableDdl_hasEveryFeatureColumn() throws Exception {
        String ddl = Files.readString(Path.of("../../infra/clickhouse/initdb/02_tables.sql"));
        String table = ddl.substring(ddl.indexOf("fraud_detection.enriched_transactions"));
        for (String feature : FeatureExtractor.FEATURE_NAMES) {
            assertTrue(table.matches("(?s).*\\n\\s+" + feature + "\\s+Nullable\\(Float32\\).*"),
                    feature + " missing from enriched_transactions");
        }
    }
}
