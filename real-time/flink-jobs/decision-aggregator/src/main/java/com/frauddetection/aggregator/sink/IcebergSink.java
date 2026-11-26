package com.frauddetection.aggregator.sink;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;

import java.util.Map;

/**
 * Append-only sink into one Iceberg table of the Glue catalog. Data files are committed on every checkpoint
 * (60s), so rows show up in Athena up to a checkpoint interval after they are decided.
 * <p>
 * Catalog: GlueCatalog + S3FileIO, warehouse from WAREHOUSE and region from AWS_REGION; credentials from the
 * instance role (AWS SDK default chain), no endpoint and no access key.
 */
public final class IcebergSink {

    static final String DATABASE = System.getenv().getOrDefault("GLUE_DATABASE", "fraud");

    private final TableLoader loader;
    private final Table table;
    private final int writeParallelism;

    IcebergSink(TableLoader loader, int writeParallelism) {
        this.loader = loader;
        this.writeParallelism = writeParallelism;
        loader.open();
        this.table = loader.loadTable();
    }

    /** writeParallelism: 1-2 writers is plenty for the volume and keeps the number of small files down. */
    public static IcebergSink glue(String tableName, int writeParallelism) {
        return new IcebergSink(TableLoader.fromCatalog(glueCatalog(), TableIdentifier.of(DATABASE, tableName)),
                writeParallelism);
    }

    static CatalogLoader glueCatalog() {
        Map<String, String> props = Map.of(
                CatalogProperties.WAREHOUSE_LOCATION, requireEnv("WAREHOUSE"),
                CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO",
                "client.region", requireEnv("AWS_REGION"));
        return CatalogLoader.custom("glue", props, new Configuration(), "org.apache.iceberg.aws.glue.GlueCatalog");
    }

    private static String requireEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(name + " is not set (see /etc/fraud/instance.env)");
        }
        return value;
    }

    /** The RowData type of the table's columns, for the map that produces its rows. */
    public TypeInformation<RowData> rowType() {
        return InternalTypeInfo.of(FlinkSchemaUtil.convert(table.schema()));
    }

    public <T> DataStream<RowData> rows(DataStream<T> in, MapFunction<T, RowData> toRow, String name) {
        return in.map(toRow).returns(rowType()).name(name);
    }

    public DataStreamSink<Void> append(DataStream<RowData> rows, String name) {
        return FlinkSink.forRowData(rows)
                .table(table)
                .tableLoader(loader)
                .distributionMode(DistributionMode.HASH)
                .writeParallelism(writeParallelism)
                .upsert(false)
                .uidPrefix(name)
                .append()
                .name(name);
    }
}
