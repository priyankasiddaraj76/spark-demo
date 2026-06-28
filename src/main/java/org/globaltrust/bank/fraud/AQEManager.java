package org.globaltrust.bank.fraud;

import lombok.Getter;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

@Getter
public class AQEManager implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(AQEManager.class);

    private final AQEConfig config;

    public AQEManager() {
        this(new AQEConfig());
    }

    public AQEManager(AQEConfig config) {
        this.config = config;
    }

    public SparkSession configureAQE(SparkSession spark) {
        LOGGER.info("Configuring AQE...");

        spark.conf().set("spark.sql.adaptove.enabled", String.valueOf(config.isEnabled()));

        if (config.isEnabled()) {
            spark.conf().set("spark.sql.adaptive.coalescePartitions.enabled",
                    String.valueOf(config.isCoalescePartitionsEnabled()));
            spark.conf().set("spark.sql.adaptive.coalescePartitions.minPartitionSize",
                    String.valueOf(config.getMinPartitionSize()));
            spark.conf().set("spark.sql.adaptive.coalescePartitions.initialPartitionNum",
                    String.valueOf(config.getMinPartitionNum()));
            spark.conf().set("spark.sql.adaptive.advisoryPartitionSizeInBytes",
                    String.valueOf(config.getAdvisoryPartitionSize()));

            spark.conf().set("spark.sql.adaptive.localShuffleReader.enabled",
                    String.valueOf(config.isLocalShuffleReaderEnabled()));
            spark.conf().set("spark.sql.autoBroadcastJoinThreshold",
                    String.valueOf(config.getAutoBroadcastJoinThreshold()));

            spark.conf().set("spark.sql.adaptive.skewJoin.enabled",
                    String.valueOf(config.isSkewJoinEnabled()));
            spark.conf().set("spark.sql.adaptive.skewJoin.skewedPartitionFactor",
                    String.valueOf(config.getSkewedPartitionFactor()));
            spark.conf().set("spark.sql.skewJoin.skewedPartitionThresholdInBytes",
                    String.valueOf(config.getSkewedPartitionThreshold()));

            LOGGER.info("AQE Configuration Applied: ");
            LOGGER.info(" - Coalesce partitions: {}", config.isCoalescePartitionsEnabled());
            LOGGER.info(" - Min partition size: {}", config.getMinPartitionSize());
            LOGGER.info(" - Advisory partition size: {}", config.getAdvisoryPartitionSize());
            LOGGER.info(" - Auto broadcast threshold: {}", config.getAutoBroadcastJoinThreshold());
            LOGGER.info(" - Skew join enabled: {}", config.isSkewJoinEnabled());
            LOGGER.info(" - Skew factor: {}", config.getSkewedPartitionFactor());
            LOGGER.info(" - Skew threshold: {}", config.getSkewedPartitionThreshold());
        }
        return spark;
    }

    public SparkSession createAQEEnabledSession(String appName, String master){
        SparkSession.Builder builder = SparkSession.builder()
                .appName(appName)
                .master(master);

        if(config.isEnabled()){
            builder.config("spark.sql.adaptive.enabled", "true")
                    .config("spark.sql.adaptive.coalescePartitions.enabled",
                            String.valueOf(config.isCoalescePartitionsEnabled()))
                    .config("spark.sql.adaptive.coalescePartitions.minPartitionSize",
                            String.valueOf(config.getMinPartitionSize()))
                    .config("spark.sql.adaptive.advisoryPartitionSizeInBytes",
                            String.valueOf(config.getAdvisoryPartitionSize()))
                    .config("spark.sql.adaptive.skewJoin.enabled",
                            String.valueOf(config.isSkewJoinEnabled()))
                    .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor",
                            String.valueOf(config.getSkewedPartitionFactor()))
                    .config("spark.sql.skewJoin.skewedPartitionThresholdInBytes",
                            String.valueOf(config.getSkewedPartitionThreshold()))
                    .config("spark.sql.autoBroadcastJoinThreshold",
                            String.valueOf(config.getAutoBroadcastJoinThreshold()));
        }

        SparkSession spark = builder.getOrCreate();
        LOGGER.info("Created AQE-enabled Spark session: {}", appName);
        return spark;
    }

    public Map<String, String> getAQESettings(SparkSession spark){
        Map<String, String> settings = new HashMap<>();

        String[] aqeConfigs = {
                "spark.sql.adaptove.enabled",
                "spark.sql.adaptive.coalescePartitions.enabled",
                "spark.sql.adaptive.coalescePartitions.minPartitionSize",
                "spark.sql.adaptive.coalescePartitions.initialPartitionNum",
                "spark.sql.adaptive.advisoryPartitionSizeInBytes",
                "spark.sql.adaptive.localShuffleReader.enabled",
                "spark.sql.autoBroadcastJoinThreshold",
                "spark.sql.adaptive.skewJoin.enabled",
                "spark.sql.adaptive.skewJoin.skewedPartitionFactor",
                "spark.sql.skewJoin.skewedPartitionThresholdInBytes"
        };

        for(String configKey: aqeConfigs){
            try {
                settings.put(configKey, spark.conf().get(configKey));
            }catch (Exception e){
                settings.put(configKey, "NOT SET");
            }
        }
        return settings;
    }

    public void printAQESettings(SparkSession spark){
        LOGGER.info("=== Current AQE Settings ==");
        Map<String, String> settings = getAQESettings(spark);
        for(Map.Entry<String, String> entry: settings.entrySet()){
            LOGGER.info(" {} : {} ", entry.getKey(), entry.getValue());
        }
    }

    public String explainAQEBenefits(){
        StringBuilder explanation = new StringBuilder();

        explanation.append("=== Adaptive Query Execution Benefits===\n\n");
        explanation.append("1. COALESCING SHUFFLE PARTITIONS\n");
        explanation.append("   Problem: Static partition count leads to many small partitions\n");
        explanation.append("   Solution: AQE combines small partitions at runtime\n");
        explanation.append("   Benefit: Reduces task overhead and improves parallelism\n\n");

        explanation.append("2. CONVERTING JOINS AT RUNTIME\n");
        explanation.append("   Problem: Optimizer may choose suboptimal join strategy\n");
        explanation.append("   Solution: AQE converts Sort-Merge tp Broadcast when data is small\n");
        explanation.append("   Benefit: Eliminates expensive shuffle for small tables\n\n");

        explanation.append("3. SKEW JOIN OPTIMIZATION\n");
        explanation.append("   Problem: Skew data causes uneven task distribution\n");
        explanation.append("   Solution: AQE splits skewed paritions automatically\n");
        explanation.append("   Benefit: Even workload distribution, no OOM errors\n\n");

        explanation.append("4. RUNTIME STATISTICS\n");
        explanation.append("   Problem: Compile-time statistics may be inaccurate\n");
        explanation.append("   Solution: AQE uses actual runtime statistics\n");
        explanation.append("   Benefit: Better execution plans based on real data\n\n");

        explanation.append("Configuration Recommendations\n");
        explanation.append("- spark.sql.adaptove.enabled = true\n");
        explanation.append("- spark.sql.adaptive.coalescePartitions.enabled = true\n");
        explanation.append("- spark.sql.adaptive.skewJoin.enabled = true\n");
        explanation.append("- spark.sql.adaptive.advisoryPartitionSizeInBytes = 64MB-128MB\n");
        explanation.append("- spark.sql.adaptive.skewJoin.skewedPartitionFactor=5\n");
        return explanation.toString();
    }

}
