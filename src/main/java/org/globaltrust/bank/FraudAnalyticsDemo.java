package org.globaltrust.bank;

import org.apache.spark.annotation.Stable;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.globaltrust.bank.fraud.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import javax.xml.crypto.Data;
import java.io.Serializable;

import static org.apache.spark.sql.functions.desc;

/**
 * This demonstrates
 * 1. Skew detection - Programatically identifying skewed keys
 * 2. Salting Strategy - Distributing skewed keys across partitions
 * 3. AQE config
 */
public class FraudAnalyticsDemo {
    private static final Logger LOGGER = LoggerFactory.getLogger(FraudAnalyticsDemo.class);

    public static void main(String[] args){
        LOGGER.info("=".repeat(70));
        LOGGER.info("Global Trust Bank - Fraud Analytics Processing Engine Demo");
        LOGGER.info("=".repeat(70));

        FraudAnalyticsConfig config = FraudAnalyticsConfig.builder()
                .appName("FraudAnalyticsDemo")
                .master("local[*]")
                .shufflePartition(200)
                .skewDetectorConfig(SkewDetectorConfig.builder()
                        .skewMultiplier(10.0)
                        .percentileThreshold(0.95)
                        .build())
                .saltingConfig(SaltingConfig.builder()
                        .lowSkewbuckets(4)
                        .mediumSkewBuskets(8)
                        .highSkewBuckets(16)
                        .criticalSkewBuckets(32)
                        .build())
                .aqeConfig(AQEConfig.builder()
                        .enabled(true)
                        .coalescePartitionsEnabled(true)
                        .skewJoinEnabled(true)
                        .skewedPartitionFactor(5.0)
                        .advisoryPartitionSize("64MB")
                        .build()
                )
                .build();

        FraudAnalyticsEngine engine = new FraudAnalyticsEngine(config);
        engine.initialize();

        try {
            demonstrateSkewDetection(engine);
            demonstrateSaltingStrategy(engine);
            demonstrateAQE(engine);
            demonstrateFullPipeline(engine);
        }finally {
            engine.stop();
        }

        LOGGER.info("=".repeat(70));
        LOGGER.info("Fraud Analytics Demo Completed");
        LOGGER.info("=".repeat(70));

    }

    private static void  demonstrateSkewDetection(FraudAnalyticsEngine engine){
        LOGGER.info("\n" + "-".repeat(50));
        LOGGER.info("DEMO1: Skew Detection");
        LOGGER.info("-".repeat(50));

        Dataset<Row> transactions = engine.generateSampleTransactions(100000);
        transactions.cache();

        LOGGER.info("Generated {} transactions with skewed merchant distribution", transactions.count());

        SkewDetector skewDetector = new SkewDetector(SkewDetectorConfig.builder()
                .skewMultiplier(5.0)
                .percentileThreshold(0.95)
                .build());

        SkewDetector.SkewAnalysisResult result = skewDetector.detectSkew(transactions, "merchantId");

        LOGGER.info("\n=== Skew Analysis Results ===");
        LOGGER.info("Column {}", result.getKeyColumn());
        LOGGER.info("Total records: {}", result.getTotalRecords());
        LOGGER.info("Unique Keys: {}", result.getUniqueKeys());
        LOGGER.info("Average frequency: {:.2f}%", result.getAvgFrequency());
        LOGGER.info("Max frequency: {}", result.getMaxFrequency());
        LOGGER.info("Coeffienct of variation: {:.2f}",result.getCoefficientOfVariation());
        LOGGER.info("Skew severity: {} - {}", result.getSeverity(), result.getSeverity().getDesc());

        if(result.hasSkew()){
            LOGGER.info("\nSkewed keys found: {}", result.getSkewedKeys().size());
            LOGGER.info("Top skewed keys:");
            int count = 0;
            for(SkewDetector.SkewedKey key : result.getSkewedKeys()){
                if(count++ > 5) break;
                LOGGER.info(" {} -{} transactions ({:.2f}x average, {:.2f}% of total",
                        key.getKey(), key.getFrequency(), key.getSkewRatio(), key.getPercentageOfTotal());
            }
        }

        transactions.unpersist();
    }

    public static void demonstrateSaltingStrategy(FraudAnalyticsEngine engine){
        LOGGER.info("\n" + "-".repeat(50));
        LOGGER.info("DEMO2: Salting Startegy");
        LOGGER.info("-".repeat(50));

        Dataset<Row> transactions = engine.generateSampleTransactions(50000);

        SaltingStrategy saltingStrategy = new SaltingStrategy(
                SaltingConfig.builder()
                        .mediumSkewBuskets(8)
                        .highSkewBuckets(16)
                        .build()
        );

        LOGGER.info("Appplying salting to merchantId column...");
        SaltingStrategy.SaltedDataset salted = saltingStrategy.applySalting(transactions, "merchantId");

        if(salted.isSalted()){
            LOGGER.info("Salting Applied");
            LOGGER.info(" Original Key Column: {}", salted.getOriginalKewColumn());
            LOGGER.info(" Salted key column: {}", salted.getSaltedKeyColumn());
            LOGGER.info(" SaltBuckets: {}", salted.getSaltBuckets());
            LOGGER.info(" Skew Severity: {}", salted.getSkewAnalysis().getSeverity());

            LOGGER.info("Sample of salted data...");
            salted.getDataset()
                    .select("merchantId", "merchantId_salt", "merchantId_salted")
                    .filter("merchantId IN ('MERCHANT_A', 'MERCHANT_B')")
                    .show(10, false);
        }
    }

    private static void demonstrateAQE(FraudAnalyticsEngine engine){
        LOGGER.info("\n" + "-".repeat(50));
        LOGGER.info("DEMO3: AQE");
        LOGGER.info("-".repeat(50));

        AQEManager aqeManager = new AQEManager();
        LOGGER.info(aqeManager.explainAQEBenefits());

        LOGGER.info("\n Current AQE configuration:");
        aqeManager.printAQESettings(engine.getSpark());

        Dataset<Row> transactions = engine.generateSampleTransactions(100000);

        LOGGER.info("\n Running AQE comparison test...");
        FraudAnalyticsEngine.AQEComparisonResult comparison =
                engine.demonstrateAQEBenefits(transactions);

        LOGGER.info("\n===AQE Performance comparison===");
        LOGGER.info("Query: {}", comparison.getQueryName());
        LOGGER.info("TIME WITHOUT AQE: {}ms", comparison.getTimeWithoutAQE());
        LOGGER.info("TIME WITH AQE: {}ms", comparison.getTimeWithAQE());
        LOGGER.info("Improvement: {:.2f}%", comparison.getImprovementPercent());


    }

    private static void demonstrateFullPipeline(FraudAnalyticsEngine engine){
        LOGGER.info("\n" + "-".repeat(50));
        LOGGER.info("DEMO4: Full Fraud Analytics Pipeline");
        LOGGER.info("-".repeat(50));

        Dataset<Row> transactions = engine.generateSampleTransactions(10000);
        transactions.cache();

        LOGGER.info("Processing {} transactions through fraud analytics pipeline...", transactions.count());

        FraudAnalyticsEngine.FraudAnalyticsResult result = engine.processTransactions(transactions);

        LOGGER.info("\n Fraud Analytics results");
        LOGGER.info("Processing time: {}ms", result.getProcessingTimeMs());

        LOGGER.info("\n---Merchant Skew Analysis---");
        LOGGER.info("Severity: {}", result.getMerchantSkewAnalysis().getSeverity());
        LOGGER.info("Skewed Merchants: {}", result.getMerchantSkewAnalysis().getSkewedKeys().size());

        LOGGER.info("\n---Customer Skew Analysis---");
        LOGGER.info("Severity: {}", result.getCustomerSkewAnalysis().getSeverity());
        LOGGER.info("Skewed Merchants: {}", result.getCustomerSkewAnalysis().getSkewedKeys().size());

        LOGGER.info("\n---Top merchants by transaction count---");
        result.getMerchantAggregations()
                .orderBy(desc("transaction_count"))
                .show(10, false);

        LOGGER.info("\n---Hourly transaction patterns---");
        result.getHourlyPatterns().show(24, false);

        long suspiciousCount = result.getSuspiciousTransactions().count();
        LOGGER.info("\n---Suspicious transactions---");
        LOGGER.info("Total suspicious: {}", suspiciousCount);
        if(suspiciousCount > 0){
            result.getSuspiciousTransactions().show(10, false);
        }

        transactions.unpersist();

    }
}
