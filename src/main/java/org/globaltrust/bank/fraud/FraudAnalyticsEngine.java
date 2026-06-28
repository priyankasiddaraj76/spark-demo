package org.globaltrust.bank.fraud;

import lombok.Getter;
import org.apache.spark.sql.*;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.globaltrust.bank.FraudAnalyticsDemo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.xml.crypto.Data;
import java.io.Serializable;
import java.util.*;

import static org.apache.spark.sql.functions.*;

/**
 * A spark-based analytics pipeline for transaction monitoring with built-in
 * handling for data skew
 *
 * Design Rationale:
 * - Handles real world data skew where few merchants generate most transactions
 * - Prevents executor OOM errors and shuffle spills
 * - Provides both manual (salting) and automatic (AQE) skew handling
 * - Full observability with skew analysis reports
 */

@Getter
public class FraudAnalyticsEngine implements Serializable {
    private static final long serialVersionUID = 1L;

    private static final Logger LOGGER = LoggerFactory.getLogger(FraudAnalyticsDemo.class);

    private final FraudAnalyticsConfig config;
    private final SkewDetector skewDetector;
    private final SaltingStrategy saltingStrategy;
    private final AQEManager aqeManager;

    private transient SparkSession spark;

    public FraudAnalyticsEngine(FraudAnalyticsConfig config) {
        this.config = config;
        this.skewDetector = new SkewDetector(config.getSkewDetectorConfig());
        this.saltingStrategy = new SaltingStrategy(config.getSaltingConfig(), skewDetector);
        this.aqeManager = new AQEManager(config.getAqeConfig());
    }

    public void initialize(){
        LOGGER.info("Initializing Fraud Analystics Engine...");

        spark = aqeManager.createAQEEnabledSession(
                config.getAppName(), config.getMaster()
        );

        spark.conf().set("spark.sql.shuffle.partitions", String.valueOf(config.getShufflePartition()));

        LOGGER.info("Fraud analytics engine initiated successfully");
        aqeManager.printAQESettings(spark);
    }

    public FraudAnalyticsResult processTransactions(Dataset<Row> transactions){
        LOGGER.info("Processing transactions for fraud analytics...");
        long startTime = System.currentTimeMillis();

//        Step1: Analyse skew on merchant column
        LOGGER.info("Step1: Analysing merchant skew");
        SkewDetector.SkewAnalysisResult merchantSkew = skewDetector.detectSkew(transactions, "merchantId");

//        Step2: Analyse skew on customer column
        LOGGER.info("Step2: Analysing customer skew");
        SkewDetector.SkewAnalysisResult customerSkew = skewDetector.detectSkew(transactions, "customerId");

//        Step3: Perform merchant aggregations with salting
        LOGGER.info("Step3: Computing merchant fraud aggregations with salting");
        Dataset<Row> merchantAggregations = computeMerchantAggregations(transactions, merchantSkew);

//        Step4: Perform customer aggregations with salting
        LOGGER.info("Step3: Computing customer fraud aggregations with salting");
        Dataset<Row> customerAggregations = computeCustomerAggregations(transactions, customerSkew);

//        Step5: Compute hourly transaction patterns
        LOGGER.info("Step5: Computing hourly transaction patterns");
        Dataset<Row> hourlyPatterns = computeHourlyPatterns(transactions);

//        Step6: Identify suspicious transactions
        LOGGER.info("Step6: Identifying suspisious transactions ");
        Dataset<Row> suspiciousTransactions = identifySuspiciousTransactions(transactions,
                merchantAggregations, customerAggregations);

        long endTime = System.currentTimeMillis();
        long processingTimeMs = endTime-startTime;

        LOGGER.info("Fraud analytics processing completed in {} ms", processingTimeMs);

        return new FraudAnalyticsResult(merchantSkew, customerSkew, merchantAggregations, customerAggregations,
                hourlyPatterns, suspiciousTransactions, processingTimeMs);
    }

    private Dataset<Row> computeMerchantAggregations(Dataset<Row> transactions,
                                                     SkewDetector.SkewAnalysisResult skewAnalysis){
        if(skewAnalysis.hasSkew()){
            LOGGER.info("Using salted aggregation for skewed merchants");

            Map<String, Column> aggregations = new LinkedHashMap<>();
            aggregations.put("transaction_count", count("*"));
            aggregations.put("total_amount", sum("amount"));
            aggregations.put("avg_amount", avg("amount"));
            aggregations.put("max_amount", max("amount"));
            aggregations.put("min_amount", min("amount"));
            aggregations.put("unique_customers", countDistinct("customerId"));
            aggregations.put("fraud_count", sum(when(col("isFraudulent"), 1).otherwise(0)));

            return saltingStrategy.saltedAggregate(transactions, "merchantId", aggregations)
                    .withColumn("fraud_rate",
                            col("fraud_count").divide(col("transaction_count")).multiply(100));

        }else {
            LOGGER.info("No skew detected, using std aggregation");
            return transactions
                    .groupBy("merchantId")
                    .agg(
                            count("*").as("transaction_count"),
                            sum("amount").as("total_amount"),
                            avg("amount").as("avg_amount"),
                            max("amount").as("max_amount"),
                            min("amount").as("min_amount"),
                            countDistinct("customerId").as("unique_customers"),
                            sum(when(col("isFraudulent"), 1).otherwise(0)).as("fraud_count")
                    )
                    .withColumn("fraud_rate", col("fraud_count").divide(col("transaction_count"))
                            .multiply(100));
        }
    }

    private Dataset<Row> computeCustomerAggregations(Dataset<Row> transactions,
                                                     SkewDetector.SkewAnalysisResult skewAnalysis){
        if(skewAnalysis.hasSkew()){
            LOGGER.info("Using salted aggregation for skewed customers");

            Map<String, Column> aggregations = new LinkedHashMap<>();
            aggregations.put("transaction_count", count("*"));
            aggregations.put("total_spent", sum("amount"));
            aggregations.put("avg_spent", avg("amount"));
            aggregations.put("unique_merchants", countDistinct("merchantId"));
            aggregations.put("fraud_incidents", sum(when(col("isFraudulent"), 1).otherwise(0)));

            return saltingStrategy.saltedAggregate(transactions, "customerId", aggregations);

        }else {
            LOGGER.info("No skew detected, using std aggregation");
            return transactions
                    .groupBy("customerId")
                    .agg(
                            count("*").as("transaction_count"),
                            sum("amount").as("total_spent"),
                            avg("amount").as("avg_spent"),
                            countDistinct("merchantId").as("unique_merchants"),
                            sum(when(col("isFraudulent"), 1).otherwise(0)).as("fraud_incidents")
                    );
        }
    }

    private Dataset<Row> computeHourlyPatterns(Dataset<Row> transactions){
        return transactions
                .withColumn("hour", hour(col("transactionTime")))
                .groupBy("hour")
                .agg(
                        count("*").as("transaction_count"),
                        sum("amount").as("total_amount"),
                        avg("amount").as("avg_amount"),
                        sum(when(col("isFraudulent"), 1).otherwise(0)).as("fraud_count")
                )
                .withColumn("fraud_count", col("fraud_count").divide(col("transaction_count"))
                        .multiply(100));
    }

    private Dataset<Row> identifySuspiciousTransactions(Dataset<Row> transactions,
                                                        Dataset<Row> merchantAggs, Dataset<Row> customerAggs){
        Dataset<Row> withMerchantStats = transactions.
                join(
                        merchantAggs.select(
                                col("merchantId"),
                                col("avg_amount").as("merchant_avg"),
                                col("fraud_rate").as("merchant_fraud_rate")
                        ),
                        "merchantId"
                );

        Dataset<Row> withAllStats = withMerchantStats
                .join(
                        customerAggs.select(
                                col("customerId"),
                                col("avg_spent").as("customer_avg"),
                                col("fraud_incidents")
                        ),
                        "customerId"
                );

        return withAllStats
                .withColumn("is_suspicious",
                        col("amount").gt(col("customer_avg").multiply(3))
                .or(col("merchant_fraud_rate").gt(5))
                                .or(col("fraud_incidents").gt(0))
                                .or(col("amount").gt(10000))
            )
                .filter(col("is_suspicious"))
                .select(
                        col("transactionId"),
                        col("customerId"),
                        col("merchantId"),
                        col("amount"),
                        col("transactionTime"),
                        col("customer_avg"),
                        col("merchant_fraud_rate"),
                        col("fraud_incidents")
                );
    }

    public AQEComparisonResult demonstrateAQEBenefits(Dataset<Row> transactions){
        LOGGER.info("Demonstrating AQE benefits...");

        String testQuery = "merchantAggregationWithJoin";

        spark.conf().set("spark.sql.adaptive.enabled", "false");
        long startWithoutAQE = System.currentTimeMillis();

        Dataset<Row> resultWithoutAQE = transactions
                .groupBy("merchantId")
                .agg(count("*").as("cnt"), sum("amount").as("total"))
                .orderBy(desc("cnt"));
        resultWithoutAQE.count();

        long timeWithoutAQE = System.currentTimeMillis() - startWithoutAQE;
        String planWithoutAQE = resultWithoutAQE.queryExecution().executedPlan().toString();

        spark.conf().set("spark.sql.adaptive.enabled", "true");
        aqeManager.configureAQE(spark);

        long startWithAQE = System.currentTimeMillis();

        Dataset<Row> resultWithAQE = transactions
                .groupBy("merchantId")
                .agg(count("*").as("cnt"), sum("amount").as("total"))
                .orderBy(desc("cnt"));
        resultWithAQE.count();

        long timeWithAQE = System.currentTimeMillis()-startWithAQE;
        String planWithAQE = resultWithAQE.queryExecution().executedPlan().toString();

        double improvementPercent = ((double) (timeWithoutAQE-timeWithAQE)/timeWithoutAQE)*100;

        LOGGER.info("AQE Comparison Results: ");
        LOGGER.info(" Without AQE: {}ms", timeWithoutAQE);
        LOGGER.info(" With AQE: {}ms", timeWithAQE);
        LOGGER.info(" Improvement: {:.2f}%", improvementPercent);

        return new AQEComparisonResult(testQuery, timeWithoutAQE, timeWithAQE, improvementPercent,
                planWithoutAQE, planWithAQE, aqeManager.explainAQEBenefits());
    }

    public Dataset<Row> generateSampleTransactions(int numTransactions){
        LOGGER.info("Generating {} sample transactions with realistic skew...", numTransactions);

        List<Row> rows = new ArrayList<>();
        Random random = new Random(42);

        String[] hotMerchants = {"MERCHANT_A, MERCHANT_B"};
        String[] normalMerchants = new String[100];
        for(int i=0; i<100; i++){
            normalMerchants[i] = "MERCHANT_"+(i+100);
        }

        for(int i=0; i<numTransactions; i++){
            String trandactionId = "TXN_"+String.format("%08d", i);
            String customerId = "CUST_"+ String.format("%06d", random.nextInt(100000));

            String merchantId;
            if(random.nextDouble() < 0.3){
                merchantId = hotMerchants[random.nextInt(hotMerchants.length)];
            }else {
                merchantId = normalMerchants[random.nextInt(normalMerchants.length)];
            }

            double amount = 10 + random.nextDouble() * 990;
            boolean isFraudulent = random.nextDouble() < 0.01;
            long timestamp = System.currentTimeMillis() - random.nextInt(86400000);

            rows.add(RowFactory.create(
                    trandactionId,
                    customerId,
                    merchantId,
                    amount,
                    new java.sql.Timestamp(timestamp),
                    isFraudulent
            ));
        }

        StructType schema = new StructType()
                .add("transactionId", DataTypes.StringType)
                .add("customerId", DataTypes.StringType)
                .add("merchantId", DataTypes.StringType)
                .add("amount", DataTypes.DoubleType)
                .add("transactionTime", DataTypes.TimestampType)
                .add("isFraudulent", DataTypes.BooleanType);

        return spark.createDataFrame(rows, schema);
    }

    public void  stop(){
        if(spark != null){
            spark.stop();
        }
    }

    @Getter
    public static  class FraudAnalyticsResult implements Serializable{
        private static final long serialVersionUID = 1L;

        private final SkewDetector.SkewAnalysisResult merchantSkewAnalysis;
        private final SkewDetector.SkewAnalysisResult customerSkewAnalysis;
        private final Dataset<Row> merchantAggregations;
        private final Dataset<Row> customerAggregations;
        private final Dataset<Row> hourlyPatterns;
        private final Dataset<Row> suspiciousTransactions;
        private final long processingTimeMs;

        public FraudAnalyticsResult(SkewDetector.SkewAnalysisResult merchantSkewAnalysis,
                                    SkewDetector.SkewAnalysisResult customerSkewAnalysis,
                                    Dataset<Row> merchantAggregations, Dataset<Row> customerAggregations,
                                    Dataset<Row> hourlyPatterns, Dataset<Row> suspiciousTransactions,
                                    long processingTimeMs) {
            this.merchantSkewAnalysis = merchantSkewAnalysis;
            this.customerSkewAnalysis = customerSkewAnalysis;
            this.merchantAggregations = merchantAggregations;
            this.customerAggregations = customerAggregations;
            this.hourlyPatterns = hourlyPatterns;
            this.suspiciousTransactions = suspiciousTransactions;
            this.processingTimeMs = processingTimeMs;
        }

    }

    @Getter
    public static class AQEComparisonResult implements Serializable{
        private static final long serialVersionUID = 1L;

        private final String queryName;
        private final long timeWithoutAQE;
        private final long timeWithAQE;
        private final double improvementPercent;
        private final String planWithoutAQE;
        private final String planWithAQE;
        private final String explanation;

        public AQEComparisonResult(String queryName, long timeWithoutAQE, long timeWithAQE,
                                   double improvementPercent, String planWithoutAQE, String planWithAQE,
                                   String explanation) {
            this.queryName = queryName;
            this.timeWithoutAQE = timeWithoutAQE;
            this.timeWithAQE = timeWithAQE;
            this.improvementPercent = improvementPercent;
            this.planWithoutAQE = planWithoutAQE;
            this.planWithAQE = planWithAQE;
            this.explanation = explanation;
        }
    }
}
