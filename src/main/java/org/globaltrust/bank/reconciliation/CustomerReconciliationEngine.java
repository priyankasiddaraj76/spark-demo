package org.globaltrust.bank.reconciliation;

import lombok.Data;
import lombok.Getter;
import lombok.Setter;
import org.apache.spark.internal.config.R;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.apache.spark.SparkContext.getOrCreate;
import static org.apache.spark.sql.functions.*;

@Getter
@Setter
public class CustomerReconciliationEngine implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(CustomerReconciliationEngine.class);

    private final ReconciliationConfig config;
    private final JoinStrategySelector joinStrategySelector;

    private transient SparkSession spark;

    public CustomerReconciliationEngine(ReconciliationConfig config) {
        this.config = config;
        this.joinStrategySelector = new JoinStrategySelector(config.getJoinStrategyConfig());
    }

    public void initialize(){
        LOGGER.info("Initializing Customer Reconsiliation Engine");

        spark = SparkSession.builder()
                .appName(config.getAppName())
                .master(config.getMaster())
                .config("spark.sql.shuffle.partitions", String.valueOf(config.getShufflePartitions()))
                .config("spark.sql.autobroadcastJoinThreshold", String.valueOf(config.getJoinStrategyConfig()
                        .getBroadcastThresholdBytes()))
                .config("spark.sql.join.preferSortMergeJoin", String.valueOf(config.getJoinStrategyConfig()
                        .isPreferSortMergeJoin()))
                .getOrCreate();
    }

    public ReconsiliationResult reconcile(Dataset<Row> customerMaster, Dataset<Row> dailyTransactions){
        LOGGER.info("Starting customer recolciliation process");
        long startTime = System.currentTimeMillis();

        LOGGER.info("Step1: Analysing datsets and selecting join strategy");
        JoinStrategySelector.JoinStrategyRecommendation recommendation =
                joinStrategySelector.analyzeAndRecommend(customerMaster, dailyTransactions, "customerId");

        LOGGER.info("Step2: Executing join with {} strategy ", recommendation.getStrategy());
        Dataset<Row> joinedData = executeJoinWithStrategy(customerMaster, dailyTransactions,
                "customerId", recommendation);

        LOGGER.info("Step3: Generating customer transaction summaries");
        Dataset<Row> customerSummaries = generateCustomerSummaries(joinedData);

        LOGGER.info("Step4: Finding unmatched transations");
        Dataset<Row> unmatchedTrasactions = findUnmatchedTransactions(customerMaster, dailyTransactions);

        LOGGER.info("Step5: Finding inactive customers with transactions");
        Dataset<Row> inactiveCustomerTransactions = findInactiveCustomerTransactions(joinedData);

        LOGGER.info("Step6: Generating discrepency report");
        Dataset<Row> discrepencies = generateDiscrepencyReport(customerSummaries, dailyTransactions, joinedData);

        long endTime = System.currentTimeMillis();
        long processingTimeMs = endTime-startTime;

        LOGGER.info("Reconciliation completed");

        return new ReconsiliationResult(recommendation, joinedData, customerSummaries,
                unmatchedTrasactions, inactiveCustomerTransactions, discrepencies, processingTimeMs);
    }

    private Dataset<Row> executeJoinWithStrategy(Dataset<Row> customerMaster, Dataset<Row> dailyTransactions,
                                           String joinKey, JoinStrategySelector.JoinStrategyRecommendation recommendation){
        Dataset<Row> result;
        switch(recommendation.getStrategy()){
            case BROADCAST_HASH_JOIN:
                LOGGER.info("Executing broadcast hash join - broadcasting customer master");
                result = dailyTransactions.join(broadcast(customerMaster),
                        dailyTransactions.col(joinKey).equalTo(customerMaster.col(joinKey)), "left");
                break;
            case SHUFFLED_HASH_JOIN:
                LOGGER.info("Executing shuffled hash join");
                result = dailyTransactions.join(customerMaster,
                        dailyTransactions.col(joinKey).equalTo(customerMaster.col(joinKey)), "left");
                break;
            case SORT_MERGE_JOIN:
            default:
                LOGGER.info("Executing sort merge join");
                result = dailyTransactions.join(customerMaster,
                        dailyTransactions.col(joinKey).equalTo(customerMaster.col(joinKey)), "left");
                break;

        }
        return result.drop(customerMaster.col(joinKey));
    }

    private Dataset<Row> generateCustomerSummaries(Dataset<Row> joinedData){
        return joinedData
                .groupBy(
                        col("customerId"),
                        col("firstName"),
                        col("lastName"),
                        col("customerSegment"),
                        col("accountStatus")
                )
                .agg(
                        count("*").as("transaction_count"),
                        sum("amount").as("total_amount"),
                        avg("amount").as("avg_transaction_amount"),
                        min("amount").as("min_transaction_amount"),
                        max("amount").as("max_transaction_amount"),
                        countDistinct("merchantId").as("unique_merchants"),
                        countDistinct("transactionType").as("transaction_types"),
                        max("transactionTime").as("last_transaction_time")
                )
                .orderBy(desc("total_amount"));
    }

    private Dataset<Row> findUnmatchedTransactions(Dataset<Row> customerMaster, Dataset<Row> dailyTransactions){
        return dailyTransactions.join(customerMaster,
                dailyTransactions.col("customerId").equalTo(customerMaster.col("customerId")), "left_anti");
    }

    private Dataset<Row> findInactiveCustomerTransactions(Dataset<Row> joinedData){
        return joinedData
                .filter(col("accountStatus").isin("INACTIVE", "SUSPENDED", "CLOSED"))
                .select(
                        col("customerId"),
                        col("firstName"),
                        col("lastName"),
                        col("accountStatus"),
                        col("transactionId"),
                        col("transactionTime"),
                        col("amount"),
                        col("merchantId"),
                        col("transactionType")
                );
    }

    private Dataset<Row> generateDiscrepencyReport(Dataset<Row> customerMaster, Dataset<Row> dailyTransactions,
                                                   Dataset<Row> joinedData){
        Dataset<Row> customerWithoutTransactions= customerMaster.join(
                dailyTransactions,
                customerMaster.col("customerId").equalTo(dailyTransactions.col("customerId")), "left_anti"
        ).withColumn("discrepencyType", lit("NO_TRANSACTIONS"));

        Dataset<Row> amountAnomalies = joinedData
                .filter(col("amount").lt(0).or(col("amount").gt(100000)))
                .withColumn("discrepencyType", lit("AMOUNT_ANOMALY"))
                .select(
                        col("customerId"),
                        col("transactionId"),
                        col("amount"),
                        col("discrepencyType")
                );

        return customerWithoutTransactions
                .select(
                        col("customerId"),
                        lit(null).as("transactionId"),
                        lit(null).cast(DataTypes.DoubleType).as("amount"),
                        col("discrepencyType")
                )
                .union(amountAnomalies);
    }

    public Dataset<Row> generateSampleCustomerMaster(int numCustomers){
        LOGGER.info("Generating {} sample customers", numCustomers);

        List<Row> rows = new ArrayList<>();
        Random random = new Random(42);
        String segments[] = {"RETAIL", "PREMIUM", "PRIVATE", "CORPORATE"};
        String[] statuses = {"ACTIVE", "INACTIVE", "SUSPENDED", "CLOSED"};

        for (int i=0; i< numCustomers; i++){
            rows.add(RowFactory.create(
                    "CUST_" + String.format("%08d", i),
                    "FirstName_" + i,
                    "LastName_" + i,
                    "customer"+i+"@gmail.com",
                    "+1-555-1234",
                    segments[random.nextInt(segments.length)],
                    statuses[random.nextInt(statuses.length)]
            ));
        }

        StructType schema = new StructType()
                .add("customerId", DataTypes.StringType)
                .add("firstName", DataTypes.StringType)
                .add("lastName", DataTypes.StringType)
                .add("email", DataTypes.StringType)
                .add("phoneNumber", DataTypes.StringType)
                .add("customerSegment", DataTypes.StringType)
                .add("accountStatus", DataTypes.StringType);

                return spark.createDataFrame(rows, schema);
    }

    public Dataset<Row> generateSampleTransactions(int numTransactions, int numCustomers){
        LOGGER.info("Generating {} sample transactions", numTransactions);

        List<Row> rows = new ArrayList<>();
        Random random = new Random(42);
        String[] types = {"PURCHASE", "WITHDRAWAL", "TRANSFER", "DEPOSIT"};
        String[] channels = {"POS", "ONLINE", "ATM", "MOBILE"};

        for (int i=0; i< numTransactions; i++){
            String customerId;
            if(random.nextDouble() < 0.02){
                customerId = "UNKNOWN_" + random.nextInt(1000);
            }else {
                customerId = "CUST_" + random.nextInt(numCustomers);
            }

            rows.add(RowFactory.create(
                    "TXN_" + String.format("%010d", i),
                    customerId,
                    "MERCHANT_" + random.nextInt(1000),
                    random.nextDouble()*200000 - 50000,
                    types[random.nextInt(types.length)],
                    channels[random.nextInt(channels.length)],
                    new java.sql.Timestamp(System.currentTimeMillis() - random.nextInt(30*24*60*60))
            ));
        }
        StructType schema = new StructType()
                .add("transactionId", DataTypes.StringType)
                .add("customerId", DataTypes.StringType)
                .add("merchantId", DataTypes.StringType)
                .add("amount", DataTypes.DoubleType)
                .add("transactionType", DataTypes.StringType)
                .add("channel", DataTypes.StringType)
                .add("transactionTime", DataTypes.TimestampType);

        return spark.createDataFrame(rows, schema);
    }

    public void stop(){
        if(spark!=null){
            spark.stop();
        }
    }

    public String explainJoinStrategyForBankData(){
        StringBuilder sb = new StringBuilder();
        LOGGER.info("JOIN STRATEGY ANALYSIS FOR BANK RECONCILIATION");

        sb.append("Dataset Characteristics:");
        sb.append("Customer master: 5 million records");
        sb.append("Daily transactions: 50 million records");
        sb.append("Join Key: customerId");
        sb.append("Relationship: Many-to-One ");

        sb.append("Strategy analysis:");
        sb.append("1. BROADCAST HASH JOIN - NOT OPTIMAL\n");
        sb.append("   - Customer master size: 5 million records, estimated size: ~500MB\n");
        sb.append("   - Daily transactions size: 50 million records, estimated size: ~5GB\n");
        sb.append("   - Broadcasting customer master may exceed the broadcast threshold (default 10MB)\n");
        sb.append("   - May lead to OOM errors on executors if broadcasted\n");
        sb.append("   - Not recommended for this scenario\n");

        sb.append("2. SHUFFLED HASH JOIN - POSSIBLE BUT NOT OPTIMAL\n");
        sb.append("   - Both datasets will be shuffled across the cluster\n");
        sb.append("   - May lead to skewed partitions if customerId distribution is uneven\n");
        sb.append("   - Can be used if customer master is small enough to fit in memory\n");
        sb.append("   - Not the most efficient for large datasets\n");

        sb.append("3. SORT MERGE JOIN - RECOMMENDED\n");
        sb.append("   - Both datasets are sorted and merged on the join key\n");
        sb.append("   - Handles large datasets efficiently\n");
        sb.append("   - Can leverage Spark's adaptive query execution (AQE) to optimize\n");
        sb.append("   - Recommended for this reconciliation scenario\n");

        return sb.toString();
    }

    @Getter
    public static class ReconsiliationResult implements Serializable{
        private static final long serialVersionUID = 1L;

        private final JoinStrategySelector.JoinStrategyRecommendation joinRecommendation;
        private final Dataset<Row> joinedData;
        private final Dataset<Row> customerSummaries;
        private final Dataset<Row> unmatchedTransactions;
        private final Dataset<Row> inactiveCustomerTransactions;
        private final Dataset<Row> discrepencies;
        private final long processingTimeMs;

        public ReconsiliationResult(JoinStrategySelector.JoinStrategyRecommendation joinRecommendation,
                                    Dataset<Row> joinedData, Dataset<Row> customerSummaries,
                                    Dataset<Row> unmatchedTransactions, Dataset<Row> inactiveCustomerTransactions,
                                    Dataset<Row> discrepencies, long processingTimeMs) {
            this.joinRecommendation = joinRecommendation;
            this.joinedData = joinedData;
            this.customerSummaries = customerSummaries;
            this.unmatchedTransactions = unmatchedTransactions;
            this.inactiveCustomerTransactions = inactiveCustomerTransactions;
            this.discrepencies = discrepencies;
            this.processingTimeMs = processingTimeMs;
        }


    }
}
