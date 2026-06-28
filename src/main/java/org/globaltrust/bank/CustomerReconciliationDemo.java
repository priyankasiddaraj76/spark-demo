package org.globaltrust.bank;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.globaltrust.bank.reconciliation.CustomerReconciliationEngine;
import org.globaltrust.bank.reconciliation.JoinStrategyConfig;
import org.globaltrust.bank.reconciliation.JoinStrategySelector;
import org.globaltrust.bank.reconciliation.ReconciliationConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CustomerReconciliationDemo {
    private static final Logger LOGGER = LoggerFactory.getLogger(CustomerReconciliationDemo.class);

    public static void main(String[] args) {
        LOGGER.info("Starting Customer Reconciliation Demo...");

        ReconciliationConfig config = ReconciliationConfig.builder()
                        .appName("CustomerReconciliationDemo")
                        .master("local[*]")
                        .shufflePartitions(200)
                .joinStrategyConfig(JoinStrategyConfig.builder()
                        .broadcastThresholdBytes(10 * 1024 * 1024) // 10 MB
                        .shufflePartition(200)
                        .preferSortMergeJoin(true)
                        .build())
                        .build();

        CustomerReconciliationEngine engine = new CustomerReconciliationEngine(config);
        engine.initialize();

        try {
            demonstrateJoinStrategyExplanation(engine);
            demonstrateJoinStrategySelection(engine);
            demonstrateReconciliation(engine);
        }finally {
            engine.stop();
        }

        LOGGER.info("Customer Reconciliation Demo finished.");
    }

    private static void demonstrateJoinStrategyExplanation(CustomerReconciliationEngine engine) {
        LOGGER.info("\n" + "-".repeat(50));
        LOGGER.info("DEMO1: Join Strategy Explanation");
        LOGGER.info("-".repeat(50));

        String explanation = engine.explainJoinStrategyForBankData();
        LOGGER.info("\n{}", explanation);
    }

    private static void demonstrateJoinStrategySelection(CustomerReconciliationEngine engine) {
        LOGGER.info("\n" + "-".repeat(50));
        LOGGER.info("DEMO2: Join Strategy Selection");
        LOGGER.info("-".repeat(50));

        LOGGER.info("\n--- Scenario A: Small Customer Dataset (Broadcast eligible) ---");
        Dataset<Row> smallCustomers = engine.generateSampleCustomerMaster(1000);
        Dataset<Row> transactions = engine.generateSampleTransactions(100000, 1000);

        JoinStrategySelector selector = new JoinStrategySelector(
                JoinStrategyConfig.builder()
                        .broadcastThresholdBytes(100 * 1024 * 1024) // 100 MB
                        .build()
        );

        JoinStrategySelector.JoinStrategyRecommendation recA =
                selector.analyzeAndRecommend(smallCustomers,transactions, "customerId");

        LOGGER.info("\nRecommended Join Strategy for Scenario A: {}", recA.getStrategy());
        LOGGER.info("Justification: {}\n", recA.getJustification());


        LOGGER.info("\n--- Scenario B: Large Customer Dataset (Broadcast not eligible) ---");
        Dataset<Row> largeCustomers = engine.generateSampleCustomerMaster(50000);
        Dataset<Row> transactionsLarge = engine.generateSampleTransactions(100000, 50000);
        JoinStrategySelector selectorB = new JoinStrategySelector(
                JoinStrategyConfig.builder()
                        .broadcastThresholdBytes(10 * 1024 * 1024) // 10 MB
                        .build()
        );
        JoinStrategySelector.JoinStrategyRecommendation recB =
                selector.analyzeAndRecommend(largeCustomers,transactionsLarge, "customerId");

        LOGGER.info("\nRecommended Join Strategy for Scenario B: {}", recB.getStrategy());
        LOGGER.info("Justification: {}\n", recB.getJustification());
    }

    private static void demonstrateReconciliation(CustomerReconciliationEngine engine) {
        LOGGER.info("\n" + "-".repeat(50));
        LOGGER.info("DEMO3: Customer Reconciliation");
        LOGGER.info("-".repeat(50));

        int numCustomers = 10000;
        int numTransactions = 100000;

        LOGGER.info("\nGenerating sample datasets: {} customers and {} transactions...", numCustomers, numTransactions);
        Dataset<Row> customers = engine.generateSampleCustomerMaster(numCustomers);
        Dataset<Row> transactions = engine.generateSampleTransactions(numTransactions, numCustomers);

        LOGGER.info("\n Executing Reconsiliation");
        CustomerReconciliationEngine.ReconsiliationResult result =
                engine.reconcile(customers, transactions);

        LOGGER.info("\nReconciliation Summary:");
        LOGGER.info("Processing time: {}ms",result.getProcessingTimeMs());
        LOGGER.info("Join strategy used: {}", result.getJoinRecommendation().getStrategy());

        LOGGER.info("Top 10 customers by transaction volume");
        result.getCustomerSummaries().show(10, false);

        long unmatchedCount = result.getUnmatchedTransactions().count();
        LOGGER.info("Number of unmatched transactions: {}", unmatchedCount);
        result.getUnmatchedTransactions().show(5, false);

        long inactiveCount = result.getInactiveCustomerTransactions().count();
        LOGGER.info("Number of transactions for inactive customers: {}", inactiveCount);
        result.getInactiveCustomerTransactions().show(5, false);

        long discrepencyCount = result.getDiscrepencies().count();
        LOGGER.info("Number of transactions with discrepencies: {}", discrepencyCount);
        result.getDiscrepencies().show(5, false);
    }
}
