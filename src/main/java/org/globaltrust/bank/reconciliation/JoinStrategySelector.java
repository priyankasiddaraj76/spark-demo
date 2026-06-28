package org.globaltrust.bank.reconciliation;

import lombok.Data;
import lombok.Getter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;

public class JoinStrategySelector implements Serializable {
    private static final long serialVersionUID = 1L;
    private final static Logger LOGGER = LoggerFactory.getLogger(JoinStrategySelector.class);

    private static final long DEFAULT_BROADCAST_THRESHOLD_BYTES = 10L * 1024 * 1024;
    private static final long BROADCAST_MAX_BYTES = 8L * 1024 *1024 *1024 ;
    private static final double HASH_JOIN_SIZE_RATION_THRESHOLD = 0.3;

    private final JoinStrategyConfig config;

    public JoinStrategySelector(){
        this(new JoinStrategyConfig());
    }

    public JoinStrategySelector(JoinStrategyConfig config){
        this.config = config;
    }

    public JoinStrategyRecommendation analyzeAndRecommend(Dataset<Row> leftDataset,
                                                          Dataset<Row> rightDataset, String joinKey){
        LOGGER.info("Analysing datasets for optimal join strategy");

        DatasetStats leftStats = analyzeDataset(leftDataset, "Left(Customer Master)");
        DatasetStats rightStats = analyzeDataset(rightDataset, "Right(Daily Transactions)");

        DatasetStats smaller = leftStats.sizeBytes < rightStats.sizeBytes ? leftStats : rightStats;
        DatasetStats larger = leftStats.sizeBytes >= rightStats.sizeBytes ? leftStats : rightStats;
        boolean leftIsSmaller = leftStats.sizeBytes < rightStats.sizeBytes;

        double sizeRatio = (double) smaller.sizeBytes / (double) larger.sizeBytes;
        long broadcastThreshold = config.getBroadcastThresholdBytes();

        LOGGER.info("Dataset Analysis:");
        LOGGER.info("Left ({}) : {} rows, {} bytes", leftStats.name, leftStats.rowCount, leftStats.sizeBytes);
        LOGGER.info("Right ({}) : {} rows, {} bytes", rightStats.name, rightStats.rowCount, rightStats.sizeBytes);
        LOGGER.info("Size Ratio: {}", sizeRatio);
        LOGGER.info("Broadcast threshold: {}", broadcastThreshold);

        JoinStrategy recommendedStrategy;
        String justification;

        if(smaller.sizeBytes <= broadcastThreshold && smaller.sizeBytes <= BROADCAST_MAX_BYTES){
            recommendedStrategy = JoinStrategy.BROADCAST_HASH_JOIN;
            justification = buildBroadcastJustification(smaller, larger, broadcastThreshold);
        } else if (sizeRatio < HASH_JOIN_SIZE_RATION_THRESHOLD &&
            smaller.sizeBytes < config.getShuffleHashJoinMaxBytes()){
            recommendedStrategy = JoinStrategy.SHUFFLED_HASH_JOIN;
            justification = buidShuffledHashJustification(smaller, larger, sizeRatio);
        }else {
            recommendedStrategy = JoinStrategy.SORT_MERGE_JOIN;
            justification = buildSortMergeJustification(smaller, larger);
        }

        JoinStrategyRecommendation recommendation = new JoinStrategyRecommendation(
                recommendedStrategy, justification, leftStats, rightStats, leftIsSmaller,
                sizeRatio, broadcastThreshold);

        return recommendation;
    }

    private DatasetStats analyzeDataset(Dataset<Row> dataset, String name){
        dataset.cache();
        long rowCount = dataset.count();
        long estimatedSizeBytes = estimateDatasetSize(dataset, rowCount);

        return new DatasetStats(name, rowCount, estimatedSizeBytes);
    }

    private long estimateDatasetSize(Dataset<Row> dataset, long rowCount){
        int numColumns = dataset.schema().fields().length;
        long avgRowSize = numColumns * 50L;

        try {
            Object stats = dataset.queryExecution().optimizedPlan().stats();
            return rowCount * avgRowSize;
        }catch (Exception e){
            return rowCount * avgRowSize;
        }
    }

    private String buildBroadcastJustification(DatasetStats smaller, DatasetStats larger, long threshold){
        StringBuilder sb = new StringBuilder();
        sb.append("BROADCAST HASH JOIN SELECTED");
        sb.append(" - Smaller dataset (").append(smaller.name).append(") is below the broadcast threshold of ")
                .append(threshold).append(" bytes. ");
        sb.append("Size of smaller dataset: ").append(smaller.sizeBytes).append(" bytes. ");
        sb.append("Size of larger dataset: ").append(larger.sizeBytes).append(" bytes. ");
        sb.append("Recommended to broadcast the smaller dataset to all executors.");
        return sb.toString();
    }

    private String buidShuffledHashJustification(DatasetStats smaller, DatasetStats larger, double sizeRatio){
        StringBuilder sb = new StringBuilder();
        sb.append("SHUFFLED HASH JOIN SELECTED");
        sb.append(" - Smaller dataset (").append(smaller.name).append(") is significantly smaller than the larger dataset (").append(larger.name).append("). ");
        sb.append("Size ratio: ").append(String.format("%.2f", sizeRatio)).append(". ");
        sb.append("Recommended to perform a shuffled hash join, building a hash table on the smaller dataset after shuffling.");
        return sb.toString();
    }

    private String buildSortMergeJustification(DatasetStats left, DatasetStats right){
        StringBuilder sb = new StringBuilder();
        sb.append("SORT-MERGE JOIN SELECTED");
        sb.append(" - Neither dataset is small enough for broadcast or significantly smaller for shuffled hash join. ");
        sb.append("Recommended to perform a sort-merge join, sorting both datasets on the join key and merging them.");
        return sb.toString();
    }

    @Getter
    public static class JoinStrategyRecommendation implements Serializable{
        private static final long serialVersionUID = 1L;

        private final JoinStrategy strategy;
        private final String justification;
        private final DatasetStats leftStats;
        private final DatasetStats rightStats;
        private final boolean leftIsSmaller;
        private final double sizeRatio;
        private final long broadcastThreshold;

        public JoinStrategyRecommendation(JoinStrategy strategy, String justification, DatasetStats leftStats,
                                          DatasetStats rightStats, boolean leftIsSmaller, double sizeRatio,
                                          long broadcastThreshold) {
            this.strategy = strategy;
            this.justification = justification;
            this.leftStats = leftStats;
            this.rightStats = rightStats;
            this.leftIsSmaller = leftIsSmaller;
            this.sizeRatio = sizeRatio;
            this.broadcastThreshold = broadcastThreshold;
        }
    }

    @Getter
    public enum JoinStrategy{
        BROADCAST_HASH_JOIN("BroadcastHashJoin", "Small dataset broacast to all executors"),
        SHUFFLED_HASH_JOIN("ShuffledHashJoin", "Hash table built after shuffle"),
        SORT_MERGE_JOIN("SortMergeJoin", "Both datasets sorted and merged");

        private final String sparkName;
        private final String desc;

        JoinStrategy(String sparkName, String desc){
            this.sparkName = sparkName;
            this.desc = desc;
        }
    }

    @Getter
    public static class DatasetStats implements Serializable{
        private static final long serialVersionUID = 1L;

        private final String name;
        private final long rowCount;
        private final long sizeBytes;

        public DatasetStats(String name, long rowCount, long sizeBytes) {
            this.name = name;
            this.rowCount = rowCount;
            this.sizeBytes = sizeBytes;
        }
    }
}
