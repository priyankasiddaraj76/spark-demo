package org.globaltrust.bank.fraud;

import lombok.Getter;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.*;

import static org.apache.hadoop.yarn.webapp.hamlet2.HamletSpec.Scope.col;
import static org.apache.spark.sql.functions.*;

public class SaltingStrategy implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(SaltingStrategy.class);

    private final SaltingConfig config;
    private final SkewDetector skewDetector;

    public SaltingStrategy(){
        this(new SaltingConfig(), new SkewDetector());
    }

    public SaltingStrategy(SaltingConfig config){

        this(config, new SkewDetector());
    }

    public SaltingStrategy(SaltingConfig config, SkewDetector skewDetector) {
        this.config = config;
        this.skewDetector = skewDetector;
    }

    public SaltedDataset applySalting(Dataset<Row> dataset, String keyColumn){
        LOGGER.info("Applying salting stratgy to column {}", keyColumn);

//        Step1: Detect Skewed keys
        SkewDetector.SkewAnalysisResult skewAnalysisResult = skewDetector.detectSkew(dataset,keyColumn);

        if(!skewAnalysisResult.hasSkew()){
            LOGGER.info("No significant skew detected, returning original dataset");
            return new SaltedDataset(dataset, keyColumn, null, 0, false, skewAnalysisResult);
        }

//        Step2: Determine salt bucket count based on severity
        int saltBuckets = calculateSaltBuckets(skewAnalysisResult);
        LOGGER.info("Using {} salt buckets for skew mitigation", saltBuckets);

//        Step3: Get skewed key values
        Set<String> skewedKeys = skewAnalysisResult.getSkewedKeyValues();
        List<String> skewedKeyList = new ArrayList<>(skewedKeys);

//        Step4: Apply salting
        String saltColumn = keyColumn+"_salt";
        String saltedKeyColumn = keyColumn+"_salted";

        Column saltCondition = col(keyColumn).isin(skewedKeyList.toArray());

        Dataset<Row> saltedDataset = dataset
                .withColumn(saltColumn,
                        when(saltCondition,
                                floor(rand().multiply(saltBuckets)).cast(DataTypes.IntegerType))
                                .otherwise(lit(0)))
                .withColumn(saltedKeyColumn,
                        when(saltCondition,
                                concat(col(keyColumn), lit("_"), col(saltColumn)))
                                .otherwise(col(keyColumn)));

        LOGGER.info("Salting applied successfully. Skewed keys: {}", skewedKeys.size());

        return new SaltedDataset(saltedDataset, keyColumn, saltedKeyColumn, saltBuckets,
                true, skewAnalysisResult);
    }

    public Dataset<Row> saltedAggregate(Dataset<Row> dataset, String keyColumn, Map<String, Column> aggregations){
        LOGGER.info("Performing salted aggregation on column: {}", keyColumn);

        SaltedDataset salted = applySalting(dataset, keyColumn);

        if(!salted.isSalted()){
            return performAggregation(dataset, keyColumn, aggregations);
        }

        Dataset<Row> saltedData = salted.getDataset();
        String saltedKeyColumn = salted.getSaltedKeyColumn();

//        Step1: First-level aggregation on salted keys
        List<Column> aggColumns = new ArrayList<>();
        List<String> aggNames = new ArrayList<>();

        for(Map.Entry<String, Column> entry: aggregations.entrySet()){
            aggColumns.add(entry.getValue().as(entry.getKey() + "_partial"));
            aggNames.add(entry.getKey());
        }

        Dataset<Row> partialAgg = saltedData
                .groupBy(col(keyColumn), col(saltedKeyColumn))
                .agg(aggColumns.get(0), aggColumns.subList(1, aggColumns.size()).toArray(new Column[0]));

//        Step2: Second-level Aggregation to combine salted results
        List<Column> finalAggColumns = new ArrayList<>();
        for(String name: aggNames){
            finalAggColumns.add(sum(col(name+"_partial")).as(name));
        }

        Dataset<Row> finalResult = partialAgg
                .groupBy(col(keyColumn))
                .agg(finalAggColumns.get(0),
                        finalAggColumns.subList(1, finalAggColumns.size()).toArray(new Column[0]));

        LOGGER.info("Salted aggregation completed");
        return finalResult;
    }

    public Dataset<Row> saltedJoin(Dataset<Row> leftDataset, Dataset<Row> rightDataset, String joinKey){
        LOGGER.info("Performing salted join on key: {}", joinKey);

        SkewDetector.SkewAnalysisResult skewAnalysisResult = skewDetector.detectSkew(leftDataset, joinKey);
        if(!skewAnalysisResult.hasSkew()){
            return leftDataset.join(rightDataset, joinKey);
        }

        int saltBuckets = calculateSaltBuckets(skewAnalysisResult);
        Set<String> skewedKeys = skewAnalysisResult.getSkewedKeyValues();
        List<String> skewedKeyList = new ArrayList<>(skewedKeys);

        String saltColumn = "join_salt";
        Column saltCondition = col(joinKey).isin(skewedKeyList.toArray());

        Dataset<Row> saltedLeft = leftDataset
                .withColumn(saltColumn,
                        when(saltCondition,
                                floor(rand().multiply(saltBuckets)).cast(DataTypes.IntegerType))
                                .otherwise(lit(0)));

        Dataset<Row> explodedRight = rightDataset
                .withColumn(saltColumn,
                        when(col(joinKey).isin(skewedKeyList.toArray()),
                                explode(array(createSaltArray(saltBuckets))))
                                .otherwise(lit(0)));

        Dataset<Row> result = saltedLeft.join(
                explodedRight,
                saltedLeft.col(joinKey).equalTo(explodedRight.col(joinKey))
                        .and(saltedLeft.col("join_salt").equalTo(explodedRight.col(saltColumn)))
        ).drop(saltedLeft.col(saltColumn))
                .drop(explodedRight.col(saltColumn))
                .drop(explodedRight.col(joinKey));

        LOGGER.info("Salted join completed");
        return result;
    }

    private int calculateSaltBuckets(SkewDetector.SkewAnalysisResult analysis){
        switch (analysis.getSeverity()){
            case CRITICAL: return config.getCriticalSkewBuckets();
            case HIGH: return config.getHighSkewBuckets();
            case MEDIUM: return config.getMediumSkewBuskets();
            case LOW: return config.getLowSkewbuckets();
            default: return 1;
        }
    }

    private Column[] createSaltArray(int buckets){
        Column[] saltValues = new Column[buckets];
        for(int i=0; i<buckets; i++){
            saltValues[i] = lit(i);
        }
        return saltValues;
    }

    private Dataset<Row> performAggregation(Dataset<Row> dataset, String keyColumn,
                                            Map<String, Column> aggregations){
        List<Column> aggColumns = new ArrayList<>();
        for(Map.Entry<String, Column> entry: aggregations.entrySet()){
            aggColumns.add(entry.getValue().as(entry.getKey()));
        }

        return dataset
                .groupBy(col(keyColumn))
                .agg(aggColumns.get(0), aggColumns.subList(1, aggColumns.size()).toArray(new Column[0]));
    }

    @Getter
    public static class SaltedDataset implements Serializable{
        private static final long serialVersionUID = 1L;

        private final Dataset<Row> dataset;
        private final String originalKewColumn;
        private final String saltedKeyColumn;
        private final int saltBuckets;
        private final boolean salted;
        private final SkewDetector.SkewAnalysisResult skewAnalysis;

        public SaltedDataset(Dataset<Row> dataset, String originalKewColumn, String saltedKeyColumn,
                             int saltBuckets, boolean salted, SkewDetector.SkewAnalysisResult skewAnalysis) {
            this.dataset = dataset;
            this.originalKewColumn = originalKewColumn;
            this.saltedKeyColumn = saltedKeyColumn;
            this.saltBuckets = saltBuckets;
            this.salted = salted;
            this.skewAnalysis = skewAnalysis;
        }
    }
}
