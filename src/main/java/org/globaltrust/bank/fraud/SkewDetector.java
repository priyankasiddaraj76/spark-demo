package org.globaltrust.bank.fraud;

import lombok.Getter;
import lombok.Setter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.xml.crypto.Data;
import java.io.Serializable;
import java.util.*;

import static org.apache.spark.sql.functions.*;

/**
 * Programatically identifies skewed keys in transaction datasets
 *
 * Skew Detection Methods:
 * 1. Frequency Analysis Identifies kkeys with counts exceeding threshold
 * 2. Percentile analysis: Identifies outliers based on distribution
 * 3. Coefficient of Variation: Measures overall distribution skewness
 */
public class SkewDetector implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(SkewDetector.class);

    private final SkewDetectorConfig config;

    public SkewDetector(){
        this(new SkewDetectorConfig());
    }

    public SkewDetector(SkewDetectorConfig config1){
        this.config = config1;
    }

//    Detects skewed keys in a dataset based on a specified column
    public SkewAnalysisResult detectSkew(Dataset<Row> dataset, String keyColumn){
        LOGGER.info("Analysing skew for column: {}", keyColumn);

//        Step1: Calculate key frequencies
        Dataset<Row> keyFrequencies = dataset
                .groupBy(col(keyColumn))
                .agg(count("*").as("frequency"))
                .orderBy(desc("frequency"));

        keyFrequencies.cache();

        long totalRecords = dataset.count();
        long uniqueKeys = keyFrequencies.count();
        double avgFrequency = (double) totalRecords/uniqueKeys;

        LOGGER.info("Total Records: {}, UJnique Keys: {}, Average frequency: {:.2f}",
                totalRecords, uniqueKeys, avgFrequency);

//        Step2: Calculate Statistics
        Row stats = keyFrequencies
                .agg(
                        min("frequency").as("min_freq"),
                        max("frequency").as("max_freq"),
                        avg("frequency").as("avg_freq"),
                        stddev("frequency").as("stddev_freq")
                )
                .first();

        long minFreq = stats.getLong(0);
        long maxFreq = stats.getLong(1);
        double avgFreq = stats.getDouble(2);
        double stddevFreq = stats.isNullAt(3) ? 0 : stats.getDouble(3);

        double coefficientOfVariation = avgFreq > 0 ? (stddevFreq/avgFreq)*100 : 0;

//        Step3: Identofying skewed keys using multiple methods
        List<SkewedKey> skewedKeys = new ArrayList<>();

//        Method1: Frequency threshold
        double frequencyThreshold = avgFreq * config.getSkewMultiplier();
        Dataset<Row> frequencySkewedKeys = keyFrequencies
                .filter(col("frequency").gt(frequencyThreshold));

//        Method2: Percentile-based detection
        double percentileThreshold = calculatePercentile(keyFrequencies, "frequency",
                config.getPercentileThreshold());

        Dataset<Row> percentileSkewedKeys = keyFrequencies
                .filter(col("frequency").gt(percentileThreshold));

        List<Row> skewedRows = frequencySkewedKeys.collectAsList();
        for(Row row: skewedRows){
            String key = row.get(0).toString();
            long frequency = row.getLong(1);
            double skewRation = frequency/avgFreq;
            double percentageOfTotal = (double) frequency/totalRecords*100;

            skewedKeys.add(new SkewedKey(key, frequency, skewRation, percentageOfTotal));
        }

        skewedKeys.sort((a,b) -> Long.compare(b.getFrequency(), a.getFrequency()));

//        Step4: Calculate skew severity
        SkewSeverity severity = calculateSkewSeverity(coefficientOfVariation, maxFreq, avgFreq,
                skewedKeys.size());

        keyFrequencies.unpersist();

        SkewAnalysisResult result = new SkewAnalysisResult(keyColumn, totalRecords, uniqueKeys,
                minFreq, maxFreq, avgFreq, stddevFreq, coefficientOfVariation, frequencyThreshold,
                percentileThreshold, skewedKeys, severity);

        logSkewAnalysis(result);
        return result;
    }

    public Map<String, SkewAnalysisResult> detectSkewMultipleColumns(Dataset<Row> dataset,
                                                                     List<String> columns){
        Map<String, SkewAnalysisResult> results = new LinkedHashMap<>();
        for(String column: columns){
            results.put(column, detectSkew(dataset, column));
        }
        return results;
    }

    private double calculatePercentile(Dataset<Row> dataset, String column, double percentile){
        double[] percentiles = dataset
                .stat()
                .approxQuantile(column, new double[]{percentile}, 0.01);
        return percentiles.length > 0 ? percentiles[0] : 0;
    }

    private SkewSeverity calculateSkewSeverity(double cv, long maxFreq, double avgFreq, int skewedKeyCount){
        double maxSkewRation = maxFreq/avgFreq;

        if(maxSkewRation > 100 || cv >500 || skewedKeyCount >10){
            return SkewSeverity.CRITICAL;
        } else if (maxSkewRation > 50 || cv >200 || skewedKeyCount >5) {
            return SkewSeverity.HIGH;
        } else if (maxSkewRation > 10 || cv >100 || skewedKeyCount >2) {
            return SkewSeverity.MEDIUM;
        } else if (maxSkewRation > 5 || cv >50 ) {
            return SkewSeverity.LOW;
        }
        return SkewSeverity.NONE;
    }

    private void logSkewAnalysis(SkewAnalysisResult result){
        LOGGER.info("=== Skew Analysis Results for {}", result.getKeyColumn());
        LOGGER.info("Total Records: {}", result.getTotalRecords());
        LOGGER.info("Unique keys: {}", result.getUniqueKeys());
        LOGGER.info("Frequency range: {} - {}", result.getMinFrequency(), result.getMaxFrequency());
        LOGGER.info("Avg freqeuncy: {:.2f}", result.getAvgFrequency());
        LOGGER.info("Std deviation: {:.2f}", result.getStdDeviation());
        LOGGER.info("Coefficient of Variation: {:.2f}%", result.getCoefficientOfVariation());
        LOGGER.info("Skew severity: {}", result.getSeverity());
        LOGGER.info("Skewed keys found: {}", result.getSkewedKeys().size());

        if(!result.getSkewedKeys().isEmpty()){
            LOGGER.info("Top Skewed Keys:");
            int count = 0;
            for(SkewedKey key : result.getSkewedKeys()){
                if(count++ >=5) break;
                LOGGER.info(" {} - Frequency: {}, Skew ratio: {:.2f}x, % of Total: {:.2f}%",
                        key.getKey(), key.getFrequency(), key.getSkewRatio(), key.getPercentageOfTotal());
            }
        }

    }

    @Getter
    public enum SkewSeverity{
        NONE("No significant skew detected"),
        LOW("Minor skew, may not require intervnention"),
        MEDIUM("Moderate skew, consider optimization"),
        HIGH("Significant skew, optimization recommended"),
        CRITICAL("Severe skew, immediate optimization required");

        private final String desc;
        SkewSeverity(String  desc){
            this.desc = desc;
        }

    }

    @Getter
    @Setter
    public static class SkewedKey implements Serializable{
        private static final long serialVersionUID = 1L;

        private final String key;
        private final long frequency;
        private final double skewRatio;
        private final double percentageOfTotal;

        public SkewedKey(String key, long frequency, double skewRatio, double percentageOfTotal) {
            this.key = key;
            this.frequency = frequency;
            this.skewRatio = skewRatio;
            this.percentageOfTotal = percentageOfTotal;
        }
        @Override
        public String toString(){
            return String.format("SkewedKey{key='%s', freq=%d, ratio=%.2fx, pct=%.2f%%",
                    key, frequency, skewRatio, percentageOfTotal);
        }
    }

    @Getter
    @Setter
    public static class SkewAnalysisResult implements Serializable{
        private static final long serialVersionUID = 1L;

        private final String keyColumn;
        private final long totalRecords;
        private final long uniqueKeys;
        private final long minFrequency;
        private final long maxFrequency;
        private final double avgFrequency;
        private final double stdDeviation;
        private final double coefficientOfVariation;
        private final double frequencyThreshold;
        private final double percentileThreshold;
        private final List<SkewedKey> skewedKeys;
        private final SkewSeverity severity;

        public SkewAnalysisResult(String keyColumn, long totalRecords, long uniqueKeys, long minFrequency,
                                  long maxFrequency, double avgFrequency, double stdDeviation,
                                  double coefficientOfVariation, double frequencyThreshold,
                                  double percentileThreshold, List<SkewedKey> skewedKeys, SkewSeverity severity) {
            this.keyColumn = keyColumn;
            this.totalRecords = totalRecords;
            this.uniqueKeys = uniqueKeys;
            this.minFrequency = minFrequency;
            this.maxFrequency = maxFrequency;
            this.avgFrequency = avgFrequency;
            this.stdDeviation = stdDeviation;
            this.coefficientOfVariation = coefficientOfVariation;
            this.frequencyThreshold = frequencyThreshold;
            this.percentileThreshold = percentileThreshold;
            this.skewedKeys = skewedKeys;
            this.severity = severity;
        }

        public boolean hasSkew(){
            return !skewedKeys.isEmpty() && severity!=SkewSeverity.NONE;
        }

        public Set<String> getSkewedKeyValues(){
            Set<String> keys = new HashSet<>();
            for(SkewedKey sk: skewedKeys){
                keys.add(sk.getKey());
            }
            return keys;
        }
    }
}
