package org.globaltrust.bank.fraud;

import lombok.Getter;
import lombok.Setter;
import org.globaltrust.bank.resilience.CircuitBreakerConfig;

import java.io.Serializable;
import java.time.Duration;

@Getter
@Setter
public class SkewDetectorConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private double skewMultiplier; //Keys with freq > (avg * multiplier) are skewed
    private double percentileThreshold; //Percentile for outlier detection
    private int minSampleSize;

    public SkewDetectorConfig() {
        this.skewMultiplier = 10.0;
        this.percentileThreshold = 0.95;
        this.minSampleSize = 1000;
    }

    public static Builder builder(){
        return new Builder();
    }

    public static class Builder{
        private final SkewDetectorConfig config = new SkewDetectorConfig();

        public SkewDetectorConfig.Builder skewMultiplier(double multipler){
            config.setSkewMultiplier(multipler);
            return this;
        }
        public SkewDetectorConfig.Builder percentileThreshold(double threshold){
            config.setPercentileThreshold(threshold);
            return this;
        }
        public SkewDetectorConfig.Builder minSampleSize(int size){
            config.setMinSampleSize(size);
            return this;
        }
        public SkewDetectorConfig build(){
            return config;
        }
    }
}
