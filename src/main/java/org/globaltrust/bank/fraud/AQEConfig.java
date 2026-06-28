package org.globaltrust.bank.fraud;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
public class AQEConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private boolean enabled;

    private boolean coalescePartitionsEnabled;
    private String minPartitionSize;
    private int minPartitionNum;
    private String advisoryPartitionSize;

    private boolean localShuffleReaderEnabled;

    private String autoBroadcastJoinThreshold;

    private boolean skewJoinEnabled;
    private double skewedPartitionFactor;
    private String skewedPartitionThreshold;

    public AQEConfig() {
        this.enabled = true;

        this.coalescePartitionsEnabled = true;
        this.minPartitionSize = "1MB";
        this.minPartitionNum = 200;
        this.advisoryPartitionSize = "64MB";

        this.localShuffleReaderEnabled = true;

        this.autoBroadcastJoinThreshold = "10MB";

        this.skewJoinEnabled = true;
        this.skewedPartitionFactor = 5.0;
        this.skewedPartitionThreshold = "256MB";
    }

    public static Builder builder(){
        return new Builder();
    }

    public static class Builder{
        private final AQEConfig config = new AQEConfig();

        public Builder enabled(boolean flag1){
            config.setEnabled(flag1);
            return this;
        }
        public Builder coalescePartitionsEnabled(boolean flag2){
            config.setCoalescePartitionsEnabled(flag2);
            return this;
        }
        public Builder minPartitionSize(String size1){
            config.setMinPartitionSize(size1);
            return this;
        }
        public Builder minPartitionNum(int num){
            config.setMinPartitionNum(num);
            return this;
        }
        public Builder advisoryPartitionSize(String size2){
            config.setAdvisoryPartitionSize(size2);
            return this;
        }
        public Builder localShuffleReaderEnabled(boolean flag3){
            config.setLocalShuffleReaderEnabled(flag3);
            return this;
        }
        public Builder autoBroadcastJoinThreshold(String thresh){
            config.setAutoBroadcastJoinThreshold(thresh);
            return this;
        }
        public Builder skewJoinEnabled(boolean flag4){
            config.setSkewJoinEnabled(flag4);
            return this;
        }
        public Builder skewedPartitionFactor(double factor){
            config.setSkewedPartitionFactor(factor);
            return this;
        }
        public Builder skewedPartitionThreshold(String thresh){
            config.setSkewedPartitionThreshold(thresh);
            return this;
        }
        public AQEConfig build(){
            return config;
        }
    }
}
