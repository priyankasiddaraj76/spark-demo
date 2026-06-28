package org.globaltrust.bank.fraud;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
public class FraudAnalyticsConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private String appName;
    private String master;
    private int shufflePartition;
    private SkewDetectorConfig skewDetectorConfig;
    private SaltingConfig saltingConfig;
    private AQEConfig aqeConfig;

    private String outputPath;
    private String suspiciousTransactionsPath;

    public FraudAnalyticsConfig() {
        this.appName = "FraudAnalyticsEngine";
        this.master = "local[*]";
        this.shufflePartition = 200;
        this.skewDetectorConfig = new SkewDetectorConfig();
        this.saltingConfig = new SaltingConfig();
        this.aqeConfig = new AQEConfig();
        this.outputPath = "output/fraud_analytics";
        this.suspiciousTransactionsPath = "output/suspicious_transactions";
    }

    public static Builder builder(){
        return new Builder();
    }

    public static class Builder{
        private final FraudAnalyticsConfig config = new FraudAnalyticsConfig();

        public Builder appName(String name){
            config.setAppName(name);
            return this;
        }
        public Builder master(String ms){
            config.setMaster(ms);
            return this;
        }
        public Builder shufflePartition(int pt){
            config.setShufflePartition(pt);
            return this;
        }
        public Builder skewDetectorConfig(SkewDetectorConfig config1){
            config.setSkewDetectorConfig(config1);
            return this;
        }
        public Builder saltingConfig(SaltingConfig config2){
            config.setSaltingConfig(config2);
            return this;
        }
        public Builder aqeConfig(AQEConfig config3){
            config.setAqeConfig(config3);
            return this;
        }
        public Builder outputPath(String path){
            config.setOutputPath(path);
            return this;
        }
        public Builder suspiciousTransactionsPath(String path){
            config.setSuspiciousTransactionsPath(path);
            return this;
        }
        public FraudAnalyticsConfig build(){
            return config;
        }
    }
}
