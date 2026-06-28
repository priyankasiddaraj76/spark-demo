package org.globaltrust.bank.config;

import lombok.Getter;
import lombok.Setter;

//Central configuration for the Customer Activation Processing Engine
@Getter
@Setter
public class ActivationEngineConfig {
    private static final long serialVersionUID = 1L;

//    Spark configuration
    private String appName = "CustomerActivationEngine";
    private String master = "local[*]";
    private int shufflePartitions = 200;

//    Retry configuration
    private RetryConfig retryConfig;

//    DLQ configuration
    private String dlqOutputPath = "output/dead_letter_queue";
    private boolean persistDlqToStorage = true;

//    Idempotency configuration
    private String stateStorePath = "output/activation_state";
    private long stateExpirationHours = 24;

//    Processing configuration
    private int parallelism = 4;
    private boolean enableMetrics = true;

//    Output Paths
    private String processedOutputPath = "output/processed_activations";
    private String duplicatesOutputPath = "output/duplicate_activations";

//    Distributed Coordination Config
    private DistributedCoordinationConfig distributedCoordinationConfig;

    public ActivationEngineConfig(){

        this.retryConfig = new RetryConfig();
        this.distributedCoordinationConfig = new DistributedCoordinationConfig();
    }

    public static Builder builder(){
        return new Builder();
    }

    public static class Builder{
        private final ActivationEngineConfig config;

        public Builder(){
            this.config = new ActivationEngineConfig();
        }

        public Builder appname(String name){
            config.setAppName(name);
            return this;
        }

        public Builder master(String master){
            config.setMaster(master);
            return this;
        }

        public Builder shufflePartitions(int shufflePartitions){
            config.setShufflePartitions(shufflePartitions);
            return this;
        }

        public Builder retryConfig(RetryConfig config1){
            config.setRetryConfig(config1);
            return this;
        }

        public Builder dlqOutputPath(String path){
            config.setDlqOutputPath(path);
            return this;
        }

        public Builder stateStorePath(String path){
            config.setStateStorePath(path);
            return this;
        }

        public Builder processedOutputPath(String path){
            config.setProcessedOutputPath(path);
            return this;
        }

        public Builder duplicatesOutputPath(String path){
            config.setDuplicatesOutputPath(path);
            return this;
        }

        public Builder distributedCoordinationConfig(DistributedCoordinationConfig dsConfig){
            config.setDistributedCoordinationConfig(dsConfig);
            return this;
        }

        public ActivationEngineConfig build(){
            return config;
        }
    }
}
