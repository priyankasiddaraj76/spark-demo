package org.globaltrust.bank.saga;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
public class SagaConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private int maxStepRetries;
    private int maxCompensationRetries;
    private long retryDelayMs;
    private long sagaTimeoutMs;

    public SagaConfig() {
        this.maxStepRetries = 3;
        this.maxCompensationRetries = 5;
        this.retryDelayMs = 1000;
        this.sagaTimeoutMs = 300000;
    }

    public static Builder builder(){
        return new Builder();
    }

    public static class Builder{
        private final SagaConfig config = new SagaConfig();

        public Builder maxStepRetries(int retries){
            config.setMaxStepRetries(retries);
            return this;
        }
        public Builder maxCompensationRetries(int retries){
            config.setMaxCompensationRetries(retries);
            return this;
        }
        public Builder retryDelayMs(long delay){
            config.setRetryDelayMs(delay);
            return this;
        }
        public Builder sagaTimeoutMs(long timeout){
            config.setSagaTimeoutMs(timeout);
            return this;
        }
        public SagaConfig build(){
            return config;
        }
    }

}
