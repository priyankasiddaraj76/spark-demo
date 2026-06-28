package org.globaltrust.bank.resilience;

import lombok.Getter;
import lombok.Setter;
import lombok.extern.flogger.Flogger;

import java.io.Serializable;

@Getter
@Setter
public class BulkheadConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private int maxConcurrentCalls;
    private long maxWaitTimeMs;

    public BulkheadConfig() {
        this.maxConcurrentCalls = 10;
        this.maxWaitTimeMs = 5000;
    }

    public static Builder builder(){
        return new Builder();
    }

    public static class Builder{
        private final BulkheadConfig config = new BulkheadConfig();

        public Builder maxConcurrentCalls(int max){
            config.setMaxConcurrentCalls(max);
            return this;
        }
        public Builder maxWaitTimeMs(long ms){
            config.setMaxWaitTimeMs(ms);
            return this;
        }
        public BulkheadConfig build(){
            return config;
        }
    }
}
