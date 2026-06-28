package org.globaltrust.bank.config;

import lombok.Getter;
import lombok.Setter;
import org.globaltrust.bank.resilience.BulkheadConfig;
import org.globaltrust.bank.resilience.CircuitBreakerConfig;
import org.globaltrust.bank.saga.SagaConfig;

import java.io.Serializable;
import java.time.Duration;

@Getter
@Setter
public class DistributedCoordinationConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private CircuitBreakerConfig defaultCbConfig;
    private BulkheadConfig defaultBhConfig;
    private SagaConfig sagaConfig;

    public DistributedCoordinationConfig(){
        this.defaultCbConfig = CircuitBreakerConfig.builder()
                .failureThreshold(5)
                .successThresholdInHalfOpen(3)
                .openStateDuration(Duration.ofSeconds(30))
                .build();

        this.defaultBhConfig = new BulkheadConfig.Builder()
                .maxConcurrentCalls(20)
                .maxWaitTimeMs(5000)
                .build();

        this.sagaConfig = SagaConfig.builder()
                .maxStepRetries(3)
                .maxCompensationRetries(5)
                .retryDelayMs(1000)
                .sagaTimeoutMs(300000)
                .build();
    }

    public static Builder builder(){
        return new Builder();
    }

    private static class Builder{
        private final DistributedCoordinationConfig config = new DistributedCoordinationConfig();
        public Builder circuitBreakerConfig(CircuitBreakerConfig cbConfig){
            config.setDefaultCbConfig(cbConfig);
            return this;
        }
        public Builder bulkheadConfig(BulkheadConfig bhConfig){
            config.setDefaultBhConfig(bhConfig);
            return this;
        }
        public Builder sagaConfig(SagaConfig sgConfig){
            config.setSagaConfig(sgConfig);
            return this;
        }
        public DistributedCoordinationConfig build(){
            return config;
        }
    }
}
