package org.globaltrust.bank.resilience;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.time.Duration;

@Getter
@Setter
public class CircuitBreakerConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private int failureThreshold;
    private int successThresholdInHalfOpen;
    private Duration openStateDuration;
    private Duration halfOpenTestInterval;

    public CircuitBreakerConfig() {
        this.failureThreshold = 5;
        this.successThresholdInHalfOpen = 3;
        this.openStateDuration = Duration.ofSeconds(30);
        this.halfOpenTestInterval = Duration.ofSeconds(5);
    }

    public static Builder builder(){
        return new Builder();
    }

    public static class Builder{
        private final CircuitBreakerConfig config = new CircuitBreakerConfig();

        public Builder failureThreshold(int threshold){
            config.setFailureThreshold(threshold);
            return this;
        }
        public Builder successThresholdInHalfOpen(int threshold){
            config.setSuccessThresholdInHalfOpen(threshold);
            return this;
        }
        public Builder openStateDuration(Duration duration){
            config.setOpenStateDuration(duration);
            return this;
        }
        public Builder halfOpenTestInterval(Duration duration){
            config.setHalfOpenTestInterval(duration);
            return this;
        }
        public CircuitBreakerConfig build(){
            return config;
        }
    }

}
