package org.globaltrust.bank.config;

import lombok.Getter;
import lombok.Setter;

/**
 * Configuration for the retry framework.
 * Supports configurable retries with exponential backoff strategy
 */
@Getter
@Setter
public class RetryConfig {
    private static final long serialVersionUID = 1L;

    private int maxRetries;
    private long initialDeloyMs;
    private double backoffMultiplier;
    private long maxDelayMs;
    private boolean jitterEnabled;

//    Default constructor with sensible defaults
    public RetryConfig() {
        this.maxRetries = 3;
        this.initialDeloyMs = 1000; //1 second
        this.backoffMultiplier = 2.0; //Double the delay with each retry
        this.maxDelayMs = 30000; //Max 30 secs
        this.jitterEnabled = true;
    }

//    Builder pattern for fluent config
    public static Builder builder(){
        return new Builder();
    }

    /**
     * Calculates the delay for a specific retry attempt using exponential backoff
     */
    public long calculateDelay(int attemptNumber){
        long delay = (long) (initialDeloyMs * Math.pow(backoffMultiplier, attemptNumber));
        delay = Math.min(delay, maxDelayMs);

        if(jitterEnabled){
//            Add upto 20% jitter to prevent thundering herd
            double jitter = 1.0 + (Math.random() * 0.2);
            delay = (long) (delay * jitter);
        }
        return delay;
    }

//    Checks if more retries are allowed
    public boolean shouldRetry(int currentAttempt){
        return currentAttempt < maxRetries;
    }

    public static class Builder{
        private final RetryConfig config;

        public Builder(){
            this.config = new RetryConfig();
        }

        public Builder maxRetries(int maxRetries){
            config.setMaxRetries(maxRetries);
            return this;
        }

        public Builder initialDelayMs(long initialDelayMs){
            config.setInitialDeloyMs(initialDelayMs);
            return this;
        }

        public Builder backoffMultiplier(double backoffMultiplier){
            config.setBackoffMultiplier(backoffMultiplier);
            return this;
        }

        public Builder maxDelayMs(long maxDelayMs){
            config.setMaxDelayMs(maxDelayMs);
            return this;
        }

        public Builder jitterEnabled(boolean jitterEnabled){
            config.setJitterEnabled(jitterEnabled);
            return this;
        }

        public RetryConfig build(){
            return config;
        }
    }

    @Override
    public String toString() {
        return "RetryConfig{" +
                "maxRetries=" + maxRetries +
                ", initialDeloyMs=" + initialDeloyMs +
                ", backoffMultiplier=" + backoffMultiplier +
                ", maxDelayMs=" + maxDelayMs +
                ", jitterEnabled=" + jitterEnabled +
                '}';
    }
}
