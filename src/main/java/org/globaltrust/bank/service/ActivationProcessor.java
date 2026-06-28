package org.globaltrust.bank.service;

import org.apache.hadoop.ipc.RetriableException;
import org.globaltrust.bank.config.RetryConfig;
import org.globaltrust.bank.model.ActivationRequest;
import org.globaltrust.bank.model.ActivationResult;
import org.globaltrust.bank.model.ActivationState;
import org.globaltrust.bank.model.ActivationStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.time.Instant;
import java.util.Stack;

import static java.lang.Thread.sleep;

/**
 * Service responsible for processing activation requests with retry logic.
 * Implements configurable retries with exponential backoff strategy.
 */
public class ActivationProcessor implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(ActivationProcessor.class);

    private final RetryConfig retryConfig;

    public ActivationProcessor(RetryConfig retryConfig){
        this.retryConfig = retryConfig;
    }

    public ActivationResult processWithRetry(ActivationRequest request, ActivationState state){
        int attemptNumber = state.getRetryCount();
        Exception lastException = null;

        while (retryConfig.shouldRetry(attemptNumber)){
            try{
                LOGGER.info("Processing activation {} - Attempt {}/{}", request.getActivationId(),
                        attemptNumber+1, retryConfig.getMaxRetries());

//                Update State
                state.setStatus(ActivationStatus.IN_PROGRESS);
                state.setLastAttemptTime(Instant.now());
                state.setRetryCount(attemptNumber+1);

//                Perform the actual activation
                boolean success = performActivation(request);

                if(success){
                    state.setStatus(ActivationStatus.COMPLETED);
                    state.setCompletionTime(Instant.now());
                    LOGGER.info("Activation {} completed successfully on attempt {}", request.getActivationId(),
                            attemptNumber+1);
                    return ActivationResult.success(request.getActivationId(), request.getCustomerId(),
                            attemptNumber+1);
                }
            }catch (RetryableException e){
                lastException = e;
                LOGGER.warn("Retryable error for activation {} on attempt {}: {}", request.getActivationId(),
                        attemptNumber+1, e.getMessage());
                state.setLastErrorMessage(e.getMessage());

//                Apply exponential backoff before retry
                if(retryConfig.shouldRetry(attemptNumber+1)){
                    long delay = retryConfig.calculateDelay(attemptNumber);
                    LOGGER.info("Waiting {}ms before retry", delay);
                    sleep(delay);
                }
            }catch (NonRetryableException e){
//                Non-retryable errors should fail immediately
                LOGGER.error("Non-retryable error for activation {}: {}", request.getActivationId(),
                        e.getMessage());
                state.setStatus(ActivationStatus.FAILED);
                state.setLastErrorMessage(e.getMessage());
                return ActivationResult.failure(request.getActivationId(), request.getCustomerId(),
                        e.getMessage(), attemptNumber+1);
            }
            attemptNumber++;
        }

//        All retries exhausted
        LOGGER.error("Activation {} failed after {} attempts", request.getActivationId(),
                retryConfig.getMaxRetries());
        state.setStatus(ActivationStatus.FAILED);

        String errorMessage = lastException != null ?
                lastException.getMessage() : "Max retries exhausted";
        state.setLastErrorMessage(errorMessage);

        return ActivationResult.failure(request.getActivationId(), request.getCustomerName(),
                errorMessage, attemptNumber);
    }

    private boolean performActivation(ActivationRequest request)
        throws RetryableException, NonRetryableException{
//        Simulate processing time
        sleep(100);

//        Validate request
        validateRequest(request);

//        Simulate occasional transient failures (for demo)
        double random = Math.random();
        if(random < 0.1){
            throw new RetryableException("Service temporarily unavailbale");
        }
        if(random < 0.05){
            throw new RetryableException("Connection timeout");
        }

//        Simulate successful activation
        LOGGER.debug("Activation processed successfully for customer: {}", request.getCustomerId());

        return true;
    }

    private void validateRequest(ActivationRequest request) throws NonRetryableException{
        if(request.getActivationId() == null || request.getActivationId().isEmpty()){
            throw new NonRetryableException("Activation ID is required");
        }
        if(request.getCustomerId() == null || request.getCustomerId().isEmpty()){
            throw new NonRetryableException("Customer ID is required");
        }
        if(request.getEmail() == null|| request.getEmail().isEmpty()){
            throw new NonRetryableException("Valid Email is required");
        }
    }

    private void sleep(long millis){
        try{
            Thread.sleep(millis);
        }catch (InterruptedException e){
            Thread.currentThread().interrupt();
        }
    }

    public static class RetryableException extends Exception{
        public RetryableException(String message){
            super(message);
        }
        public RetryableException(String message, Throwable cause){
            super(message, cause);
        }
    }

    public static class NonRetryableException extends Exception{
        public NonRetryableException(String message){
            super(message);
        }
        public NonRetryableException(String message, Throwable cause){
            super(message, cause);
        }
    }
}
