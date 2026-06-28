package org.globaltrust.bank.resilience;

import lombok.Getter;
import lombok.Setter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.xml.Atom;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Circuit Breaker Pattern Implementation
 *
 * Prevents cascading failures when a downstream service becomes unavailable.
 *
 * States:
 * - CLOSED: Normal operation, requests pass through
 * - OPEN: Service is failing, requests are rejected immediately
 * - HALF_OPEN: Testing if service has recovered
 *
 * Design Rationale:
 * - Thread-safe using atomic operations
 * - Configurable thresholds and timeouts
 * - Automatic recovery testing via half-open state
 * - Metrics tracking for monitoring and alerting
 */
@Getter
@Setter
public class CircuitBreaker implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(CircuitBreaker.class);

    public enum State{
        CLOSED, OPEN, HALF_OPEN
    }

    private final String name;
    private final int failureThreshold;
    private final int successThresholdInHalfOpen;
    private final Duration openStateDuration;
    private final Duration halfOpenTestInterval;

    private final AtomicReference<State> state;
    private final AtomicInteger failureCount;
    private final AtomicInteger successCountInHalfOpen;
    private final AtomicReference<Instant> lastStateChange;
    private final AtomicReference<Instant> lastFailureTime;

    private final AtomicInteger totalRequests;
    private final AtomicInteger totalSuccesses;
    private final AtomicInteger totalFailures;
    private final AtomicInteger totalRejections;

    public CircuitBreaker(String name, CircuitBreakerConfig config) {
        this.name = name;
        this.failureThreshold = config.getFailureThreshold();
        this.successThresholdInHalfOpen = config.getSuccessThresholdInHalfOpen();
        this.openStateDuration = config.getOpenStateDuration();
        this.halfOpenTestInterval = config.getHalfOpenTestInterval();
        this.state = new AtomicReference<>(State.CLOSED);
        this.failureCount = new AtomicInteger(0);
        this.successCountInHalfOpen = new AtomicInteger(0);
        this.lastStateChange = new AtomicReference<>(Instant.now());
        this.lastFailureTime = new AtomicReference<>(null);
        this.totalRequests = new AtomicInteger(0);
        this.totalSuccesses = new AtomicInteger(0);
        this.totalFailures = new AtomicInteger(0);
        this.totalRejections = new AtomicInteger(0);
    }

//    Executes an operation through the circuit breaker
    public <T> T execute(CircuitBreakerOperation<T> operation) throws CircuitBreakerOpenException, Exception {
        totalRequests.incrementAndGet();

        if(!allowRequest()){
            totalRejections.incrementAndGet();
            LOGGER.warn("Circuit Breaker '{}' is OPEN, rejecting request", name);
            throw new CircuitBreakerOpenException(
                    "Circuit Breaker '" + name + "' is open. Service temporarily unavailable");
        }

        try {
            T result = operation.execute();
            onSuccess();
            return result;
        }catch (Exception e){
            onFailure(e);
            throw e;
        }
    }

//    Determine if a request should be allowed through
    private boolean allowRequest(){
        State currentState = state.get();

        switch (currentState){
            case CLOSED: return true;
            case OPEN:
//                Check if enough time has passed to try half-open
                if(shouldTransitionToHalfOpen()){
                    transitionTo(State.HALF_OPEN);
                    return true;
                }
                return false;
            case HALF_OPEN: return true;
            default: return false;
        }
    }

//    Handles successful operation execution
    private void onSuccess(){
        totalSuccesses.incrementAndGet();
        State currentState = state.get();

        if(currentState == State.HALF_OPEN){
            int successCount = successCountInHalfOpen.incrementAndGet();
            LOGGER.debug("Circuit Breaker '{}' half-open success {}/{}",
                    name, successCount, successCountInHalfOpen);

            if(successCount >= successThresholdInHalfOpen){
                transitionTo(State.CLOSED);
                LOGGER.info("Circuit Breaker '{}' transitioned to CLOSED after successful recovery", name);
            }
        } else if (currentState == State.CLOSED) {
//            Reset failure count on success in closed state
            failureCount.set(0);
        }
    }

//    Handles failed operation execution
    private void onFailure(Exception e){
        totalFailures.incrementAndGet();
        lastFailureTime.set(Instant.now());
        State currentState = state.get();

        if(currentState == State.HALF_OPEN){
            transitionTo(State.OPEN);
            LOGGER.warn("Circuit Breaker '{}' reopened after failure in half-open state: {}",
                    name, e.getMessage());
        } else if(currentState == State.CLOSED){
            int failures = failureCount.incrementAndGet();
            LOGGER.debug("Circuit Breaker '{}' failure count: {}/{}", name, failures, failureThreshold);

            if(failures > failureThreshold){
                transitionTo(State.OPEN);
                LOGGER.warn("Circuit Breaker '{}' opened after {} failures", name, failures);
            }
        }
    }

    private void transitionTo(State newState){
        State previousState = state.getAndSet(newState);
        if(previousState != newState){
            lastStateChange.set(Instant.now());

//            Reset counters on state change
            if(newState == State.CLOSED){
                failureCount.set(0);
                successCountInHalfOpen.set(0);
            } else if (newState == State.HALF_OPEN) {
                successCountInHalfOpen.set(0);
            }
            LOGGER.info("Circuit Breaker '{}' state changed: {} -> {}", name, previousState, newState);
        }
    }

    private boolean shouldTransitionToHalfOpen(){
        Instant lastChange = lastStateChange.get();
        return Duration.between(lastChange, Instant.now()).compareTo(openStateDuration) >= 0;
    }

    public void reset(){
        transitionTo(State.CLOSED);
        failureCount.set(0);
        successCountInHalfOpen.set(0);
        LOGGER.info("Circuit Breaker '{}' manually reset to CLOSED", name);
    }

    public void forceOpen(){
        transitionTo(State.OPEN);
        LOGGER.info("Circuit Breaker '{}' manually forced to OPEN", name);
    }

    public CircuitBreakerMetrics getMetrics(){
        return new CircuitBreakerMetrics(name, state.get(), totalRequests.get(), totalSuccesses.get(),
                totalFailures.get(), totalRejections.get(), failureCount.get(), lastFailureTime.get(), lastStateChange.get());

    }

    @Override
    public String toString(){
        return String.format("CircuitBreaker{name='%s', state=%s, failures=%d/%d}",
                name, state.get(), failureCount.get(), failureThreshold);
    }

//    Functional interface for operations executed through the circuit breaker
    @FunctionalInterface
    public interface CircuitBreakerOperation<T>{
        T execute() throws Exception;
    }

    @Getter
    @Setter
    public static class CircuitBreakerMetrics implements Serializable{
        private static final long serialVersionUID = 1L;

        private final String name;
        private final State state;
        private final int totalRequests;
        private final int totalSuccesses;
        private final int totalFailures;
        private final int totalRejections;
        private final int currentFailureCount;
        private final Instant lastFailureTime;
        private final Instant lastStateChange;

        public CircuitBreakerMetrics(String name, State state, int totalRequests, int totalSuccesses,
                                     int totalFailures, int totalRejections, int currentFailureCount,
                                     Instant lastFailureTime, Instant lastStateChange) {
            this.name = name;
            this.state = state;
            this.totalRequests = totalRequests;
            this.totalSuccesses = totalSuccesses;
            this.totalFailures = totalFailures;
            this.totalRejections = totalRejections;
            this.currentFailureCount = currentFailureCount;
            this.lastFailureTime = lastFailureTime;
            this.lastStateChange = lastStateChange;
        }

        public double getSuccessRate(){
            return totalRequests > 0 ? (double) totalSuccesses/totalRequests*100 : 0;
        }

        @Override
        public String toString() {
            return String.format(
                    "CircuitBreakerMetrics{name='%s', state=%s, requests=%d, successes=%d" +
                            "failures=%d, rejections=%d, successRate=%.2f%%",
                    name, state, totalRequests, totalSuccesses, totalFailures,
                    totalRejections, getSuccessRate());
        }
    }

}
