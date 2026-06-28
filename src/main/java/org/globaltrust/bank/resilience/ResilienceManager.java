package org.globaltrust.bank.resilience;

import lombok.Getter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Centralised management of resilience patterns (Circuit breaker + Bulkhead).
 * Provides a unified interface for applying resilience patterns to service calls.
 *
 * Design Rationale:
 * - Single point of configuration for all resilience patterns
 * - Combines multiple patterns for defence in depth
 * - Service-specific config support
 * - Centralized metrics collection
 */
public class ResilienceManager  implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(ResilienceManager.class);

    private final Map<String, CircuitBreaker> circuitBreakers;
    private final Map<String, Bulkhead> bulkHeads;
    private final CircuitBreakerConfig defaultCircuitBreakerConfig;
    private final BulkheadConfig defaultBulkheadConfig;

    public ResilienceManager(){
        this(new CircuitBreakerConfig(), new BulkheadConfig());
    }

    public ResilienceManager(CircuitBreakerConfig defaultCircuitBreakerConfig, BulkheadConfig defaultBulkheadConfig) {
        this.circuitBreakers = new ConcurrentHashMap<>();
        this.bulkHeads = new ConcurrentHashMap<>();
        this.defaultCircuitBreakerConfig = defaultCircuitBreakerConfig;
        this.defaultBulkheadConfig = defaultBulkheadConfig;
    }

    public void registerService(String serviceName){
        registerService(serviceName, defaultCircuitBreakerConfig, defaultBulkheadConfig);
    }

    public void registerService(String serviceName, CircuitBreakerConfig cbConfig, BulkheadConfig bkConfig){
        circuitBreakers.computeIfAbsent(serviceName,
                name -> new CircuitBreaker(name + "-cb", cbConfig));
        bulkHeads.computeIfAbsent(serviceName,
                name -> new Bulkhead(name + "-bh", bkConfig));
        LOGGER.info("Registered service '{}' with resulience patterns", serviceName);
    }

    /**
     * Executes an operation with combined resilience patterns.
     * Order: Bulkhead (limit concurrency) -> Circuit breaker (prevent cascade)
     */
    public <T> T execute(String serviName, ResilientOperation<T> operation)
        throws CircuitBreakerOpenException, BulkheadFullException{

        if(!circuitBreakers.containsKey(serviName)){
            registerService(serviName);
        }

        Bulkhead bulkhead = bulkHeads.get(serviName);
        CircuitBreaker circuitBreaker = circuitBreakers.get(serviName);

        return bulkhead.execute(() -> {
            return circuitBreaker.execute(() -> {
                return operation.execute();
            });
        });
    }

    public <T> T executeWithFallback(String serviceName, ResilientOperation<T> operation,
                                     FallbackOperation<T> fallback){
        try{
            return execute(serviceName, operation);
        }catch (CircuitBreakerOpenException | BulkheadFullException e){
            LOGGER.warn("Service '{}' unavailable, using fallback: {}", serviceName, e.getMessage());
            try {
                return fallback.execute(e);
            }catch (Exception fallbackException){
                throw new RuntimeException("Fallback failed for service: " + serviceName, fallbackException);
            }
        }
    }

    public CircuitBreaker getCircuitBreaker(String serviceName){
        return circuitBreakers.get(serviceName);
    }

    public Bulkhead getBulkhead(String name){
        return bulkHeads.get(name);
    }

    public void resetService(String name){
        CircuitBreaker cb = circuitBreakers.get(name);
        if(cb != null){
            cb.reset();
        }
        LOGGER.info("Reset resilience patterns for service '{}'", name);
    }

    public Map<String, ServiceHealth> getServiceHealth(){
        Map<String, ServiceHealth> health = new ConcurrentHashMap<>();

        for(String name: circuitBreakers.keySet()){
            CircuitBreaker cb = circuitBreakers.get(name);
            Bulkhead bh = bulkHeads.get(name);

            health.put(name, new ServiceHealth(
                    name,
                    cb.getState(),
                    cb.getMetrics(),
                    bh.getMetrics()
            ));
        }
        return health;
    }

    @FunctionalInterface
    public interface ResilientOperation<T>{
        T execute() throws Exception;
    }

    @FunctionalInterface
    public interface FallbackOperation<T>{
        T execute(Exception originalException) throws  Exception;
    }

    @Getter
    public static class ServiceHealth implements Serializable{
        private static final long serialVersionUID = 1L;

        private final String serviceName;
        protected final AtomicReference<CircuitBreaker.State> circuitState;
        private final CircuitBreaker.CircuitBreakerMetrics circuitBreakerMetrics;
        private final Bulkhead.BulkheadMetrics bulkheadMetrics;

        public ServiceHealth(String serviceName, AtomicReference<CircuitBreaker.State> circuitState,
                             CircuitBreaker.CircuitBreakerMetrics circuitBreakerMetrics,
                             Bulkhead.BulkheadMetrics bulkheadMetrics) {
            this.serviceName = serviceName;
            this.circuitState = circuitState;
            this.circuitBreakerMetrics = circuitBreakerMetrics;
            this.bulkheadMetrics = bulkheadMetrics;
        }

        public boolean isHealthy(){
            return circuitState==new AtomicReference<>(CircuitBreaker.State.CLOSED);
        }

        @Override
        public String toString(){
            return String.format("ServiceHealth{service='%s', healthy=%s, circuit=%s, bulkhead=%s}",
                    serviceName, isHealthy(), circuitState, bulkheadMetrics);
        }
    }
}
