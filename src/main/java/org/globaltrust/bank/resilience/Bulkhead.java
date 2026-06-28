package org.globaltrust.bank.resilience;

import lombok.Getter;
import lombok.Setter;
import org.glassfish.jersey.message.internal.AcceptableToken;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.xml.Atom;

import java.io.Serializable;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bulkhead Pattern Implementation
 *
 * Isolates service resources to prevent one failing service from exhausting shared capacity across all services.
 *
 * Design Rationale:
 * - Uses semaphore-based resource limiting
 * - Each service gets its own isolated pool of resources
 * - Prevents thread pool exhaustion from cascading to other services
 * - Configurable concurrent request limits per service
 * - Timeout-based request rejection for resource protection
 *
 */
public class Bulkhead implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(Bulkhead.class);

    private final String name;
    private final int maxConcurrentCalls;
    private final long maxWaitTimeMs;

    private transient Semaphore semaphore;

    private final AtomicInteger totalRequests;
    private final AtomicInteger activeRequests;
    private final AtomicInteger successfulRequests;
    private final AtomicInteger rejectedRequests;
    private final AtomicInteger failedRequests;

    public Bulkhead(String name, BulkheadConfig config) {
        this.name = name;
        this.maxConcurrentCalls = config.getMaxConcurrentCalls();
        this.maxWaitTimeMs = config.getMaxWaitTimeMs();
        this.semaphore = new Semaphore(maxConcurrentCalls, true);

        this.totalRequests = new AtomicInteger(0);
        this.activeRequests = new AtomicInteger(0);
        this.successfulRequests = new AtomicInteger(0);
        this.rejectedRequests = new AtomicInteger(0);
        this.failedRequests = new AtomicInteger(0);
    }

    private synchronized void ensureSemaphoreInitialized(){
        if(semaphore == null){
            semaphore = new Semaphore(maxConcurrentCalls, true);
        }
    }

//    Executes an operation within the bulkhead constraints
    public <T> T execute(BulkheadOperation<T> operation) throws BulkheadFullException{
        ensureSemaphoreInitialized();
        totalRequests.incrementAndGet();

        boolean acquired = false;
        try {
            acquired = semaphore.tryAcquire(maxWaitTimeMs, TimeUnit.MILLISECONDS);

            if(!acquired){
                rejectedRequests.incrementAndGet();
                LOGGER.warn("Bulkhead '{}' is full. Active: {}/{}",
                        name, activeRequests.get(), maxConcurrentCalls);
                throw new BulkheadFullException("Bulkhead '" + name + "' is at maximum capacity. " +
                        "Active calls: " + activeRequests.get() + "/" + maxConcurrentCalls);
            }

            activeRequests.incrementAndGet();
            try{
                T result = operation.execute();
                successfulRequests.incrementAndGet();
                return result;
            }catch (Exception e){
                failedRequests.incrementAndGet();
                throw e;
            }
        }catch (Exception e){
            Thread.currentThread().interrupt();
            rejectedRequests.incrementAndGet();
            throw new BulkheadFullException("Interrupted while waiting for bulkhead permit", e);
        }finally {
            if(acquired){
                activeRequests.decrementAndGet();
                semaphore.release();
                LOGGER.debug("Bulkhead '{}' released permit. Active: {}/{}",
                        name, activeRequests.get(), maxConcurrentCalls);
            }
        }
    }

    public BulkheadMetrics getMetrics(){
        ensureSemaphoreInitialized();
        return new BulkheadMetrics(name, maxConcurrentCalls, activeRequests.get(),
                semaphore.availablePermits(), totalRequests.get(), successfulRequests.get(),
                rejectedRequests.get(), failedRequests.get());
    }

    public int getavailablePermits(){
        ensureSemaphoreInitialized();
        return semaphore.availablePermits();
    }

    public int getActiveRequests(){
        return activeRequests.get();
    }

    @Override
    public String toString(){
        return String.format("Bulkhead{name='%s', active=%d/%d, available=%d",
                name, activeRequests.get(), maxConcurrentCalls, getavailablePermits());
    }

    @FunctionalInterface
    public interface BulkheadOperation<T>{
        T execute() throws Exception;
    }

    @Getter
    @Setter
    public static class BulkheadMetrics implements Serializable{
        private static final long serialVersionUID = 1L;

        private final String name;
        private final int maxConcurrentCalls;
        private final int availablePermits;

        private final int totalRequests;
        private final int activeRequests;
        private final int successfulRequests;
        private final int rejectedRequests;
        private final int failedRequests;

        public BulkheadMetrics(String name, int maxConcurrentCalls, int availablePermits, int totalRequests,
                               int activeRequests, int successfulRequests, int rejectedRequests,
                               int failedRequests) {
            this.name = name;
            this.maxConcurrentCalls = maxConcurrentCalls;
            this.availablePermits = availablePermits;
            this.totalRequests = totalRequests;
            this.activeRequests = activeRequests;
            this.successfulRequests = successfulRequests;
            this.rejectedRequests = rejectedRequests;
            this.failedRequests = failedRequests;
        }

        public double getUtilization(){
            return maxConcurrentCalls > 0 ?(double) activeRequests/maxConcurrentCalls*100 : 0;
        }

        public double getRejectionRate(){
            return totalRequests > 0 ? (double) rejectedRequests/totalRequests*100 : 0;
        }

        @Override
        public String toString(){
            return String.format("BulkheadMetrics{name='%s', active=%d/%d, total=%d, rejected=%d, " +
                    "rejectionRate=%.2f%%", name, activeRequests, maxConcurrentCalls, totalRequests,
                    rejectedRequests, getRejectionRate());
        }
    }
}
