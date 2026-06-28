package org.globaltrust.bank;

import org.globaltrust.bank.model.ActivationRequest;
import org.globaltrust.bank.resilience.*;
import org.globaltrust.bank.saga.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Demo of Distributed service coordination
 *
 * 1. Circuit breaker pattern - Prevents cascading failures
 * 2. Bulkhead pattern - Isolates service resources
 * 3. Saga orchestration - Coordinates distributed workflow
 * 4. Compensating transactions - Reverses partial operations on failure
 */
public class DistributedCoordinationDemo {
    private static final Logger LOGGER = LoggerFactory.getLogger(DistributedCoordinationDemo.class);

    public static void main(String[] args){
        LOGGER.info("=".repeat(70));
        LOGGER.info("Global Trust Bank - Distributed Service Coordination Demo");
        LOGGER.info("=".repeat(70));

//        Circuit Breaker Pattern
        demonstrateCircuitBreaker();

//        Bulkhead Pattern
        demonstrateBulkhead();

//        Saga Orchestration With Compensating Transactions
        demonstrateSagaOrchestration();

//        Combined resilience with Saga
        demonstrateCombinedResilience();
    }

    private static void demonstrateCombinedResilience() {
        LOGGER.info("\n" + "-".repeat(50));
        LOGGER.info("Demo4 - Combined resilience with Customer Activation Saga");
        LOGGER.info("-".repeat(50));

        ResilienceManager resilienceManager = new ResilienceManager(
                CircuitBreakerConfig.builder()
                        .failureThreshold(5)
                        .successThresholdInHalfOpen(2)
                        .build(),
                BulkheadConfig.builder()
                        .maxConcurrentCalls(10)
                        .maxWaitTimeMs(3000)
                        .build()
        );

        CustomerActivationSaga activationSaga = new CustomerActivationSaga(
                resilienceManager,
                SagaConfig.builder()
                        .maxStepRetries(2)
                        .retryDelayMs(100)
                        .build()
        );

        ActivationRequest request = new ActivationRequest(
                "ACT-" + UUID.randomUUID().toString(),
                "CUST-12345",
                "John Doe",
                "john.doe@gmail.com",
                "+1-555-0123",
                "MOBILE",
                Instant.now(),
                "SAVINGS",
                "US"
        );
        LOGGER.info("Processing customer activation for : {}", request.getCustomerName());

        SagaResult result = activationSaga.activate(request);

        LOGGER.info("\nActivation Result:");
        LOGGER.info("Status: {}", result.getStatus());
        LOGGER.info("Duration: {}", result.getDurationMs());
        LOGGER.info("Steps Executed: {}", result.getStepHistory().size());

        LOGGER.info("\nStep History");
        for(SagaResult.StepHistory step : result.getStepHistory()){
            LOGGER.info("{} - {} ({}ms, {} attempts", step.getStepName(), step.getStatus(),
                    step.getDurationMs(), step.getAttempts());
        }

        LOGGER.info("\nService Health:");
        resilienceManager.getServiceHealth().forEach((service, health) -> {
            LOGGER.info(" {}: Circuit={}, Healthy={}",
                    service, health.getCircuitState(), health.isHealthy());
        });

    }

    private static void demonstrateSagaOrchestration() {
        LOGGER.info("-".repeat(50));
        LOGGER.info("Demo3 - Saga Orchestration");
        LOGGER.info("-".repeat(50));

//        Create a simple saga
        SagaOrchestrator saga = SagaOrchestrator.builder("OrderProcessingSaga")
                .withConfig(SagaConfig.builder()
                        .maxStepRetries(2)
                        .maxCompensationRetries(3)
                        .retryDelayMs(100)
                        .build())
//                Step1: Reserve inventory
                .addStep("ReserveInventory",
                        context -> {
                                LOGGER.info(" -> Reserving inventory ...");
                                Thread.sleep(100);
                                String reservationId = "INV-" + UUID.randomUUID().toString().substring(0,8);
                                context.put("inventoryReserved", true);
                                return reservationId;
                        },
                        (context, stepResult) -> {
                            LOGGER.info(" <- COMPENSATING: Releasing inventory reservation: {}", stepResult);
                            context.put("inventoryReserved", false);
                        }
                )

//                Step2: Process payment
                .addStep("ProcessPayment",
                        context -> {
                                LOGGER.info(" -> Processing payment ...");
                                Thread.sleep(100);
                                String paymentId = "PAY-" + UUID.randomUUID().toString().substring(0,8);
                                context.put("paymentProcessed", true);
                                return paymentId;
                        },
                        (context, stepResult) -> {
                            LOGGER.info(" <- COMPENSATING: Refunding payment: {}", stepResult);
                            context.put("paymentProcessed", false);
                        }
                        )

//                Step3: Create Shipment
                .addStep("CreateShipment",
                        context -> {
                            LOGGER.info(" -> Creating shipment ...");
                            Thread.sleep(100);
                            String shipmentId = "SHIP-" + UUID.randomUUID().toString().substring(0,8);
                            return shipmentId;
                        },
                        (context, stepResult) -> {
                            LOGGER.info(" <- COMPENSATING: cancelling shipment: {}", stepResult);
                        }
                        )
                .build();

        LOGGER.info("\n---Executing SUCCESSFUL saga ---");
        SagaContext successContext = new SagaContext(UUID.randomUUID().toString());
        successContext.put("orderId", "ORD-12345");

        SagaResult successResult = saga.execute(successContext);
        LOGGER.info("Saga result: {}", successResult.getStatus());
        LOGGER.info("Duration: {}ms", successResult.getDurationMs());

        LOGGER.info("\n---Executing saga with FAILURE (triggers compensation) ---");

        SagaOrchestrator failingSaga = SagaOrchestrator.builder("FailingOrderSaga")
                .withConfig(SagaConfig.builder().maxStepRetries(1).build())
                .addStep("ReserveInventory",
                        ctx -> {LOGGER.info(" -> Reserving inventory..."); return "INV-001"; },
                        (ctx, r) -> LOGGER.info(" <- COMPENSATING: Releasing inventory")
                )
                .addStep("ProcessPayment",
                        ctx -> {LOGGER.info(" -> Processing Payment..."); return "PAY-001"; },
                        (ctx, r) -> LOGGER.info(" <- COMPENSATING: Refunding payment")
                )
                .addStep("FailingStep",
                        ctx -> {LOGGER.info(" -> This step will FAIL...");
                                    throw new RuntimeException("Simulated Failure!");
                    },
                        (ctx, r) -> LOGGER.info(" <- COMPENSATING: Reversing failed step")
                )
                .build();

        SagaContext failContext = new SagaContext(UUID.randomUUID().toString());
        SagaResult failResult = failingSaga.execute(failContext);

        LOGGER.info("\n Failing Saga Result: {}", failResult.getStatus());
        LOGGER.info("Failure reason: {}", failResult.getFailureReason());
        LOGGER.info("Compensation successful : {}", failResult.isCompensated());

    }

    private static void demonstrateBulkhead() {
        LOGGER.info("-".repeat(50));
        LOGGER.info("Demo2 - Bulkhead Pattern");
        LOGGER.info("-".repeat(50));

        BulkheadConfig config = BulkheadConfig.builder()
                .maxConcurrentCalls(3)
                .maxWaitTimeMs(1000)
                .build();

        Bulkhead bulkhead = new Bulkhead("account-service", config);
        ExecutorService executor = Executors.newFixedThreadPool(10);
        List<Future<?>> futures = new ArrayList<>();

        LOGGER.info("Submitting 10 concurrent requests to bulkhead");

        for(int i=0; i<=10; i++){
            final int requestId = i;
            futures.add(executor.submit(() -> {
                try{
                    String result = bulkhead.execute(() -> {
                        LOGGER.info("Request {} - EXECUTING (active: {})", requestId, bulkhead.getActiveRequests());
                        Thread.sleep(500); //simulate work
                        return "Completed";
                    });
                    LOGGER.info("Request {} - COMPLETED", requestId);
                }catch (BulkheadFullException e){
                    LOGGER.warn("Request {} - REJECTED (bulkhead full)", requestId);
                }catch (Exception e){
                    LOGGER.error("Request {} - ERROR: {}", requestId, e.getMessage());
                }
            }));
        }

//        Wait for all requests
        for(Future<?> future: futures){
            try{
                future.get(10, TimeUnit.MILLISECONDS);
            }catch (Exception e){

            }
        }

        executor.shutdown();

        Bulkhead.BulkheadMetrics metrics = bulkhead.getMetrics();
        LOGGER.info("\nBulkhead Metrics:");
        LOGGER.info("Total requests: {}", metrics.getTotalRequests());
        LOGGER.info("Successful: {}", metrics.getSuccessfulRequests());
        LOGGER.info("Rejected: {}", metrics.getRejectedRequests());
        LOGGER.info("Rejection Rate: {}", metrics.getRejectionRate());
    }

    private static void demonstrateCircuitBreaker() {
        LOGGER.info("-".repeat(50));
        LOGGER.info("Demo1 - Circuit Breaker Pattern");
        LOGGER.info("-".repeat(50));

        CircuitBreakerConfig config = CircuitBreakerConfig.builder()
                .failureThreshold(3)
                .successThresholdInHalfOpen(2)
                .openStateDuration(Duration.ofSeconds(5))
                .build();

        CircuitBreaker  circuitBreaker = new CircuitBreaker("payment-service", config);

        LOGGER.info("Initial state: {}", circuitBreaker.getState());

//        Simulate successful calls
        for(int i=0; i<=3; i++){
            try {
                String result = circuitBreaker.execute(() -> simulateServiceCall(false));
                LOGGER.info("Call {}: SUCCESS - {}", i, result);
            }catch (Exception e){
                LOGGER.warn("Call {}: FAILED - {}", i, e.getMessage());
            }
        }

//        Simulate failures to trigger circuit opening
        LOGGER.info("\nSimulating failures to trigger circuit breaker");
        for(int i=1; i<=4; i++){
            try {
                circuitBreaker.execute(() -> simulateServiceCall(true));
            }catch (CircuitBreakerOpenException e){
                LOGGER.warn("Call {}: REJECTED - Circuit is OPEN", i);
            }catch (Exception e){
                LOGGER.warn("Call {}: FAILED - {}", i, e.getMessage());
            }
            LOGGER.info("Circuit state: {}, Failures: {}",
                    circuitBreaker.getState(), circuitBreaker.getFailureCount());
        }

//        Show metrics
        CircuitBreaker.CircuitBreakerMetrics metrics = circuitBreaker.getMetrics();
        LOGGER.info("\nCircuit Breaker metrics:");
        LOGGER.info("Total requests: {}", metrics.getTotalRequests());
        LOGGER.info("Successes: {}", metrics.getTotalSuccesses());
        LOGGER.info("Failures: {}", metrics.getTotalFailures());
        LOGGER.info("Rejections: {}", metrics.getTotalRejections());
        LOGGER.info("Success Rate: {}", metrics.getSuccessRate());

    }

    private static String simulateServiceCall(boolean shouldFail) throws Exception{
        Thread.sleep(50);
        if(shouldFail){
            throw new RuntimeException("Service Unavailable");
        }
        return "Success";
    }
}
