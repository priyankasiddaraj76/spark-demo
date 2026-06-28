package org.globaltrust.bank.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Saga Orchestrator Implementation
 *
 * Coordinates distributed transactions across multiple services using the Saga pattern.
 * Omplements orchestration-based saga where a central coordinator manages the workforce.
 *
 * Design Rationale:
 * - Orchestration style: Central coordinator for better visibility and control
 * - Forward recovery: Attempts to complete the saga before compensating
 * - Compensating transactions: Rolls back completed steps in reverse order on failure
 * - Audit trail: Fully logging of saga execution for debugging and compliance
 *
 * Saga execution flow:
 * 1. Execute steps in order
 * 2. On step failure, trigger compensation
 * 3. Compensate completed steps in reverse order
 * 4. Return saga result with full execution history
 */
public class SagaOrchestrator implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(SagaOrchestrator.class);

    private final String saganame;
    private final List<SagaStep<?>> steps;
    private final SagaConfig config;

    public SagaOrchestrator(String saganame, List<SagaStep<?>> steps, SagaConfig config) {
        this.saganame = saganame;
        this.steps = new ArrayList<>(steps);
        this.config = config;
    }

    public static Builder builder(String saganame){
        return new Builder(saganame);
    }

//    Executes saga with the given context
    public SagaResult execute(SagaContext context){
        String sagaId = context.getSagaId();
        LOGGER.info("Starting saga '{}' with ID: {}", saganame, sagaId);

        Instant startTime = Instant.now();
        List<SagaStep<?>> completedSteps = new ArrayList<>();
        SagaResult.SagaStatus status = SagaResult.SagaStatus.IN_PROGRESS;
        String failureReason = null;
        int failedStepIndex = -1;

        try{
//            Execute steps in order
            for(int i=0; i<steps.size(); i++){
                SagaStep<?> step = steps.get(i);
                LOGGER.info("Saga '{}' [{}]: Executing step {} -'{}'",
                        saganame, sagaId, i+1, step.getName());

                try{
                    Object result = executeStepWithRetry(step, context);
                    context.setStepResults(step.getName(), result);
                    completedSteps.add(step);

                    LOGGER.info("Saga '{}' [{}]: Step '{}' completed successfully",
                            saganame, sagaId, step.getName());
                }catch (SagaStepException e){
                    failedStepIndex = i;
                    failureReason = "Step '" + step.getName() + "' failed: " + e.getMessage();
                    LOGGER.error("Saga '{} [{}]: Step '{}' failed - {}", saganame, sagaId, step.getName(), e.getMessage());

//                    Trigger compensation
                    status = SagaResult.SagaStatus.COMPENSATING;
                    boolean compensationSuccess = compensate(context, completedSteps, sagaId);

                    if(compensationSuccess){
                        status = SagaResult.SagaStatus.COMPENSATED;
                        LOGGER.info("Saga '{}' [{}]: Compensation completed successfully",
                                saganame, sagaId);
                    }else {
                        status = SagaResult.SagaStatus.COMPENSATION_FAILED;
                        LOGGER.error("Saga '{}' [{}]: Compensation failed - Manual intervention required",
                                saganame, sagaId);
                    }
                    break;
                }
            }

//            All steps completed successfully
            if(status == SagaResult.SagaStatus.IN_PROGRESS){
                status = SagaResult.SagaStatus.COMPLETED;
                LOGGER.info("Saga '{}' [{}]: All steps completed successfully", saganame, sagaId);
            }
        }catch (Exception e){
            status = SagaResult.SagaStatus.FAILED;
            failureReason = "Unexpected error: " + e.getMessage();
            LOGGER.error("Saga '{}' [{}]: Unexpected error - {}",
                    saganame, sagaId, e.getMessage(), e);
        }

        Instant endTime = Instant.now();
        return new SagaResult(sagaId, saganame, status, failureReason, failedStepIndex,
                buildStepHistory(steps), startTime, endTime);
    }

//    Executes a step with retry logic
    private Object executeStepWithRetry(SagaStep<?> step, SagaContext context) throws SagaStepException{
        int maxRetries = config.getMaxStepRetries();
        int attempt = 0;
        SagaStepException lastException = null;

        while (attempt < maxRetries){
            try{
                return step.execute(context);
            }catch (SagaStepException e){
                lastException = e;
                attempt++;
                if(attempt < maxRetries){
                    long delay = config.getRetryDelayMs() + (long) Math.pow(2, attempt-1);
                    LOGGER.warn("Step '{}' failed (attempt {}/{}, retrying in {}ms",
                            step.getName(), attempt, maxRetries, delay);
                    sleep(delay);
                }
            }
        }

        throw lastException != null ? lastException :
                new SagaStepException("Step failed after " + maxRetries + " attempts");
    }

//    Compensated completed steps in reverse order
    private boolean compensate(SagaContext context, List<SagaStep<?>> completedSteps, String sagaId){
        LOGGER.info("Saga '{} [{}]: Starting compensation for {} completed steps",
                saganame, sagaId, completedSteps.size());

        boolean allCompensated = true;

        for(int i=completedSteps.size()-1; i>=0; i--){
            SagaStep<?> step = completedSteps.get(i);
            LOGGER.info("Saga '{}' [{}]: Compensating step '{}'", saganame, sagaId, step.getName());

            try{
                compensateStepWithRetry(step, context);
                LOGGER.info("Saga '{}' [{}]: Step '{} compensated successfully",
                        saganame, sagaId, step.getName());
            }catch (SagaStepException e){
                allCompensated = false;
                LOGGER.error("Saga '{}' [{}]: Failed to compensate step '{}' - {}",
                        saganame, sagaId, step.getName(), e.getMessage());
            }
        }
        return allCompensated;
    }

//    Compensate a step with retry logic
    private void compensateStepWithRetry(SagaStep<?> step, SagaContext context) throws SagaStepException{
        int maxRetries = config.getMaxCompensationRetries();
        int attempt = 0;
        SagaCompensationException lastException = null;

        while (attempt < maxRetries){
            try{
                step.compensate(context);
                return;
            }catch (SagaCompensationException e){
                lastException = e;
                attempt++;

                if(attempt < maxRetries){
                    long delay = config.getRetryDelayMs() + (long) Math.pow(2, attempt-1);
                    sleep(delay);
                }
            }
        }
        throw lastException != null ? lastException : new SagaCompensationException(
                "Compensation failed after " + maxRetries + "attempts"
        );
    }

    private List<SagaResult.StepHistory> buildStepHistory(List<SagaStep<?>> steps){
        List<SagaResult.StepHistory> history = new ArrayList<>();
        for(SagaStep<?> step: steps){
            history.add(new SagaResult.StepHistory(
                    step.getName(),
                    step.getOrder(),
                    step.getStatus().name(),
                    step.getAttemptCount(),
                    step.getDurationMs(),
                    step.getErrorMessage()
            ));
        }
        return history;
    }

    private void sleep(long millis){
        try {
            Thread.sleep(millis);
        }catch (InterruptedException e){
            Thread.currentThread().interrupt();
        }
    }

    public static class Builder{
        private final String sagaName;
        private final List<SagaStep<?>> steps = new ArrayList<>();
        private SagaConfig config = new SagaConfig();
        private int stepOrder = 0;

        public Builder(String sagaName){
            this.sagaName = sagaName;
        }

        public <T> Builder addStep(String stepName, SagaStep.SagaAction<T> action,
                                   SagaStep.SagaCompensation<T> compensation){
            steps.add(new SagaStep<>(stepName, stepOrder++, action, null));
            return this;
        }

        public Builder withConfig(SagaConfig config){
            this.config = config;
            return this;
        }

        public SagaOrchestrator build(){
            if(steps.isEmpty()){
                throw new IllegalStateException("Saga must have at least one step");
            }
            return new SagaOrchestrator(sagaName, steps, config);
        }
    }
}
