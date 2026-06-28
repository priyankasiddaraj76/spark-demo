package org.globaltrust.bank.saga;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.time.Instant;

/**
 * Represents a single step in a saga workflow.
 * Each step has an action (forward operation) and a compensation (rollback operation).
 *
 * Design Rationale:
 * - Encapsulates both forward and backward operations
 * - Tracks execution state and timing
 * - Supports retry config per step
 * - Maintains audit trail for debugging
 */

@Getter
@Setter
public class SagaStep<T> implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String name;
    private final int order;
    private final SagaAction<T> action;
    private final SagaCompensation<T> compensation;

    private StepStatus status;
    private T result;
    private String errorMessage;
    private Instant startTime;
    private Instant endTime;
    private int attemptCount;

    public SagaStep(String name, int order, SagaAction<T> action, SagaCompensation<T> compensation){
        this.name = name;
        this.order = order;
        this.action = action;
        this.compensation = compensation;
        this.status = StepStatus.PENDING;
        this.attemptCount = 0;
    }

//    Executes the forward action of this step
    public T execute(SagaContext context) throws SagaStepException{
        this.startTime = Instant.now();
        this.attemptCount++;
        this.status = StepStatus.EXECUTING;

        try{
            this.result = action.execute(context);
            this.status = StepStatus.COMPLETED;
            this.endTime = Instant.now();
            return result;
        }catch (Exception e){
            this.status = StepStatus.FAILED;
            this.errorMessage = e.getMessage();
            this.endTime = Instant.now();
            throw new SagaStepException("Step '" + name + "' failed: " + e.getMessage(), e);
        }
    }

//    Executes the compensation action of this step
    public void compensate(SagaContext context) throws SagaStepException{
        if(compensation == null){
            return;
        }

        this.status = StepStatus.COMPENSATING;

        try{
            compensation.compensate(context, result);
            this.status = StepStatus.COMPENSATED;
        }catch (Exception e){
            this.status = StepStatus.COMPENSATION_FAILED;
            throw new SagaStepException("Compensation for step '" + name + "' failed: " + e.getMessage(), e);
        }
    }

    public long getDurationMs(){
        if(startTime == null || endTime == null) return 0;
        return java.time.Duration.between(startTime,endTime).toMillis();
    }

    public enum StepStatus{
        PENDING,
        EXECUTING,
        COMPLETED,
        FAILED,
        COMPENSATING,
        COMPENSATED,
        COMPENSATION_FAILED
    }

    @FunctionalInterface
    public interface SagaAction<T> extends Serializable{
        T execute(SagaContext context) throws Exception;
    }

    @FunctionalInterface
    public interface SagaCompensation<T> extends Serializable{
        void compensate(SagaContext context, T stepResult) throws Exception;
    }

    @Override
    public String toString(){
        return String.format("SagaStep{name='%s', order=%d, status=%s, attempts=%d}",
                name, order, status, attemptCount);
    }
}
