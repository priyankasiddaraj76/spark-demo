package org.globaltrust.bank.saga;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

@Getter
@Setter
public class SagaResult implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String sagaId;
    private final String sagaName;
    private final SagaStatus status;
    private final String failureReason;
    private final int failedStepIndex;
    private final List<StepHistory> stepHistory;
    private final Instant startTime;
    private final Instant endTime;

    public SagaResult(String sagaId, String sagaName, SagaStatus status, String failureReason,
                      int failedStepIndex, List<StepHistory> stepHistory, Instant startTime, Instant endTime) {
        this.sagaId = sagaId;
        this.sagaName = sagaName;
        this.status = status;
        this.failureReason = failureReason;
        this.failedStepIndex = failedStepIndex;
        this.stepHistory = stepHistory;
        this.startTime = startTime;
        this.endTime = endTime;
    }

    public boolean isSuccessful(){
        return status == SagaStatus.COMPLETED;
    }

    public boolean isCompensated(){
        return status == SagaStatus.COMPENSATED;
    }

    public boolean requiresManualIntervention(){
        return status == SagaStatus.COMPENSATION_FAILED;
    }

    public long getDurationMs(){
        return Duration.between(startTime, endTime).toMillis();
    }

    @Override
    public String toString(){
        return String.format(
                "SagaResult{id='%s', status=%s, duration=%dms, steps=%d, failedStep=%d",
                sagaId, sagaName, status, getDurationMs(), stepHistory.size(), failedStepIndex
        );
    }

    public enum SagaStatus{
        IN_PROGRESS, COMPLETED, COMPENSATING, COMPENSATED, COMPENSATION_FAILED, FAILED
    }

    @Getter
    @Setter
    public static class StepHistory implements Serializable{
        private static final long serialVersionUID = 1L;

        private final String stepName;
        private final int order;
        private final String status;
        private final int attempts;
        private final long durationMs;
        private final String errorMessage;

        public StepHistory(String stepName, int order, String status, int attempts,
                           long durationMs, String errorMessage) {
            this.stepName = stepName;
            this.order = order;
            this.status = status;
            this.attempts = attempts;
            this.durationMs = durationMs;
            this.errorMessage = errorMessage;
        }

        @Override
        public String toString(){
            return String.format("StepHistory{name='%s', order=%d, status=%d, attempts=%d, duration=%dms",
                    stepName, order, status, attempts, durationMs);
        }
    }
}
