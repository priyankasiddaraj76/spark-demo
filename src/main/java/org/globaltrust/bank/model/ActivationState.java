package org.globaltrust.bank.model;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.time.Instant;

/**
 * Maintains the state of an activation request throughout it's lifecycle
 * Used for tracking processing state and enabling idempotency checks
 */
@Getter
@Setter
public class ActivationState implements Serializable {
    private static final long serialVersionUID = 1L;

    private String activationId;
    private String customerId;
    private ActivationStatus status;
    private int retryCount;
    private Instant firstAttemptTime;
    private Instant lastAttemptTime;
    private Instant completionTime;
    private String lastErrorMessage;
    private String processedChanel;

    public ActivationState() {
    }

    public ActivationState(String activationId, String customerId) {
        this.activationId = activationId;
        this.customerId = customerId;
        this.status = ActivationStatus.PENDING;
        this.retryCount = 0;
        this.firstAttemptTime = Instant.now();
        this.lastAttemptTime = Instant.now();
    }

//    Factory method for creating new state from request
    public static ActivationState fromRequest(ActivationRequest request){
        ActivationState state = new ActivationState(request.getActivationId(), request.getCustomerId());
        state.setProcessedChanel(request.getChannel());
        return state;
    }

    public boolean isCompleted(){
        return status == ActivationStatus.COMPLETED;
    }

    public boolean isfailed(){
        return status == ActivationStatus.FAILED || status == ActivationStatus.DEAD_LETTERED;
    }

    public boolean isDuplicate(){
        return status == ActivationStatus.DUPLICATE;
    }
}
