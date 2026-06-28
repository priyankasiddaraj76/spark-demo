package org.globaltrust.bank.model;

import lombok.Getter;
import lombok.Setter;
import org.apache.spark.annotation.Private;

import java.io.PrintStream;
import java.io.Serializable;
import java.time.Instant;

@Getter
@Setter
public class ActivationResult  implements Serializable {
    private static final long serialVersionUID = 1L;

    private String activationId;
    private String customerId;
    private boolean success;
    private ActivationStatus status;
    private String message;
    private Instant processedAt;
    private int attemptNumber;

    public ActivationResult(){

    }

    public ActivationResult(String activationId, String customerId, boolean success, ActivationStatus status,
                            String message, int attemptNumber) {
        this.activationId = activationId;
        this.customerId = customerId;
        this.success = success;
        this.status = status;
        this.message = message;
        this.attemptNumber = attemptNumber;
    }

    public static ActivationResult success(String activationId, String customerId, int attemptNumber){
        return new ActivationResult(activationId, customerId, true, ActivationStatus.COMPLETED,
                "Activation completed successfully", attemptNumber);
    }

    public static ActivationResult failure(String activationId, String customerId, String errorMessage,
                                           int attemptNumber){
        return new ActivationResult(activationId, customerId, false, ActivationStatus.FAILED,
                errorMessage, attemptNumber);
    }

    public static ActivationResult duplicate(String activationId, String customerId){
        return new ActivationResult(activationId, customerId, false, ActivationStatus.DUPLICATE,
                "Duplicate activation request detected", 0);
    }

    public static ActivationResult deadLettered(String activationId, String customerId, String errorMessage,
                                                int attemptNumber){
        return new ActivationResult(activationId, customerId, false, ActivationStatus.DEAD_LETTERED,
                errorMessage, attemptNumber);
    }

    @Override
    public String toString() {
        return "ActivationResult{" +
                "activationId='" + activationId + '\'' +
                ", customerId='" + customerId + '\'' +
                ", success=" + success +
                ", status=" + status +
                ", message='" + message + '\'' +
                ", processedAt=" + processedAt +
                ", attemptNumber=" + attemptNumber +
                '}';
    }
}
