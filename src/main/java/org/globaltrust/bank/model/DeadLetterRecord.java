package org.globaltrust.bank.model;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.time.Instant;

@Getter
@Setter
public class DeadLetterRecord implements Serializable {
    private static final long serialVersionUID = 1L;

    private String dlqId; //Unique DLQ record identifier
    private String activationId;
    private String customerId;
    private ActivationRequest originalPayload;
    private String errorMessage;
    private String errorStackTrace;
    private int totalAttempts;
    private Instant firstAttemptTime;
    private Instant lastAttemptTime;
    private Instant dlqEntryTime;
    private String failureReason;
    private String sourceChannel;

    public DeadLetterRecord(){

    }

    public DeadLetterRecord(ActivationRequest request, ActivationState state,
                            String errorMessage, String errorStackTrace) {
        this.dlqId = generateDlqId(request.getActivationId());
        this.activationId = request.getActivationId();
        this.customerId = request.getCustomerId();
        this.originalPayload = request;
        this.errorMessage = errorMessage;
        this.errorStackTrace = errorStackTrace;
        this.totalAttempts = state.getRetryCount();
        this.firstAttemptTime = state.getFirstAttemptTime();
        this.lastAttemptTime = state.getLastAttemptTime();
        this.dlqEntryTime = Instant.now();
        this.sourceChannel = request.getChannel();
        this.failureReason = categorizeFailure(errorMessage);
    }

    private String generateDlqId(String activationId){
        return "DLQ_" + activationId + "_" + System.currentTimeMillis();
    }

    private String categorizeFailure(String errorMessage){
        if(errorMessage == null){
            return "UNKNOWN";
        }
        if(errorMessage.contains("timeout") || errorMessage.contains("Timeout")){
            return "SERVICE_TIMEOUT";
        }
        if(errorMessage.contains("connection") || errorMessage.contains("Connection")){
            return "CONNECTION_FAILURE";
        }
        if(errorMessage.contains("validation") || errorMessage.contains("Validation")){
            return "VALIDATION_ERROR";
        }
        if(errorMessage.contains("service") || errorMessage.contains("Service")){
            return "SERVICE_ERROR";
        }
        return "PROCESSING_ERROR";
    }

    @Override
    public String toString() {
        return "DeadLatterRecord{" +
                "dlqId='" + dlqId + '\'' +
                ", activationId='" + activationId + '\'' +
                ", customerId='" + customerId + '\'' +
                ", originalPayload=" + originalPayload +
                ", errorMessage='" + errorMessage + '\'' +
                ", errorStackTrace='" + errorStackTrace + '\'' +
                ", totalAttempts=" + totalAttempts +
                ", firstAttemptTime=" + firstAttemptTime +
                ", lastAttemptTime=" + lastAttemptTime +
                ", dlqEntryTime=" + dlqEntryTime +
                ", failureReason='" + failureReason + '\'' +
                ", sourceChannel='" + sourceChannel + '\'' +
                '}';
    }
}
