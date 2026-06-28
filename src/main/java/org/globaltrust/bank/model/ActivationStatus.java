package org.globaltrust.bank.model;

import lombok.Getter;

//Represents the possible states of an activation request
@Getter
public enum ActivationStatus {
    PENDING("Activation request received and awaiting processing"),
    IN_PROGRESS("Activation is currently being processed"),
    COMPLETED("Activation completed successfully"),
    FAILED("Activation failed after all retry attempts"),
    DUPLICATE("Duplicate activation request detected"),
    DEAD_LETTERED("Moved to dead letter queue after retry exhaustion");

    private final  String description;

    ActivationStatus(String desc){
        this.description = desc;
    }
}
