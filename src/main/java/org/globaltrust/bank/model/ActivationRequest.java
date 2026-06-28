package org.globaltrust.bank.model;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.time.Instant;

/**
 * Represents a customer activation request.
 * Contain the business-generated activation identifier for idempotency.
 */
@Getter
@Setter
public class ActivationRequest implements Serializable {
    private static final long serialVersionUID = 1L;

    private String activationId; //Business-generated unique ID for idenpotency
    private String customerId;
    private String customerName;
    private String email;
    private String phoneNumber;
    private  String channel; //MOBILE, INTERNET, BRANCH, CALL_CENTRE
    private Instant requestTimestamp;
    private String accountType; //SAVINGS, CHECKING, CREDIT_CARD
    private String countryCode;

//    Default constructor for Serialization
    public ActivationRequest() {
    }

    public ActivationRequest(String activationId, String customerId, String customerName, String email,
                             String phoneNumber, String channel, Instant requestTimestamp, String accountType,
                             String countryCode) {
        this.activationId = activationId;
        this.customerId = customerId;
        this.customerName = customerName;
        this.email = email;
        this.phoneNumber = phoneNumber;
        this.channel = channel;
        this.requestTimestamp = requestTimestamp;
        this.accountType = accountType;
        this.countryCode = countryCode;
    }

    @Override
    public String toString() {
        return "ActivationRequest{" +
                "activationId='" + activationId + '\'' +
                ", customerId='" + customerId + '\'' +
                ", customerName='" + customerName + '\'' +
                ", email='" + email + '\'' +
                ", phoneNumber='" + phoneNumber + '\'' +
                ", channel='" + channel + '\'' +
                ", requestTimestamp=" + requestTimestamp +
                ", accountType='" + accountType + '\'' +
                ", countryCode='" + countryCode + '\'' +
                '}';
    }
}
