package org.globaltrust.bank.fraud;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;

@Getter
@Setter
public class Transaction implements Serializable {
    private static final long serialVersionUID = 1L;

    private String transactionId;
    private String customerId;
    private String merchantId;
    private String merchantName;
    private String merchantCategory;
    private BigDecimal amount;
    private  String currency;
    private String transactionType;
    private String channel;
    private Instant transactionTime;
    private String cardNumber;
    private String terminalId;
    private String countryCode;
    private String cityCode;
    private boolean isFraudulent;
    private double fraudScore;

    public Transaction(){

    }

    public Transaction(String transactionId, String customerId, String merchantId, String merchantName,
                       String merchantCategory, BigDecimal amount, String currency, String transactionType,
                       String channel, Instant transactionTime, String cardNumber, String terminalId,
                       String countryCode, String cityCode) {
        this.transactionId = transactionId;
        this.customerId = customerId;
        this.merchantId = merchantId;
        this.merchantName = merchantName;
        this.merchantCategory = merchantCategory;
        this.amount = amount;
        this.currency = currency;
        this.transactionType = transactionType;
        this.channel = channel;
        this.transactionTime = transactionTime;
        this.cardNumber = cardNumber;
        this.terminalId = terminalId;
        this.countryCode = countryCode;
        this.cityCode = cityCode;
        this.isFraudulent = false;
        this.fraudScore = 0.0;
    }
}
