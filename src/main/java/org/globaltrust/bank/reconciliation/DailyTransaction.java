package org.globaltrust.bank.reconciliation;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;

@Getter
@Setter
public class DailyTransaction implements Serializable {
    private static final long serialVersionUID = 1L;

    private String transactionId;
    private String customerId;
    private String accountId;
    private String merchantId;
    private String merchantname;
    private String merchantCategory;
    private BigDecimal amount;
    private String currency;
    private String transactionType;
    private String channel;
    private Instant transactionTime;
    private String cardNumber;
    private String terminalId;
    private String countryCode;
    private String cityCode;
    private String transactionStatus;
    private BigDecimal feeAmount;
    private String referenceNumber;

    public DailyTransaction(){

    }

    public DailyTransaction(String transactionId, String customerId, String accountId, String merchantId,
                            String merchantname, String merchantCategory, BigDecimal amount, String currency,
                            String transactionType, String channel, Instant transactionTime, String cardNumber,
                            String terminalId, String countryCode, String cityCode, String transactionStatus) {
        this.transactionId = transactionId;
        this.customerId = customerId;
        this.accountId = accountId;
        this.merchantId = merchantId;
        this.merchantname = merchantname;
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
        this.transactionStatus = transactionStatus;
    }
}
