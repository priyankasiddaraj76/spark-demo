package org.globaltrust.bank.reconciliation;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDate;

@Getter
@Setter
public class Customer implements Serializable {
    private static final long serialVersionUID = 1L;

    private String customerId;
    private String firstName;
    private String lastName;
    private String email;
    private String phoneNumber;
    private LocalDate dateOfBirth;
    private String address;
    private String city;
    private String state;
    private String postalCode;
    private String contryCode;
    private String customerSegment; //RETAIL, PREMIUM, PRIVATE, CORPORATE
    private String accountStatus; //ACTIVE, INACTIVE, SUSPENDED, CLOSED
    private LocalDate customerSince;
    private BigDecimal totalRelationshipValue;
    private int riskScore;
    private String kycStatus; //VERIFIED, PENDING, EXPIRED

    public Customer(){

    }

    public Customer(String customerId, String firstName, String lastName, String email,
                    String phoneNumber, LocalDate dateOfBirth, String address, String city,
                    String state, String postalCode, String contryCode, String customerSegment,
                    String accountStatus, LocalDate customerSince) {
        this.customerId = customerId;
        this.firstName = firstName;
        this.lastName = lastName;
        this.email = email;
        this.phoneNumber = phoneNumber;
        this.dateOfBirth = dateOfBirth;
        this.address = address;
        this.city = city;
        this.state = state;
        this.postalCode = postalCode;
        this.contryCode = contryCode;
        this.customerSegment = customerSegment;
        this.accountStatus = accountStatus;
        this.customerSince = customerSince;
    }
}
