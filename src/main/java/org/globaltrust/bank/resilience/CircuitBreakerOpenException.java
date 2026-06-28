package org.globaltrust.bank.resilience;

public class CircuitBreakerOpenException extends RuntimeException{
    private static final long serialVersionUID = 1L;

    public CircuitBreakerOpenException(String message){
        super(message);
    }

    public CircuitBreakerOpenException(String message, Throwable cause){
        super(message, cause);
    }
}
