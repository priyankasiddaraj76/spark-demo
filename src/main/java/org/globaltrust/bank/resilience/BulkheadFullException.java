package org.globaltrust.bank.resilience;

public class BulkheadFullException extends RuntimeException{
    private static final long serialVersionUID = 1L;

    public BulkheadFullException(String msg){
        super(msg);
    }

    public BulkheadFullException(String msg, Throwable cause){
        super(msg, cause);
    }
}
