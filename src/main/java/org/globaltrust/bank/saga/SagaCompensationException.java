package org.globaltrust.bank.saga;

public class SagaCompensationException extends RuntimeException{

    public SagaCompensationException(String msg){
        super(msg);
    }

    public SagaCompensationException(String msg, Throwable cause){
        super(msg, cause);
    }
}
