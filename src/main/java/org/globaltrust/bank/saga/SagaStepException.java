package org.globaltrust.bank.saga;

public class SagaStepException extends RuntimeException{
    private static final long serialVersionUID = 1L;

    public SagaStepException(String msg){
        super(msg);
    }

    public SagaStepException(String msg, Throwable cause){
        super(msg, cause);
    }
}
