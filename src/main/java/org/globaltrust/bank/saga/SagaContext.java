package org.globaltrust.bank.saga;

import lombok.Getter;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Context object passed through saga steps.
 * Allows steps to share data and maintain state across the workflow.
 */
@Getter
public class SagaContext implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String sagaId;
    private final Map<String, Object> data;
    private final Map<String, Object> stepResults;

    public SagaContext(String sagaId) {
        this.sagaId = sagaId;
        this.data = new HashMap<>();
        this.stepResults = new HashMap<>();
    }

    public void put(String key, Object value){
        data.put(key, value);
    }

    @SuppressWarnings("unchecked")
    public <T> T get(String key){
        return (T) data.get(key);
    }

    public <T> T get(String key, T defaultValue){
        Object value = data.get(key);
        return value != null ? (T) value : defaultValue;
    }

    public boolean containsKey(String key){
        return data.containsKey(key);
    }

    public void setStepResults(String stepName, Object result){
        stepResults.put(stepName, result);
    }

    @SuppressWarnings("unchecked")
    public <T> T getStepResult(String stepName){
        return (T) stepResults.get(stepName);
    }

    public Map<String, Object> getAllDate(){
        return new HashMap<>(data);
    }

    public Map<String, Object> getAllStepResults(){
        return new HashMap<>(stepResults);
    }


}
