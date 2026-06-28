package org.globaltrust.bank.service;

import lombok.Getter;
import lombok.Setter;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.broadcast.Broadcast;
import org.globaltrust.bank.model.ActivationRequest;
import org.globaltrust.bank.model.ActivationState;
import org.globaltrust.bank.model.ActivationStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.sparkproject.jetty.util.ConcurrentHashSet;

import java.io.Serializable;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Service responsible for managing idempotency of activation requests.
 * Uses business-generated activation identifiers to ensure duplicate requests
 * are processed exactly once from a business perspective
 *
 * Key Design Decisions:
 * 1. Uses a ConcurrentHashMap for thread-safe state management
 * 2. Activation ID serves as the idempotency key (business-generated)
 * 3. State is persisted for audit and recovery purposes
 * 4. Supports broadcasting processed IDs to executors for duplicate detection
 */
public class IdempotencyService implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(IdempotencyService.class);

//    In-memory state store (in production - use Redis, Cassandra, etc)
    private final Map<String, ActivationState> stateStore;

//    Set of processed activationIds for quick lookup
    private final Set<String> processedIds;

    public IdempotencyService(){
        this.stateStore = new ConcurrentHashMap<>();
        this.processedIds = ConcurrentHashMap.newKeySet();
    }

    public boolean isDuplicate(String activationId){
        return processedIds.contains(activationId) ||
                (stateStore.containsKey(activationId) && stateStore.get(activationId).isCompleted());
    }

    public boolean isInProgress(String activationId){
        ActivationState state = stateStore.get(activationId);
        return state!=null && state.getStatus() == ActivationStatus.IN_PROGRESS;
    }

    /**
     * Registers a new activation request for processing.
     * Returns the state if registration is successful, null if duplicate.
     */
    public ActivationState registerActivation(ActivationRequest request){
        String activationId = request.getActivationId();

//        Check for existing state
        ActivationState existingState = stateStore.get(activationId);
        if(existingState != null){
            if(existingState.isCompleted()){
                LOGGER.info("Duplicate Activation detected: " + activationId + " - Already completed");
                return null;
            }
            if(existingState.getStatus() == ActivationStatus.IN_PROGRESS){
                LOGGER.info("Activation " + activationId + " is currently in progress");
                return null;
            }
//            Existing failed state - Allow retry
            LOGGER.info("Retry previously failed activation: {}", activationId);
            return existingState;
        }

//        Create new state
        ActivationState newState = ActivationState.fromRequest(request);
        stateStore.put(activationId, newState);
        LOGGER.info("Registered new activation: {}", activationId);
        return newState;
    }

    public void updateState(ActivationState state){
        stateStore.put(state.getActivationId(), state);

        if(state.isCompleted()){
            processedIds.add(state.getActivationId());
        }
    }

    public void markComplete(String activationId){
        ActivationState state = stateStore.get(activationId);
        if(state != null){
            state.setStatus(ActivationStatus.COMPLETED);
            processedIds.add(activationId);
            LOGGER.info("Marked activation {} as completed", activationId);
        }
    }

    public void markDuplicate(String activationId){
        ActivationState state = stateStore.get(activationId);
        if(state != null){
            state.setStatus(ActivationStatus.DUPLICATE);
            LOGGER.info("Marked activation {} as duplicate", activationId);
        }
    }

    public ActivationState getState(String activationId){
        return stateStore.get(activationId);
    }

    public Map<String, ActivationState> getAllStates(){
        return new ConcurrentHashMap<>(stateStore);
    }

    public Set<String> getProcessedIds(){
        return ConcurrentHashMap.newKeySet(processedIds.size());
    }

    /**
     * Creates a broadcast variable containing processed IDs for distributed duplicate detection.
     * This is used when processing activations in parallel across Spark executors
     */
    public Broadcast<Set<String>> broadcastProcessedIds(JavaSparkContext jsc){
        Set<String> ids = ConcurrentHashMap.newKeySet();
        ids.addAll(processedIds);
        return jsc.broadcast(ids);
    }

//    Loads existing state from a previous run (for recovery)
    public void  loadState(Map<String, ActivationState> existingState){
        stateStore.putAll(existingState);

        existingState.forEach((id, state) -> {
            if(state.isCompleted()){
                processedIds.add(id);
            }
        });

        LOGGER.info("Loaded {} activation states, {} completed", existingState.size(), processedIds.size());
    }

    public void clear(){
        stateStore.clear();
        processedIds.clear();
    }

//    Get statistics about the idempotency service
    public IdempotencyStats getStats(){
        long completed = stateStore.values().stream()
                .filter(ActivationState :: isCompleted).count();
        long failed = stateStore.values().stream()
                .filter(ActivationState:: isfailed).count();
        long inProgress = stateStore.values().stream()
                .filter(s -> s.getStatus() == ActivationStatus.IN_PROGRESS).count();
        long duplicates = stateStore.values().stream()
                .filter(ActivationState :: isDuplicate).count();

        return new IdempotencyStats(stateStore.size(), completed, failed, inProgress, duplicates);
    }

    /**
     * Statistics about the idempotency service
     */
    @Getter
    @Setter
    public static class IdempotencyStats implements Serializable{
        private static final long serialVersionUID = 1L;

        private final long totalActivations;
        private final long completed;
        private final long failed;
        private final long inProgress;
        private final long duplicates;


        public IdempotencyStats(long totalActivations, long completed, long failed, long inProgress,
                                long duplicates) {
            this.totalActivations = totalActivations;
            this.completed = completed;
            this.failed = failed;
            this.inProgress = inProgress;
            this.duplicates = duplicates;
        }

        @Override
        public String toString() {
            return "IdempotencyStats{" +
                    "totalActivations=" + totalActivations +
                    ", completed=" + completed +
                    ", failed=" + failed +
                    ", inProgress=" + inProgress +
                    ", duplicates=" + duplicates +
                    '}';
        }
    }

}
