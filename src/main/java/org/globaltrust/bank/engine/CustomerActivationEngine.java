package org.globaltrust.bank.engine;

import lombok.Getter;
import lombok.Setter;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.*;
import org.globaltrust.bank.CustomerActivationEngineApp;
import org.globaltrust.bank.config.ActivationEngineConfig;
import org.globaltrust.bank.model.*;
import org.globaltrust.bank.service.ActivationProcessor;
import org.globaltrust.bank.service.DeadLetterQueueService;
import org.globaltrust.bank.service.IdempotencyService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

@Getter
public class CustomerActivationEngine implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(CustomerActivationEngine.class);

    private final ActivationEngineConfig config;
    private final IdempotencyService idempotencyService;
    private final ActivationProcessor activationProcessor;
    private final DeadLetterQueueService dlqService;

    private transient SparkSession spark;
    private transient JavaSparkContext jsc;

    public CustomerActivationEngine(ActivationEngineConfig config){
        this.config = config;
        this.idempotencyService = new IdempotencyService();
        this.activationProcessor = new ActivationProcessor(config.getRetryConfig());
        this.dlqService = new DeadLetterQueueService(config.getDlqOutputPath());
    }

//    Initialize the Spark session and context
    public void initialize(){
        LOGGER.info("Initializing Customer Activation Engine");

        spark = SparkSession.builder()
                .appName(config.getAppName())
                .master(config.getMaster())
                .config("spark.sql.shuffle.partitions", config.getShufflePartitions())
//                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
//                .config("spark.kryo.registrationRequired", "false")
                .getOrCreate();

        jsc = new JavaSparkContext(spark.sparkContext());
        jsc.setLogLevel("WARN");

        LOGGER.info("Spark session initialized: {}", config.getAppName());
    }

    /**
     * Processes a batch of activation requests.
     *
     * Processing Flow:
     * 1. Deduplicate imcoming requests based on activationId
     * 2. Filter out already processed activations (idempotency check)
     * 3. Process each activation with retry logic
     * 4. Route failures to Dead Letter Queue
     * 5. Persist results and state
     */
    public ProcessingResult processActivations(List<ActivationRequest> requests){
        LOGGER.info("Processing {} activation requests", requests.size());

//        Step1: Create RDD from requests
        JavaRDD<ActivationRequest> requestRDD = jsc.parallelize(requests);

//        Step2: Broadcast already processed IDs for duplicate detection
        Broadcast<Set<String>> processedIdsBroadcast = idempotencyService.broadcastProcessedIds(jsc);

//        Step3: Deduplicate incoming requests (keep first by activationId)
        JavaRDD<ActivationRequest> deduplicateRDD = requestRDD
                .mapToPair(req -> new scala.Tuple2<>(req.getActivationId(), req))
                .reduceByKey((r1, r2) -> r1.getRequestTimestamp().
                        isBefore(r2.getRequestTimestamp()) ? r1: r2)
                .values();

//        Step4: Separate new activations from duplicates
        JavaRDD<ActivationRequest> newActivationsRDD = deduplicateRDD
                .filter(req -> !processedIdsBroadcast.value().contains(req.getActivationId()));

        JavaRDD<ActivationRequest> duplicatesRDD = deduplicateRDD
                .filter(req -> processedIdsBroadcast.value().contains(req.getActivationId()));

//        Collect for processing (in production, would use mapPartitions for distributed processing)
        List<ActivationRequest> newActivations = newActivationsRDD.collect();
        List<ActivationRequest> duplicates = duplicatesRDD.collect();

//        Log duplicate detection
        duplicates.forEach(dup ->
                LOGGER.info("Duplicate activation detected: {} - Already processed", dup.getActivationId()));

//        Step 5: Process new activations with retry logic
        List<ActivationResult> results = new ArrayList<>();
        List<DeadLetterRecord> dlqRecords = new ArrayList<>();

        for(ActivationRequest request: newActivations){
            ActivationResult result = processWithIdempotency(request, dlqRecords);
            results.add(result);
        }

//        Step6: Persist DLQ records if any
        if(!dlqRecords.isEmpty()){
            dlqService.persistAsRDD(jsc, dlqRecords);
        }

//        Step 7: Generate processing result
        long successCount = results.stream().filter(ActivationResult :: isSuccess).count();
        long failureCount = results.stream().filter(r -> !r.isSuccess() &&
                r.getStatus() != ActivationStatus.DUPLICATE).count();

        ProcessingResult processingResult = new ProcessingResult(
                requests.size(),
                successCount,
                failureCount,
                duplicates.size(),
                dlqRecords.size()
        );

//        Step8: Persist results
        persistResults(results, duplicates);

        LOGGER.info("Processing complete: {}", processingResult);
        return processingResult;
    }

//    Processes a single activatiom request with idempotency check
    private ActivationResult processWithIdempotency(ActivationRequest request,
                                                    List<DeadLetterRecord> dlqRecords){
        String activationId = request.getActivationId();

//        Check Idempotency
        if(idempotencyService.isDuplicate(activationId)){
            LOGGER.info("Duplicate activation skipped: {}", activationId);
            return ActivationResult.duplicate(activationId, request.getCustomerId());
        }

//        Register activation
        ActivationState state = idempotencyService.registerActivation(request);
        if(state == null){
            return ActivationResult.duplicate(activationId, request.getCustomerId());
        }

//        Process with retry logic
        ActivationResult result = activationProcessor.processWithRetry(request, state);

//        Update state
        idempotencyService.updateState(state);

//        Handle failure - send to DLQ if exhausted retries
        if(!result.isSuccess() && state.getRetryCount() >= config.getRetryConfig().getMaxRetries()){
            DeadLetterRecord dlqRecord = new DeadLetterRecord(request, state, result.getMessage(), "");
            dlqRecords.add(dlqRecord);
            state.setStatus(ActivationStatus.DEAD_LETTERED);
            idempotencyService.updateState(state);

            LOGGER.warn("Activation {} moved to DLQ after {} attempts", activationId, state.getRetryCount());
            return ActivationResult.deadLettered(activationId, request.getCustomerId(), result.getMessage(),
                    state.getRetryCount());
        }
        return result;
    }

//    Persists processing results to storage
    private void persistResults(List<ActivationResult> results, List<ActivationRequest> duplicates){
        if(!results.isEmpty()){
            Dataset<ActivationResult> resultDS = spark.createDataset(results,
                    Encoders.bean(ActivationResult.class));
            resultDS.write()
                    .mode(SaveMode.Append)
                    .parquet(config.getProcessedOutputPath());
            LOGGER.info("Persisted {} activation results", results.size());
        }

        if(!duplicates.isEmpty()){
            Dataset<ActivationRequest> duplicateDS = spark.createDataset(duplicates,
                    Encoders.bean(ActivationRequest.class));
            duplicateDS.write()
                    .mode(SaveMode.Append)
                    .parquet(config.getDuplicatesOutputPath());
            LOGGER.info("Persisted {} duplicate results", duplicates.size());
        }
    }

    /**
     * Processes activation from a DataFrame
     */
    public ProcessingResult processActivationsFromDataFrame(Dataset<Row> activationDF){
        LOGGER.info("Processing activations from DataFrame");

//        Convert dataframe to list of requests
        List<ActivationRequest> requests = activationDF.as(Encoders.bean(ActivationRequest.class))
                .collectAsList();

        return processActivations(requests);
    }

//    Reads activated requests from a JSON file
    public Dataset<Row> readActivationsFromJson(String path){
        return spark.read()
                .option("multiline", true)
                .json(path);
    }

//    Reads activated requests from a CSV file
    public Dataset<Row> readActivationsFromCSV(String path){
        return spark.read()
                .option("header", true)
                .option("multiline", true)
                .csv(path);
    }

//    Gets the current processing statistics
    public EngineStats getStats(){
        IdempotencyService.IdempotencyStats idempotencyStats = idempotencyService.getStats();
        int pendingDlq = dlqService.getPendingCount();

        return new EngineStats(idempotencyStats, pendingDlq);
    }

//    Shuts down the engine and release resources
    public void shutdown(){
        if(spark != null){
            spark.stop();
            LOGGER.info("Customer Activation Engine shut down");
        }
    }

//    Result of batch processing
    @Getter
    public static class ProcessingResult implements Serializable{
        private static final long serialVersionUID = 1L;

        private final long totalRequests;
        private final long successCount;
        private final long failureCount;
        private final long duplicateCount;
        private final long dlqCount;

        public ProcessingResult(long totalRequests, long successCount, long failureCount, long duplicateCount, long dlqCount) {
            this.totalRequests = totalRequests;
            this.successCount = successCount;
            this.failureCount = failureCount;
            this.duplicateCount = duplicateCount;
            this.dlqCount = dlqCount;
        }

        @Override
        public String toString() {
            return "ProcessingResult{" +
                    "totalRequests=" + totalRequests +
                    ", successCount=" + successCount +
                    ", failureCount=" + failureCount +
                    ", duplicateCount=" + duplicateCount +
                    ", dlqCount=" + dlqCount +
                    '}';
        }
    }

//    Engine Statistics
    @Getter
    public static class EngineStats implements Serializable{
        private static final long serialVersionUID = 1L;

        private final IdempotencyService.IdempotencyStats idempotencyStats;
        private final int pendingDlqRecords;

        public EngineStats(IdempotencyService.IdempotencyStats idempotencyStats, int pendingDlqRecords) {
            this.idempotencyStats = idempotencyStats;
            this.pendingDlqRecords = pendingDlqRecords;
        }

        @Override
        public String toString() {
            return "EngineStats{" +
                    "idempotencyStats=" + idempotencyStats +
                    ", pendingDlqRecords=" + pendingDlqRecords +
                    '}';
        }
    }
}
