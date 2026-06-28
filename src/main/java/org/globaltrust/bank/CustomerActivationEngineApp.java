package org.globaltrust.bank;

import org.globaltrust.bank.config.ActivationEngineConfig;
import org.globaltrust.bank.config.RetryConfig;
import org.globaltrust.bank.engine.CustomerActivationEngine;
import org.globaltrust.bank.generator.ActivationRequestGenerator;
import org.globaltrust.bank.model.ActivationRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Int;

import java.util.List;


//TIP To <b>Run</b> code, press <shortcut actionId="Run"/> or
// click the <icon src="AllIcons.Actions.Execute"/> icon in the gutter.
public class CustomerActivationEngineApp {
    private static final Logger LOGGER = LoggerFactory.getLogger(CustomerActivationEngineApp.class);
    public static void main(String[] args) {
        LOGGER.info("=====================================");
        LOGGER.info("Global Trust Bank - Customer Activation Engine");
        LOGGER.info("=====================================");

//        Parse command line arguments
        int numRequests = args.length > 0 ? Integer.parseInt(args[0]) : 100;
        double duplicateRate = args.length > 1 ? Double.parseDouble(args[1]) : 0.3;

        LOGGER.info("Configuration: ");
        LOGGER.info(" - Number of requests: {}", numRequests);
        LOGGER.info(" - Duplicate Rate: {}%", duplicateRate*100);

//        Configure the engine
        RetryConfig retryConfig = RetryConfig.builder()
                .maxRetries(3)
                .initialDelayMs(1000)
                .backoffMultiplier(2.0)
                .maxDelayMs(10000)
                .jitterEnabled(true)
                .build();

        ActivationEngineConfig config = ActivationEngineConfig.builder()
                .appname("GlobalTrustBank-CustomerActivation")
                .master("local[*]")
                .shufflePartitions(4)
                .retryConfig(retryConfig)
                .dlqOutputPath("output/dead_letter_queue")
                .processedOutputPath("output/processed_activations")
                .duplicatesOutputPath("output/activation_state")
                .build();

        LOGGER.info("Retry Configuration: {}", retryConfig);

//        Initialize the engine
        CustomerActivationEngine engine = new CustomerActivationEngine(config);

        try {
            engine.initialize();

//          Generate sample activation requests with duplicates
            LOGGER.info("\n Generating {} activation requests with {}% duplication rate...", numRequests,
                    duplicateRate*100);

            ActivationRequestGenerator generator = new ActivationRequestGenerator(42);
            List<ActivationRequest> requests = generator.generateRequests(numRequests, duplicateRate);

//            Display sample of generated requests
            LOGGER.info("\nSample of generated requests: ");
            requests.stream().limit(5).forEach(req ->
                    LOGGER.info(" {} - Customer: {} - Channel: {}",
                            req.getActivationId(), req.getCustomerId(), req.getChannel()));

//            Process activations
            LOGGER.info("\n--- Starting Activation Processing");
            CustomerActivationEngine.ProcessingResult result = engine.processActivations(requests);

//            Display results
            LOGGER.info("\n=================================================");
            LOGGER.info("PROCESSED RESULTS");
            LOGGER.info("===================================================");
            LOGGER.info("Total requests received: {}", result.getTotalRequests());
            LOGGER.info("Successfully processed:  {}", result.getSuccessCount());
            LOGGER.info("Failed (after retries):  {}", result.getFailureCount());
            LOGGER.info("Duplicates detected:     {}", result.getDuplicateCount());
            LOGGER.info("Sent to DLQ:             {}", result.getDlqCount());
            LOGGER.info("====================================================");

//            Display engine statistics
            CustomerActivationEngine.EngineStats stats = engine.getStats();
            LOGGER.info("\nEngine Statistics: {}", stats);

//            Demonstration of duplicate detection
            LOGGER.info("\n--- Demonstrating Duplicate Detection ---");
            LOGGER.info("Sending ssame batch again to show idempotency....");

//            Reprocess first 10 requests (should all be detected as duplicates)
            List<ActivationRequest> duplicateBatch = requests.subList(0, Math.min(10, requests.size()));
            CustomerActivationEngine.ProcessingResult duplicateResult = engine.processActivations(duplicateBatch);

            LOGGER.info("Second Batch results");
            LOGGER.info("Total Requests:  {}", duplicateResult.getTotalRequests());
            LOGGER.info("Newly processed: {}", duplicateResult.getSuccessCount());
            LOGGER.info("Duplicates:      {}", duplicateResult.getDuplicateCount());
            LOGGER.info("(All should be duplicates since already processed)");

            LOGGER.info("\n================================================");
            LOGGER.info("Processing completed");
            LOGGER.info("================================================");
        }catch (Exception e){
            LOGGER.error("Error during processing", e);
        }finally {
            engine.shutdown();
        }

    }
}