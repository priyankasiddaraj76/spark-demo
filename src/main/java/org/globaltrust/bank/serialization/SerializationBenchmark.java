package org.globaltrust.bank.serialization;

import com.esotericsoftware.kryo.Kryo;
import lombok.Getter;
import org.globaltrust.bank.fraud.Transaction;
import org.globaltrust.bank.model.ActivationRequest;
import org.json4s.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.awt.*;
import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

public class SerializationBenchmark implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(SerializationBenchmark.class);

    public BenchmarkResult runBenchmark(int numObjects){
        LOGGER.info("Running serialization with {} objects", numObjects);

        List<ActivationRequest> requests = createTestActivationRequests(numObjects);
        List<Transaction> transactions = createTestTransactions(numObjects);

        JavaSerializationResult javaResult = benchmarkJavaSerialization(requests, transactions);

        KryoSerializationResult kryoResult = benchmarkKryoSerialization(requests, transactions);

        double speedImprovement = (double) javaResult.totalTimeMs/kryoResult.totalTimeMs;
        double sizeReduction = 1.0- ((double) kryoResult.totalSizeBytes/ javaResult.totalSizeBytes);

        BenchmarkResult result = new BenchmarkResult(
                numObjects, javaResult, kryoResult, speedImprovement, sizeReduction*100
        );

        logBenchmarkResults(result);
        return result;
    }

    private JavaSerializationResult benchmarkJavaSerialization(
            List<ActivationRequest> requests, List<Transaction> transactions
    ){
        long startTime = System.currentTimeMillis();
        long totalSize = 0;
        for(ActivationRequest request: requests){
            try{
                ByteArrayOutputStream baos = new ByteArrayOutputStream();
                ObjectOutputStream oos = new ObjectOutputStream(baos);
                oos.writeObject(request);
                oos.close();
                totalSize += baos.size();
            }catch (Exception e){
                LOGGER.error("Error serializing ActivationRequest: {}", e.getMessage());
            }
        }

        for (Transaction tx: transactions){
            try{
                ByteArrayOutputStream baos = new ByteArrayOutputStream();
                ObjectOutputStream oos = new ObjectOutputStream(baos);
                oos.writeObject(tx);
                oos.close();
                totalSize += baos.size();
            }catch (Exception e){
                LOGGER.error("Error serializing Transaction: {}", e.getMessage());
            }
        }

        long endTime = System.currentTimeMillis();
        return new JavaSerializationResult(endTime-startTime, totalSize);
    }

    private KryoSerializationResult benchmarkKryoSerialization(
            List<ActivationRequest> requests, List<Transaction> transactions
    ){
        Kryo kryo = new Kryo();

        kryo.register(ActivationRequest.class);
        kryo.register(Transaction.class);
        kryo.register(Insets.class, new BankKryoRegistrator.InstantSerializer());
        kryo.register(BigDecimal.class, new BankKryoRegistrator.BigDecimalSerializer());
        kryo.register(ArrayList.class);

        long startTime = System.currentTimeMillis();
        long totalSize = 0;

        for(ActivationRequest request: requests){
            try{
                ByteArrayOutputStream baos = new ByteArrayOutputStream();
                ObjectOutputStream oos = new ObjectOutputStream(baos);
                oos.writeObject(request);
                oos.close();
                totalSize += baos.size();
            }catch (Exception e){
                LOGGER.error("Error serializing ActivationRequest: {}", e.getMessage());
            }
        }

        for (Transaction tx: transactions){
            try{
                ByteArrayOutputStream baos = new ByteArrayOutputStream();
                ObjectOutputStream oos = new ObjectOutputStream(baos);
                oos.writeObject(tx);
                oos.close();
                totalSize += baos.size();
            }catch (Exception e){
                LOGGER.error("Error serializing Transaction: {}", e.getMessage());
            }
        }

        long endTime = System.currentTimeMillis();
        return new KryoSerializationResult(endTime-startTime, totalSize);
    }

    private List<ActivationRequest> createTestActivationRequests(int count){
        List<ActivationRequest> requests = new ArrayList<>();
        Random random = new Random(42);

        for(int i=0; i<count; i++){
            requests.add(new ActivationRequest(
                    "ACT-" + String.format("%08d", i),
                    "CUST-" + String.format("%06d", random.nextInt(100000)),
                    "Customer Name" + i,
                    "customer" + i + "@example.com",
                    "+1234567890",
                    random.nextBoolean()? "WEB": "MOBILE",
                    java.time.Instant.now(),
                    random.nextBoolean()?"SAVINGS" : "CHECKING",
                    "US"
            ));
        }
        return requests;
    }

    private List<Transaction> createTestTransactions(int count){
        List<Transaction> transactions = new ArrayList<>();
        Random random = new Random(42);

        for(int i=0; i<count; i++){
            transactions.add(new Transaction(
                    "TX-" + String.format("%08d", i),
                    "CUST-" + String.format("%06d", random.nextInt(100000)),
                    "MERCHANT-" + String.format("%04d", random.nextInt(1000)),
                    "Merchant Name" + i,
                    "RETAIL",
                    BigDecimal.valueOf(random.nextDouble()*1000),
                    "USD",
                    "PURCHASE",
                    "POS",
                    java.time.Instant.now(),
                    "****" + String.format("%04d", random.nextInt(10000)),
                    "TERM-" + random.nextInt(100),
                    "US",
                    "NYC"
            ));
        }
        return transactions;
    }

    private void logBenchmarkResults(BenchmarkResult result){
        LOGGER.info("=".repeat(70));
        LOGGER.info("===SERIALIZATION BENCHMARK RESULTS");
        LOGGER.info("=".repeat(70));
        LOGGER.info("Objects Serialized: {}", result.numObjects*2);
        LOGGER.info("");
        LOGGER.info("Java serialization:");
        LOGGER.info("Time: {}ms", result.javaResult.totalTimeMs);
        LOGGER.info("Size: {} bytes ({} KB)", result.javaResult.totalSizeBytes,
                result.javaResult.totalSizeBytes/1024);
        LOGGER.info("");
        LOGGER.info("Kryo serialization:");
        LOGGER.info("Time: {}ms", result.kryoResult.totalTimeMs);
        LOGGER.info("Size: {} bytes ({} KB)", result.kryoResult.totalSizeBytes, result.kryoResult.totalSizeBytes/1024);
        LOGGER.info("");
        LOGGER.info("Speed Improvement (Java/Kryo): {}x", result.speedImprovement);
        LOGGER.info("Size Reduction (Kryo vs Java): {}%", result.sizeReductionPercent);
        LOGGER.info("=".repeat(70));
    }

    @Getter
    public static class JavaSerializationResult implements Serializable{
        private static final long serialVersionUID = 1L;
        private final long totalTimeMs;
        private final long totalSizeBytes;

        public JavaSerializationResult(long totalTimeMs, long totalSizeBytes) {
            this.totalTimeMs = totalTimeMs;
            this.totalSizeBytes = totalSizeBytes;
        }
    }

    @Getter
    public static class KryoSerializationResult implements Serializable{
        private static final long serialVersionUID = 1L;
        private final long totalTimeMs;
        private final long totalSizeBytes;

        public KryoSerializationResult(long totalTimeMs, long totalSizeBytes) {
            this.totalTimeMs = totalTimeMs;
            this.totalSizeBytes = totalSizeBytes;
        }
    }

    @Getter
    public static  class BenchmarkResult implements Serializable{
        private static final long serialVersionUID = 1L;
        private final int numObjects;
        private final JavaSerializationResult javaResult;
        private final KryoSerializationResult kryoResult;
        private final double speedImprovement;
        private final double sizeReductionPercent;

        public BenchmarkResult(int numObjects, JavaSerializationResult javaResult,
                               KryoSerializationResult kryoResult, double speedImprovement,
                               double sizeReductionPercent) {
            this.numObjects = numObjects;
            this.javaResult = javaResult;
            this.kryoResult = kryoResult;
            this.speedImprovement = speedImprovement;
            this.sizeReductionPercent = sizeReductionPercent;
        }
    }
}
