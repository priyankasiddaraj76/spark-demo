package org.globaltrust.bank.service;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.globaltrust.bank.model.ActivationRequest;
import org.globaltrust.bank.model.ActivationState;
import org.globaltrust.bank.model.DeadLetterRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.xml.crypto.Data;
import java.io.PrintWriter;
import java.io.Serializable;
import java.io.StringWriter;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * This is for handling failed activation requests.
 *
 * After retry exhaustion:
 * - Captures failed events
 * - Stores failure metadata
 * - Preserves original payload
 *
 * Design Decisions:
 * 1. Use Spark for distributed storage of DLQ records
 * 2. Partition DLQ data by date for rfficient querying
 * 3. Preserves complete failure context for debugging
 * 4. Supports reprocessing of DLQ records
 */
public class DeadLetterQueueService implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(DeadLetterQueueService.class);

    private final String outputPath;
    private final ConcurrentLinkedQueue<DeadLetterRecord> pendingRecords;

    public DeadLetterQueueService(String outputPath){
        this.outputPath = outputPath;
        this.pendingRecords = new ConcurrentLinkedQueue<>();
    }

    public void sendToDeadLetterQueue(ActivationRequest request, ActivationState state,
                                      Exception exception){
        String errorMessage = exception != null ? exception.getMessage() : "Unknown Error";
        String stackTrace = exception != null ? getStacktrace(exception) : "";

        DeadLetterRecord record = new DeadLetterRecord(request, state, errorMessage, stackTrace);
        pendingRecords.add(record);

        LOGGER.warn("Sent activation {} to Dead Letter Queue. Reason: {}", request.getActivationId(),
                record.getFailureReason());
    }

    public void sendToDeadLetterQueue(ActivationRequest request, ActivationState state,
                                      String errorMessage){
        DeadLetterRecord record = new DeadLetterRecord(request, state, errorMessage, "");
        pendingRecords.add(record);

        LOGGER.warn("Sent activation {} tp Dead Letter Queue. Reason: {}", request.getActivationId(),
                record.getFailureReason());
    }

//    Persists all pending DLQ records to storage using Spark
    public void persistToStorage(SparkSession spark){
        if(pendingRecords.isEmpty()){
            LOGGER.info("No pending DLQ records to persist");
            return;
        }

        List<DeadLetterRecord> records = new ArrayList<>();
        DeadLetterRecord record;
        while ((record = pendingRecords.poll()) != null){
            records.add(record);
        }

        LOGGER.info("Persisting {} DLQ records to storage", records.size());

//        Create Dataframe from DLQ records
        Dataset<DeadLetterRecord> dlqDataset = spark.createDataset(records,
                Encoders.bean(DeadLetterRecord.class));

//        Generate date partition path
        String datePath = LocalDate.now().format(DateTimeFormatter.ISO_LOCAL_DATE);
        String fullPath = outputPath + "/date=" + datePath;

//        Write to parquet with append mode
        dlqDataset.write()
                .mode("append")
                .parquet(fullPath);

        LOGGER.info("Persisted {} DLQ records to {}", records.size(), fullPath);
    }

//    Persists DLQ records as a RDD
    public void persistAsRDD(JavaSparkContext jsc, List<DeadLetterRecord> records){
        if(records.isEmpty()){
            LOGGER.info("No DLQ records to persist");
            return;
        }

        JavaRDD<DeadLetterRecord> dlqRDD = jsc.parallelize(records);

        String datePath = LocalDate.now().format(DateTimeFormatter.ISO_LOCAL_DATE);
        String fullPath = outputPath + "/date=" + datePath;

        dlqRDD.saveAsTextFile(fullPath + "_text");
        LOGGER.info("Persisted {} DLQ records as RDD to {}", records.size(), fullPath);
    }

//    Reads DLQ record from storage for a specific date
    public Dataset<Row> readDlqRecords(SparkSession spark, LocalDate date){
        String datePath = LocalDate.now().format(DateTimeFormatter.ISO_LOCAL_DATE);
        String fullPath = outputPath + "/date=" + datePath;

        try {
            return spark.read().parquet(fullPath);
        }catch (Exception e){
            LOGGER.warn("No DLQ records found for date {}", date);
            return spark.emptyDataFrame();
        }
    }

//    Reads all DLQ records from storage
    public Dataset<Row> readAllDlqRecords(SparkSession spark){
        try {
            return spark.read().parquet(outputPath + "/*");
        }catch (Exception e){
            LOGGER.warn("No DLQ records found");
            return spark.emptyDataFrame();
        }
    }

//    Gets statistics about DLQ records
    public DlqStats getStats(SparkSession spark){
        try {
            Dataset<Row> allRecords = readAllDlqRecords(spark);
            long totalRecords = allRecords.count();

            Dataset<Row> byReason = allRecords.groupBy("failureReason").count();
            return new DlqStats(totalRecords, pendingRecords.size());
        }catch (Exception e){
            return new DlqStats(0, pendingRecords.size());
        }
    }

    public int getPendingCount(){
        return pendingRecords.size();
    }

//    Gets all pending records without removing them
    public List<DeadLetterRecord> getPendingRecords(){
        return new ArrayList<>(pendingRecords);
    }

    public void clearPending(){
        pendingRecords.clear();
    }

    private String getStacktrace(Exception e){
        StringWriter sw = new StringWriter();
        PrintWriter pw = new PrintWriter(sw);
        e.printStackTrace(pw);
        return sw.toString();
    }

    public static class DlqStats implements Serializable{
        private static final long serialVersionUID = 1L;

        private final long totalPersistedRecords;
        private final int pendingRecords;

        public DlqStats(long totalPersistedRecords, int pendingRecords){
            this.totalPersistedRecords = totalPersistedRecords;
            this.pendingRecords = pendingRecords;
        }

        public long getTotalPersistedRecords(){
            return totalPersistedRecords;
        }

        public int getPendingRecords(){
            return pendingRecords;
        }

        @Override
        public String toString() {
            return "DlqStats{" +
                    "totalPersistedRecords=" + totalPersistedRecords +
                    ", pendingRecords=" + pendingRecords +
                    '}';
        }
    }
}
