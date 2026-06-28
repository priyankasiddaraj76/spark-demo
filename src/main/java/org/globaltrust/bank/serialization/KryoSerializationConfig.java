package org.globaltrust.bank.serialization;

import lombok.Getter;
import lombok.Setter;
import org.apache.hadoop.shaded.org.checkerframework.checker.units.qual.K;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

@Getter
@Setter
public class KryoSerializationConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private final static Logger LOGGER = LoggerFactory.getLogger(KryoSerializationConfig.class);

    private static final String KRYO_SERIALIZER = "org.apache.spark.serializer.KryoSerializer";
    private static final String KRYO_REGISTRATOR = "com.globaltrust.bank.serialization.BankRegistrator";

    private boolean registrationRequired;
    private boolean uneUnsafe;
    private String bufferSize;
    private String maxBufferSize;
    private boolean referenceTracking;

    public KryoSerializationConfig() {
        this.registrationRequired = false;
        this.uneUnsafe = true;
        this.bufferSize = "64k";
        this.maxBufferSize = "64m";
        this.referenceTracking = true;
    }

    public static Builder builder(){
        return new Builder();
    }

    public SparkConf applyToSparkConf(SparkConf conf){
        LOGGER.info("Applying Kryo serialization config...");
        conf.set("spark.serializer", KRYO_SERIALIZER);
        conf.set("spark.kryo.registrator", KRYO_REGISTRATOR);
        conf.set("spark.kryo.registrationRequired", String.valueOf(registrationRequired));
        conf.set("spark.kryo.unsafe", String.valueOf(uneUnsafe));
        conf.set("spark.kryoserializer.buffer", bufferSize);
        conf.set("spark.kryoserializer.buffer.max", maxBufferSize);
        conf.set("spark.kryo.referenceTracking", String.valueOf(referenceTracking));
        logConfiguration();
        return conf;
    }

    public SparkSession createSparkSession(String appName, String master){
        LOGGER.info("Creating SparkSession with Kryo Serialization: {}", appName);
        SparkSession spark = SparkSession.builder()
                .appName(appName)
                .master(master)
                .config(applyToSparkConf(new SparkConf()))
                .getOrCreate();
        logConfiguration();
        return spark;
    }

    public Map<String, String> getConfigMap(){
        Map<String, String> config = new HashMap<>();
        config.put("spark.serializer", KRYO_SERIALIZER);
        config.put("spark.kryo.registrator", KRYO_REGISTRATOR);
        config.put("spark.kryo.registrationRequired", String.valueOf(registrationRequired));
        config.put("spark.kryo.unsafe", String.valueOf(uneUnsafe));
        config.put("spark.kryoserializer.buffer", bufferSize);
        config.put("spark.kryoserializer.buffer.max", maxBufferSize);
        config.put("spark.kryo.referenceTracking", String.valueOf(referenceTracking));
        return config;
    }

    private void logConfiguration(){
        LOGGER.info("===Kryo Serialization COnfig===");
        LOGGER.info("serializer: {}", KRYO_SERIALIZER);
        LOGGER.info("registrator: {}", KRYO_REGISTRATOR);
        LOGGER.info("registrationRequired: {}", String.valueOf(registrationRequired));
        LOGGER.info("use unsafe: {}", String.valueOf(uneUnsafe));
        LOGGER.info("buffer size: {}", bufferSize);
        LOGGER.info("max buffer size: {}", maxBufferSize);
        LOGGER.info("referenceTracking: {}", String.valueOf(referenceTracking));
    }

    public static String explainKryoSelection(){
        StringBuilder sb = new StringBuilder();
        sb.append("WHY KRYO WAS SELECTED:\n");
        sb.append("1. PERFORMANCE: Kryo is faster than Java serialization.\n");
        sb.append("2. SIZE: Kryo produces smaller serialized forms.\n");
        sb.append("3. SPARK NATIVE: Recommended by Spark documentation.\n");
        sb.append("4. FLEXIBILITY: Works with POJOs without Serializable\n\n");
        sb.append("EXPECTED BENEFITS");
        sb.append("===================");
        sb.append("1. Reduced network I/O due to smaller serialized data.\n");
        sb.append("2. Faster serialization/deserialization times.\n");
        sb.append("3. Better performance for Spark jobs, especially with large datasets.\n");
        return sb.toString();
    }

    public static class Builder {
        private final KryoSerializationConfig config = new KryoSerializationConfig();

        public Builder registrationRequired(boolean registrationRequired) {
            config.setRegistrationRequired(registrationRequired);
            return this;
        }
        public Builder useUnsafe(boolean uneUnsafe) {
            config.setUneUnsafe(uneUnsafe);
            return this;
        }

        public Builder bufferSize(String bufferSize) {
            config.setBufferSize(bufferSize);
            return this;
        }

        public Builder maxBufferSize(String maxBufferSize) {
            config.setMaxBufferSize(maxBufferSize);
            return this;
        }

        public Builder referenceTracking(boolean referenceTracking) {
            config.setReferenceTracking(referenceTracking);
            return this;
        }

        public KryoSerializationConfig build() {
            return config;
        }
    }
}
