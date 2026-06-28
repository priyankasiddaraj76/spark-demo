package org.globaltrust.bank.serialization;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.Serializer;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import com.fasterxml.jackson.datatype.jsr310.ser.InstantSerializer;
import com.fasterxml.jackson.datatype.jsr310.ser.InstantSerializerBase;
import com.twitter.chill.BigDecimalSerializer;
import org.apache.spark.serializer.KryoRegistrator;
import org.globaltrust.bank.fraud.SkewDetector;
import org.globaltrust.bank.model.*;
import org.globaltrust.bank.resilience.Bulkhead;
import org.globaltrust.bank.resilience.CircuitBreaker;
import org.globaltrust.bank.saga.SagaContext;
import org.globaltrust.bank.saga.SagaResult;
import org.globaltrust.bank.saga.SagaStep;
import org.rocksdb.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;

public class BankKryoRegistrator implements KryoRegistrator {
    private static final Logger LOGGER = LoggerFactory.getLogger(BankKryoRegistrator.class);

    @Override
    public void registerClasses(Kryo kryo) {
        kryo.register(ActivationRequest.class);
        kryo.register(ActivationResult.class);
        kryo.register(ActivationState.class);
        kryo.register(ActivationStatus.class);
        kryo.register(DeadLetterRecord.class);

        kryo.register(Transaction.class);

        kryo.register(SagaContext.class);
        kryo.register(SagaResult.class);
        kryo.register(SagaResult.SagaStatus.class);
        kryo.register(SagaResult.StepHistory.class);
        kryo.register(SagaStep.StepStatus.class);

        kryo.register(CircuitBreaker.State.class);
        kryo.register(CircuitBreaker.CircuitBreakerMetrics.class);
        kryo.register(Bulkhead.BulkheadMetrics.class);

        kryo.register(SkewDetector.SkewedKey.class);
        kryo.register(SkewDetector.SkewAnalysisResult.class);
        kryo.register(SkewDetector.SkewSeverity.class);

        kryo.register(ArrayList.class);
        kryo.register(LinkedList.class);
        kryo.register(HashMap.class);
        kryo.register(LinkedHashMap.class);
        kryo.register(HashSet.class);
        kryo.register(TreeMap.class);
        kryo.register(TreeSet.class);

        kryo.register(Instant.class, new InstantSerializer());
        kryo.register(BigDecimal.class, new BigDecimalSerializer());

        kryo.register(Object[].class);
        kryo.register(String[].class);
        kryo.register(int[].class);
        kryo.register(long[].class);
        kryo.register(double[].class);
        kryo.register(byte[].class);

        try {
            kryo.register(Class.forName("scala.collection.immutable.$colon$colon"));
            kryo.register(Class.forName("scala.collection.immutable.Nil$"));
            kryo.register(Class.forName("scala.None$"));
            kryo.register(Class.forName("scala.Some"));
            kryo.register(Class.forName("scala.Tuple2"));
            kryo.register(Class.forName("scala.Tuple3"));
        }catch (ClassNotFoundException e){
            LOGGER.warn("Some scala classes not found");
        }
        LOGGER.info("Kryo class registration completed");
    }

    public static class InstantSerializer extends Serializer<Instant>{
        @Override
        public void write(Kryo kryo, Output output, Instant instant) {
            output.writeLong(instant.getEpochSecond());
            output.writeInt(instant.getNano());
        }

        @Override
        public Instant read(Kryo kryo, Input input, Class<Instant> aClass) {
            long epochSecond = input.readLong();
            int nano = input.readInt();
            return Instant.ofEpochSecond(epochSecond, nano);
        }
    }

    public static class BigDecimalSerializer extends Serializer<BigDecimal>{
        @Override
        public void write(Kryo kryo, Output output, BigDecimal bigDecimal) {
            output.writeString(bigDecimal.toPlainString());
        }

        @Override
        public BigDecimal read(Kryo kryo, Input input, Class<BigDecimal> aClass) {
            String value = input.readString();
            return new BigDecimal(value);
        }
    }
}

