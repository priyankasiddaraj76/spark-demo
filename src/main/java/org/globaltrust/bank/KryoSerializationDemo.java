package org.globaltrust.bank;

import org.globaltrust.bank.serialization.KryoSerializationConfig;
import org.globaltrust.bank.serialization.SerializationBenchmark;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KryoSerializationDemo {
    private static final Logger LOGGER = LoggerFactory.getLogger(KryoSerializationDemo.class);

    public static void main(String[] args) {
        LOGGER.info("=".repeat(70));
        LOGGER.info("Global Trust Bank - Kryo Serialization Optimization Demo");
        LOGGER.info("=".repeat(70));

        demonstrateKryoSelection();
        demonstrateConfiguration();
        demonstrateBenchmark();
        demonstrateRegisteredClasses();

        LOGGER.info("=".repeat(70));
        LOGGER.info("Kryo Serialization Demo completed");
        LOGGER.info("=".repeat(70));

    }

    private static void demonstrateKryoSelection() {
        LOGGER.info("-".repeat(50));
        LOGGER.info("Demo1: Why Kryo was selected");
        LOGGER.info("-".repeat(50));

        String explanation = KryoSerializationConfig.explainKryoSelection();
        LOGGER.info("\n{}", explanation);
    }

    private static void demonstrateConfiguration(){
        LOGGER.info("-".repeat(50));
        LOGGER.info("Demo2: Kryo Configuration");
        LOGGER.info("-".repeat(50));

        KryoSerializationConfig config = KryoSerializationConfig.builder()
                .registrationRequired(false)
                .useUnsafe(true)
                .bufferSize("64k")
                .maxBufferSize("64m")
                .referenceTracking(true)
                .build();

        LOGGER.info("Configuration Settings:");
        config.getConfigMap().forEach((key, value) -> LOGGER.info(" - {}: {}", key, value));
    }

    private static void demonstrateBenchmark(){
        LOGGER.info("-".repeat(50));
        LOGGER.info("Demo3: Serialization Performance Benchmark");
        LOGGER.info("-".repeat(50));

        SerializationBenchmark benchmark = new SerializationBenchmark();
        int[] objectCounts = {100, 1000, 5000};

        for(int count: objectCounts){
            LOGGER.info("\n---Benchmark with {} objects", count);
            SerializationBenchmark.BenchmarkResult result = benchmark.runBenchmark(count);

            LOGGER.info("Results Summary");
            LOGGER.info("Java Time: {}ms, Size: {} KB", result.getJavaResult().getTotalTimeMs(),
                    result.getJavaResult().getTotalSizeBytes()/1024);
            LOGGER.info("Kryo Time: {}ms, Size: {} KB", result.getKryoResult().getTotalTimeMs(),
                    result.getKryoResult().getTotalSizeBytes()/1024);
            LOGGER.info("Speed Improvement: {}x faster", result.getSpeedImprovement());
            LOGGER.info("Size Reduction: {}x smaller", result.getSizeReductionPercent());
        }
    }

    private static void demonstrateRegisteredClasses(){
        LOGGER.info("-".repeat(50));
        LOGGER.info("Demo4: Registered Classes");
        LOGGER.info("-".repeat(50));

        LOGGER.info("REGISTRATION BENEFITS:");
        LOGGER.info("- Registered classes use small integer IDs");
        LOGGER.info("- Avoids storing full class names in serialized data");
        LOGGER.info("- Enables optimized serialization paths");
        LOGGER.info("- Custom serializers handle special types efficiently");
    }
}
