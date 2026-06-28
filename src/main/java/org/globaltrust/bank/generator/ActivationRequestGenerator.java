package org.globaltrust.bank.generator;

import org.apache.spark.sql.catalyst.expressions.Rand;
import org.globaltrust.bank.model.ActivationRequest;
import org.globaltrust.bank.model.ActivationState;

import java.io.Serializable;
import java.time.Instant;
import java.util.*;

/**
 * Generates sample activation requests for testing puposes.
 * Simulates various scenarios including duplicates from multiple channels.
 */
public class ActivationRequestGenerator implements Serializable {
    private static final long serialVersionUID = 1L;

    private static final String[] CHANNELS = {"MOBILE", "INTERNET", "BRANCH", "CALL_CENTER"};
    private static final String[] ACCOUNT_TYPES = {"SAVINGS", "CHECKING", "CREDIT_CARD"};
    private static final String[] COUNTRY_CODES = {"US", "UK", "SG", "AU", "CA"};
    private static final String[] FIRST_NAMES = {"John", "Jane", "Mike", "Sarah", "David", "Emily", "Chris", "Lisa"};
    private static final String[] LAST_NAMES = {"Smith", "Johnson", "Williams", "Brown", "Jones", "Davis", "Wilson", "Taylor"};

    private final Random random;

    public ActivationRequestGenerator(){
        this.random = new Random();
    }

    public ActivationRequestGenerator(long seed){
        this.random = new Random(seed);
    }

//    Generate a list of activation requests with specified duplicate rate
    public List<ActivationRequest> generateRequests(int totalRequests, double duplicateRate){
        int uniqueCount = (int) (totalRequests * (1-duplicateRate));
        int duplicateCount = totalRequests - uniqueCount;

        List<ActivationRequest> uniqueRequests = new ArrayList<>();
        for(int i=0; i<uniqueCount; i++){
            uniqueRequests.add(generateUniqueRequest(i));
        }

//        Generate duplicates from existing requests
        List<ActivationRequest> allRequests = new ArrayList<>(uniqueRequests);
        for(int i=0; i<duplicateCount; i++){
            ActivationRequest original = uniqueRequests.get(random.nextInt(uniqueRequests.size()));
            allRequests.add(createDuplicateFromDifferentChannel(original));
        }

//        Shuffle to mix duplicates with originals
        Collections.shuffle(allRequests, random);
        return allRequests;
    }

    public List<ActivationRequest> generateUniqueRequests(int count){
        List<ActivationRequest> requests = new ArrayList<>();
        for(int i=0; i<count; i++){
            requests.add(generateUniqueRequest(i));
        }
        return requests;
    }

    public ActivationRequest generateUniqueRequest(int index){
        String customerId = "CUST_" + String.format("%08d", index);
        String activationId = generateActivationId(customerId);
        String firstName = FIRST_NAMES[random.nextInt(FIRST_NAMES.length)];
        String lastName = LAST_NAMES[random.nextInt(LAST_NAMES.length)];

        return new ActivationRequest(
                activationId,
                customerId,
                firstName + " " + lastName,
                firstName.toLowerCase() + "." + lastName.toLowerCase() + "@gmail.com",
                generatePhoneNumber(),
                CHANNELS[random.nextInt(CHANNELS.length)],
                Instant.now().minusSeconds(random.nextInt(3600)),
                ACCOUNT_TYPES[random.nextInt(ACCOUNT_TYPES.length)],
                COUNTRY_CODES[random.nextInt(COUNTRY_CODES.length)]
        );
    }

    private ActivationRequest createDuplicateFromDifferentChannel(ActivationRequest original){
        String newChannel;
        do{
            newChannel = CHANNELS[random.nextInt(CHANNELS.length)];
        }while (newChannel.equals(original.getChannel()));

        return new ActivationRequest(
                original.getActivationId(),
                original.getCustomerId(),
                original.getCustomerName(),
                original.getEmail(),
                original.getPhoneNumber(),
                newChannel,
                Instant.now(),
                original.getAccountType(),
                original.getCountryCode()
        );
    }

    private String generateActivationId(String customerId){
        String date = java.time.LocalDate.now().toString().replace("-", "");
        String sequence = String.format("%04d", random.nextInt(10000));
        return "ACT-" + customerId + "-" + date + "-" + sequence;
    }

    private String generatePhoneNumber(){
        return String.format("+1-%03d-%04d",
                random.nextInt(1000),
                random.nextInt(1000),
                random.nextInt(10000));
    }

    public List<ActivationRequest> generatefailingRequests(int count){
        List<ActivationRequest> requests = new ArrayList<>();
        for(int i=0; i<count; i++){
            ActivationRequest request = generateUniqueRequest(i + 10000);
            request.setEmail("invalid-email");
            requests.add(request);
        }
        return requests;
    }
}
