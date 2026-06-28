package org.globaltrust.bank.saga;

import lombok.Getter;
import org.globaltrust.bank.model.ActivationRequest;
import org.globaltrust.bank.resilience.BulkheadConfig;
import org.globaltrust.bank.resilience.CircuitBreakerConfig;
import org.globaltrust.bank.resilience.ResilienceManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.management.remote.NotificationResult;
import java.io.Serializable;
import java.time.Instant;
import java.util.UUID;

/**
 * Orchestrates the multi-step customer activation workflow across distributed services.
 * Implements compensating transactions to ensure data consistency on failure.
 *
 * Activation workflow steps:
 * 1. Validate customer - verify customer eligibility
 * 2. Create account - set up the customer account
 * 3. Initialize preferences - Set up default preferences
 * 4. Send welcome email - Trigger welcome notification
 * 5. Activate services - Enable customer services
 *
 * Compensation Actions:
 * - Deactivate services
 * - Revert preferences
 * - Close account
 * - Mark customer as inactive
 *
 * Design Rationale:
 * - Uses saga orchestration for centralized control
 * - Each steo has explicit compensation for rollback
 * - Integrate with resilience patterns for fault tolerance
 * - Full audit trail for compliance and debugging
 */
public class CustomerActivationSaga implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(CustomerActivationSaga.class);

    private final SagaOrchestrator orchestrator;
    private final ResilienceManager resilienceManager;

    public CustomerActivationSaga(ResilienceManager resilienceManager, SagaConfig sagaConfig) {
        this.resilienceManager = resilienceManager;
        registerServices();
        this.orchestrator = buildSagaOrchestrator(sagaConfig);

    }

    public CustomerActivationSaga(ResilienceManager resilienceManager) {
        this(resilienceManager, new SagaConfig());
    }

    private void registerServices(){
        resilienceManager.registerService("customer-service",
                CircuitBreakerConfig.builder()
                        .failureThreshold(3)
                        .successThresholdInHalfOpen(2)
                        .build(),
                BulkheadConfig.builder()
                        .maxConcurrentCalls(20)
                        .maxWaitTimeMs(5000)
                        .build());

        resilienceManager.registerService("account-service",
                CircuitBreakerConfig.builder()
                        .failureThreshold(5)
                        .successThresholdInHalfOpen(3)
                        .build(),
                BulkheadConfig.builder()
                        .maxConcurrentCalls(50)
                        .maxWaitTimeMs(3000)
                        .build());

        resilienceManager.registerService("preferences-service",
                CircuitBreakerConfig.builder()
                        .failureThreshold(10)
                        .successThresholdInHalfOpen(3)
                        .build(),
                BulkheadConfig.builder()
                        .maxConcurrentCalls(30)
                        .maxWaitTimeMs(2000)
                        .build());

        resilienceManager.registerService("notification-service",
                CircuitBreakerConfig.builder()
                        .failureThreshold(10)
                        .successThresholdInHalfOpen(3)
                        .build(),
                BulkheadConfig.builder()
                        .maxConcurrentCalls(100)
                        .maxWaitTimeMs(1000)
                        .build());

        resilienceManager.registerService("activation-service",
                CircuitBreakerConfig.builder()
                        .failureThreshold(5)
                        .successThresholdInHalfOpen(3)
                        .build(),
                BulkheadConfig.builder()
                        .maxConcurrentCalls(25)
                        .maxWaitTimeMs(5000)
                        .build());
    }

    private SagaOrchestrator buildSagaOrchestrator(SagaConfig config){
        return SagaOrchestrator.builder("CustomerActivation")
                .withConfig(config)

//                Step1: Validate customer
                .addStep("ValidateCustomer",
                        context -> {
                            ActivationRequest request = context.get("request");
                            return resilienceManager.execute("customer-service", () -> {
                                return validateCustomer(request);
                            });
                        },
                        (context, stepResult) -> {
                            LOGGER.info(" No compensation needed for validation");
                        }
                )

//                Create account
                .addStep("CreateAccount",
                        context -> {
                            ActivationRequest request = context.get("request");
                            ValidationResult validation = context.getStepResult("ValidateCustomer");
                            return resilienceManager.execute("account-service", () -> {
                                return createAccount(request, validation);
                            });
                        },
                        (context, stepResult) -> {
                            AccountResult accountResult = (AccountResult) stepResult;
                            resilienceManager.execute("account-service", () -> {
                                closeAccount(accountResult.getAccountId());
                                return null;
                            });
                        }
                )

//                Step3: Initialize preferences
                .addStep("InitializePreferences",
                        context -> {
                            ActivationRequest request = context.get("request");
                            AccountResult account = context.getStepResult("CreateAccount");
                            return resilienceManager.execute("preferences-service", () -> {
                                return initializePreferences(request, account);
                            });
                        },
                        (context, stepResult) -> {
                            PreferencesResult prefResult = (PreferencesResult) stepResult;
                            resilienceManager.execute("preferences-service", () -> {
                                revertPreferences(prefResult.getPreferencesId());
                                return null;
                            });
                        }
                )

//                Send welcome mail
                .addStep("SendWelcomeEmail",
                        context -> {
                            ActivationRequest request = context.get("request");
                            AccountResult account = context.getStepResult("CreateAccount");
                            return resilienceManager.executeWithFallback("notification-service",
                                    () -> sendWelcomeEmail(request, account),
                                    (e) -> {
                                LOGGER.warn("Email service unavailable, queuing for later");
                                return new NotificationResult("QUEUED", "Email queued for kater delivery");
                                    }
                            );
                        },
                        (context, stepResult) -> {
                            LOGGER.info("No compensation for notification");
                        }
                )

//                Step5: Activate services
                .addStep("ActivateServices",
                        context -> {
                            ActivationRequest request = context.get("request");
                            AccountResult account = context.getStepResult("CreateAccount");
                            return resilienceManager.execute("activation-service", () -> {
                                return activateServices(request, account);
                            });
                        },
                        (context, stepResult) -> {
                            ActivationServiceResult activationResult = (ActivationServiceResult) stepResult;
                            resilienceManager.execute("activation-service", () -> {
                                deactivateServices(activationResult.getAccountId());
                                return null;
                            });
                        }
                )
                .build();
    }

    public SagaResult activate(ActivationRequest request){
        String sagaId = UUID.randomUUID().toString();
        LOGGER.info("Starting customer activation saga for customer: {}, sagaId: {}",
                request.getCustomerId(), sagaId);

        SagaContext context = new SagaContext(sagaId);
        context.put("request", request);
        context.put("startTime", Instant.now());

        SagaResult result = orchestrator.execute(context);

        if(result.isSuccessful()){
            LOGGER.info("Customer activation saga completed successfully for customer: {}",
                    request.getCustomerId());
        } else if (result.isCompensated()) {
            LOGGER.warn("Customer activation saga compensated for customer: {}, reason: {}",
                    request.getCustomerId(), result.getFailureReason());
        }else {
            LOGGER.error("Customer activation saga failed for customer: {}, requires manual intervention",
                    request.getCustomerId());
        }
        return result;
    }

    private ValidationResult validateCustomer(ActivationRequest request) throws Exception{
        simulateServiceCall(50);

        if(request.getEmail() == null || !request.getEmail().contains("@")){
            throw new Exception("Invalid Email");
        }

        return new ValidationResult(request.getCustomerId(), true, "Customer validated successfully");
    }

    private AccountResult createAccount(ActivationRequest request, ValidationResult validation) throws Exception{
        simulateServiceCall(100);
        String accountId = "ACC-" + UUID.randomUUID().toString().substring(0,8);
        return new AccountResult(accountId, request.getCustomerId(), request.getAccountType());
    }

    private void closeAccount(String accountId) throws Exception{
        simulateServiceCall(50);
        LOGGER.info("Account {} closed", accountId);
    }

    private PreferencesResult initializePreferences(ActivationRequest request, AccountResult result) throws Exception{
        simulateServiceCall(50);
        String prefrencesId = "PREF-" + UUID.randomUUID().toString().substring(0,8);
        return new PreferencesResult(prefrencesId, request.getActivationId());
    }

    private void revertPreferences(String preferenceId) throws  Exception{
        simulateServiceCall(50);
        LOGGER.info("Preferences {} reverted", preferenceId);
    }

    private NotificationResult sendWelcomeEmail(ActivationRequest request, AccountResult result) throws Exception{
        simulateServiceCall(50);
        return new NotificationResult("SENT", "Welcome email sent to " + request.getEmail());
    }

    private ActivationServiceResult activateServices(ActivationRequest request, AccountResult result)
        throws Exception{
        simulateServiceCall(50);
        String activationId = "ACT-" + UUID.randomUUID().toString().substring(0,8);
        return new ActivationServiceResult(activationId, request.getActivationId(), true);
    }

    private void deactivateServices(String activationId) throws  Exception{
        simulateServiceCall(50);
        LOGGER.info("Services {} deactivated", activationId);
    }

    private void simulateServiceCall(long baseDelayMs) throws InterruptedException{
        long delay = baseDelayMs + (long) (Math.random() * 50);
        Thread.sleep(delay);

        if(Math.random() < 0.05){
            throw new RuntimeException("Simulated transient failure");
        }
    }

    @Getter
    public static class ValidationResult implements Serializable{
        private static final long serialVersionUID = 1L;
        private final String customerId;
        private final boolean valid;
        private final String message;

        public ValidationResult(String customerId, boolean valid, String message) {
            this.customerId = customerId;
            this.valid = valid;
            this.message = message;
        }
    }

    @Getter
    public static class AccountResult implements Serializable{
        private static final long serialVersionUID = 1L;

        private final String accountId;
        private final String customerId;
        private final String accountType;

        public AccountResult(String accountId, String customerId, String accountType) {
            this.accountId = accountId;
            this.customerId = customerId;
            this.accountType = accountType;
        }
    }

    @Getter
    public static class PreferencesResult implements Serializable{
        private static final long serialVersionUID = 1L;

        private final String preferencesId;
        private final String accountId;

        public PreferencesResult(String preferencesId, String accountId) {
            this.preferencesId = preferencesId;
            this.accountId = accountId;
        }
    }

    @Getter
    public static class NotificationResult implements Serializable{
        private static final long serialVersionUID = 1L;

        private final String status;
        private final String message;

        public NotificationResult(String status, String message) {
            this.status = status;
            this.message = message;
        }
    }

    @Getter
    public static class ActivationServiceResult implements Serializable{
        private static final long serialVersionUID = 1L;

        private final String activationId;
        private final String accountId;
        private final boolean activated;

        public ActivationServiceResult(String activationId, String accountId, boolean activated) {
            this.activationId = activationId;
            this.accountId = accountId;
            this.activated = activated;
        }
    }
}
