import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
public class SolidMediatorFull {
    public static void main(String[] args) {
        AdminNotifier notifier = new ConsoleAdminNotifier();
        InteractionLogger logger = new InMemoryInteractionLogger();
        DeadLetterStore dlq = new InMemoryDeadLetterStore();

        MessageValidator validator = new CompositeValidator(Arrays.asList(
                new StructureValidator(),
                new DataValidator()
        ));
        RetryPolicy retryPolicy = new RetryPolicy(3, 120);
        RateLimitPolicy rateLimitPolicy = new RateLimitPolicy(8, 1000);
        CircuitBreakerPolicy cbPolicy = new CircuitBreakerPolicy(2, 2500);
        MessageMediator mediator = new MessageBusMediator(
                validator, logger, notifier, dlq,
                retryPolicy, rateLimitPolicy, cbPolicy
        );
        Module orders = new OrdersModule("orders", mediator);
        Module billing = new BillingModule("billing", mediator);
        Module shipping = new ShippingModule("shipping", mediator);
        mediator.register(orders);
        mediator.register(billing);
        mediator.register(shipping);
        Message m1 = Message.create(
                MessageType.ORDER_CREATED,
                "orders",
                "billing",
                payload("orderId", "A-1001", "amount", 2500, "currency", "KZT"),
                null
        );
        orders.send(m1);
        Message m2 = Message.create(
                MessageType.ORDER_CREATED,
                "orders",
                null,
                payload("orderId", "A-1002", "amount", 2500),
                m1.getCorrelationId()
        );
        orders.send(m2);
        Message m3 = Message.create(
                MessageType.PAYMENT_REQUEST,
                "orders",
                "billing",
                payload("orderId", "A-1003", "amount", -10, "currency", "KZT"),
                m1.getCorrelationId()
        );
        orders.send(m3);
        Message m4 = Message.create(
                MessageType.PAYMENT_CONFIRMED,
                "billing",
                "shipping",
                payload("orderId", "A-1001", "failShipping", true),
                m1.getCorrelationId()
        );
        billing.send(m4);
        for (int i = 0; i < 15; i++) {
            orders.send(Message.create(
                    MessageType.SHIP_REQUEST,
                    "orders",
                    "shipping",
                    payload("orderId", "SPAM-" + i),
                    "corr-spam"
            ));
        }
        System.out.println("\nLOG DUMP");
        for (LogRecord r : ((InMemoryInteractionLogger) logger).dump()) {
            System.out.println(r);
        }

        System.out.println("\nDLQ DUMP");
        for (DeadLetterRecord r : ((InMemoryDeadLetterStore) dlq).dump()) {
            System.out.println(r);
        }
    }
    static Map<String, Object> payload(Object... kv) {
        Map<String, Object> m = new HashMap<String, Object>();
        for (int i = 0; i + 1 < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }
}
enum MessageType {
    ORDER_CREATED,
    PAYMENT_REQUEST,
    PAYMENT_CONFIRMED,
    SHIP_REQUEST,
    SHIP_CONFIRMED
}
final class Message {
    private final String messageId;
    private final String correlationId;
    private final MessageType type;
    private final String senderId;
    private final String receiverId;
    private final Map<String, Object> payload;
    private final Instant createdAt;

    private Message(String messageId, String correlationId, MessageType type,
                    String senderId, String receiverId, Map<String, Object> payload) {
        this.messageId = messageId;
        this.correlationId = correlationId;
        this.type = type;
        this.senderId = senderId;
        this.receiverId = receiverId;
        this.payload = (payload == null) ? new HashMap<String, Object>() : new HashMap<String, Object>(payload);
        this.createdAt = Instant.now();
    }
    public static Message create(MessageType type, String senderId, String receiverId,
                                 Map<String, Object> payload, String correlationId) {
        String mid = UUID.randomUUID().toString();
        String cid = (correlationId == null || correlationId.trim().isEmpty())
                ? UUID.randomUUID().toString()
                : correlationId;
        return new Message(mid, cid, type, senderId, receiverId, payload);
    }
    public String getMessageId() { return messageId; }
    public String getCorrelationId() { return correlationId; }
    public MessageType getType() { return type; }
    public String getSenderId() { return senderId; }
    public String getReceiverId() { return receiverId; }
    public Map<String, Object> getPayload() { return payload; }
    public Instant getCreatedAt() { return createdAt; }
    @Override
    public String toString() {
        return "Message{" +
                "messageId='" + messageId + '\'' +
                ", correlationId='" + correlationId + '\'' +
                ", type=" + type +
                ", senderId='" + senderId + '\'' +
                ", receiverId='" + receiverId + '\'' +
                ", payload=" + payload +
                ", createdAt=" + createdAt +
                '}';
    }
}
interface MessageMediator {
    void register(Module module);
    void send(Message message);
}
interface Module {
    String id();
    void onMessage(Message message);
    void send(Message message);
}
final class ValidationNatije {
    private final boolean ok;
    private final String error;

    private ValidationNatije(boolean ok, String error) {
        this.ok = ok;
        this.error = error;
    }
    public static ValidationNatije ok() { return new ValidationNatije(true, null); }
    public static ValidationNatije fail(String error) { return new ValidationNatije(false, error); }
    public boolean isOk() { return ok; }
    public String getError() { return error; }
}
interface MessageValidator {
    ValidationNatije validate(Message message);
}
final class CompositeValidator implements MessageValidator {
    private final List<MessageValidator> validators;
    public CompositeValidator(List<MessageValidator> validators) {
        this.validators = (validators == null) ? new ArrayList<MessageValidator>() : validators;
    }
    @Override
    public ValidationNatije validate(Message message) {
        for (MessageValidator v : validators) {
            ValidationNatije r = v.validate(message);
            if (!r.isOk()) return r;
        }
        return ValidationNatije.ok();
    }
}
final class StructureValidator implements MessageValidator {
    @Override
    public ValidationNatije validate(Message message) {
        if (message == null) return ValidationNatije.fail("Message is null");
        if (isBlank(message.getMessageId())) return ValidationNatije.fail("messageId is blank");
        if (isBlank(message.getCorrelationId())) return ValidationNatije.fail("correlationId is blank");
        if (message.getType() == null) return ValidationNatije.fail("type is null");
        if (isBlank(message.getSenderId())) return ValidationNatije.fail("senderId is blank");
        if (isBlank(message.getReceiverId())) return ValidationNatije.fail("receiverId is blank");
        if (message.getPayload() == null) return ValidationNatije.fail("payload is null");
        return ValidationNatije.ok();
    }
    private boolean isBlank(String s) { return s == null || s.trim().isEmpty(); }
}
final class DataValidator implements MessageValidator {
    @Override
    public ValidationNatije validate(Message message) {
        Map<String, Object> p = message.getPayload();

        if (message.getType() == MessageType.ORDER_CREATED || message.getType() == MessageType.PAYMENT_REQUEST) {
            Object orderId = p.get("orderId");
            if (!(orderId instanceof String) || ((String) orderId).trim().isEmpty()) {
                return ValidationNatije.fail("payload.orderId must be non-empty String");
            }
            Object amount = p.get("amount");
            if (!(amount instanceof Integer)) return ValidationNatije.fail("payload.amount must be Integer");
            if (((Integer) amount) <= 0) return ValidationNatije.fail("payload.amount must be > 0");
        }

        if (message.getType() == MessageType.PAYMENT_CONFIRMED || message.getType() == MessageType.SHIP_REQUEST) {
            Object orderId = p.get("orderId");
            if (!(orderId instanceof String) || ((String) orderId).trim().isEmpty()) {
                return ValidationNatije.fail("payload.orderId must be non-empty String");
            }
        }

        return ValidationNatije.ok();
    }
}
final class LogRecord {
    private final Instant time;
    private final String messageId;
    private final String correlationId;
    private final MessageType type;
    private final String sender;
    private final String receiver;
    private final String action;
    private final boolean success;
    private final String error;
    public LogRecord(Instant time, String messageId, String correlationId, MessageType type,
                     String sender, String receiver, String action, boolean success, String error) {
        this.time = time;
        this.messageId = messageId;
        this.correlationId = correlationId;
        this.type = type;
        this.sender = sender;
        this.receiver = receiver;
        this.action = action;
        this.success = success;
        this.error = error;
    }
    @Override
    public String toString() {
        return "LogRecord{time=" + time +
                ", msgId=" + messageId +
                ", corrId=" + correlationId +
                ", type=" + type +
                ", sender='" + sender + '\'' +
                ", receiver='" + receiver + '\'' +
                ", action='" + action + '\'' +
                ", success=" + success +
                (error != null ? ", error='" + error + '\'' : "") +
                '}';
    }
}
interface InteractionLogger {
    void log(Message message, String action, boolean success, String error);
}
final class InMemoryInteractionLogger implements InteractionLogger {
    private final List<LogRecord> records = new ArrayList<LogRecord>();
    @Override
    public synchronized void log(Message message, String action, boolean success, String error) {
        String msgId = (message != null) ? message.getMessageId() : "unknown";
        String corrId = (message != null) ? message.getCorrelationId() : "unknown";
        MessageType type = (message != null) ? message.getType() : null;
        String sender = (message != null) ? message.getSenderId() : "unknown";
        String receiver = (message != null) ? message.getReceiverId() : "unknown";

        records.add(new LogRecord(
                Instant.now(), msgId, corrId, type, sender, receiver, action, success, error
        ));
    }

    public synchronized List<LogRecord> dump() {
        return new ArrayList<LogRecord>(records);
    }
}
interface AdminNotifier {
    void notifyAdmins(String subject, String details);
}

final class ConsoleAdminNotifier implements AdminNotifier {
    @Override
    public void notifyAdmins(String subject, String details) {
        System.out.println("[ADMIN NOTIFY] " + subject + " | " + details);
    }
}
final class DeadLetterRecord {
    private final Instant time;
    private final Message message;
    private final String reason;

    public DeadLetterRecord(Instant time, Message message, String reason) {
        this.time = time;
        this.message = message;
        this.reason = reason;
    }

    @Override
    public String toString() {
        return "DLQ{time=" + time +
                ", reason='" + reason + '\'' +
                ", message=" + message + "}";
    }
}
interface DeadLetterStore {
    void put(Message message, String reason);
}
final class InMemoryDeadLetterStore implements DeadLetterStore {
    private final List<DeadLetterRecord> items = new ArrayList<DeadLetterRecord>();

    @Override
    public synchronized void put(Message message, String reason) {
        items.add(new DeadLetterRecord(Instant.now(), message, reason));
    }

    public synchronized List<DeadLetterRecord> dump() {
        return new ArrayList<DeadLetterRecord>(items);
    }
}
final class RetryPolicy {
    private final int maxAttempts;
    private final long baseDelayMs;

    public RetryPolicy(int maxAttempts, long baseDelayMs) {
        this.maxAttempts = Math.max(1, maxAttempts);
        this.baseDelayMs = Math.max(0, baseDelayMs);
    }

    public int getMaxAttempts() { return maxAttempts; }

    public void backoffSleep(int attemptIndex) {
        long jitter = ThreadLocalRandom.current().nextLong(0, 70);
        long delay = baseDelayMs * attemptIndex + jitter;
        try { Thread.sleep(delay); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
    }
}
final class RateLimitPolicy {
    private final int maxPerWindow;
    private final long windowMs;
    private final Map<String, WindowCounter> counters = new ConcurrentHashMap<String, WindowCounter>();

    public RateLimitPolicy(int maxPerWindow, long windowMs) {
        this.maxPerWindow = Math.max(1, maxPerWindow);
        this.windowMs = Math.max(1, windowMs);
    }

    public boolean allow(String senderId) {
        long now = System.currentTimeMillis();
        WindowCounter c = counters.get(senderId);
        if (c == null) {
            WindowCounter nc = new WindowCounter(now, 0);
            counters.put(senderId, nc);
            c = nc;
        }
        synchronized (c) {
            if (now - c.windowStartMs >= windowMs) {
                c.windowStartMs = now;
                c.count = 0;
            }
            c.count++;
            return c.count <= maxPerWindow;
        }
    }

    static final class WindowCounter {
        long windowStartMs;
        int count;
        WindowCounter(long start, int count) { this.windowStartMs = start; this.count = count; }
    }
}
final class CircuitBreakerPolicy {
    private final int failThreshold;
    private final long openMs;
    private final Map<String, CBState> states = new ConcurrentHashMap<String, CBState>();

    public CircuitBreakerPolicy(int failThreshold, long openMs) {
        this.failThreshold = Math.max(1, failThreshold);
        this.openMs = Math.max(1, openMs);
    }

    public boolean isOpen(String receiverId) {
        CBState s = states.get(receiverId);
        if (s == null) return false;
        synchronized (s) {
            if (s.openUntilMs > 0 && System.currentTimeMillis() < s.openUntilMs) {
                return true;
            }
            if (s.openUntilMs > 0 && System.currentTimeMillis() >= s.openUntilMs) {
                s.openUntilMs = 0;
                s.failCount = 0;
            }
            return false;
        }
    }

    public void onSuccess(String receiverId) {
        CBState s = get(receiverId);
        synchronized (s) {
            s.failCount = 0;
            s.openUntilMs = 0;
        }
    }

    public void onFailure(String receiverId) {
        CBState s = get(receiverId);
        synchronized (s) {
            s.failCount++;
            if (s.failCount >= failThreshold) {
                s.openUntilMs = System.currentTimeMillis() + openMs;
            }
        }
    }

    private CBState get(String receiverId) {
        CBState s = states.get(receiverId);
        if (s == null) {
            CBState ns = new CBState();
            states.put(receiverId, ns);
            s = ns;
        }
        return s;
    }

    static final class CBState {
        int failCount = 0;
        long openUntilMs = 0;
    }
}
final class MessageBusMediator implements MessageMediator {
    private final Map<String, Module> modules = new ConcurrentHashMap<String, Module>();

    private final MessageValidator validator;
    private final InteractionLogger logger;
    private final AdminNotifier notifier;
    private final DeadLetterStore dlq;

    private final RetryPolicy retryPolicy;
    private final RateLimitPolicy rateLimit;
    private final CircuitBreakerPolicy circuitBreaker;

    public MessageBusMediator(MessageValidator validator,
                              InteractionLogger logger,
                              AdminNotifier notifier,
                              DeadLetterStore dlq,
                              RetryPolicy retryPolicy,
                              RateLimitPolicy rateLimit,
                              CircuitBreakerPolicy circuitBreaker) {
        this.validator = validator;
        this.logger = logger;
        this.notifier = notifier;
        this.dlq = dlq;
        this.retryPolicy = retryPolicy;
        this.rateLimit = rateLimit;
        this.circuitBreaker = circuitBreaker;
    }

    @Override
    public void register(Module module) {
        if (module == null || module.id() == null || module.id().trim().isEmpty()) {
            throw new IllegalArgumentException("Module or module.id is invalid");
        }
        modules.put(module.id(), module);
    }

    @Override
    public void send(Message message) {
        if (message != null && !rateLimit.allow(message.getSenderId())) {
            String err = "Rate limit exceeded for sender=" + message.getSenderId();
            logger.log(message, "DROP_RATE_LIMIT", false, err);
            notifier.notifyAdmins("Rate limit triggered", err + " | msg=" + message);
            dlq.put(message, err);
            return;
        }
        ValidationNatije vr = validator.validate(message);
        if (!vr.isOk()) {
            String err = "Validation failed: " + vr.getError();
            logger.log(message, "DROP_VALIDATION", false, err);
            notifier.notifyAdmins("Invalid inter-module message ignored", err + " | msg=" + message);
            dlq.put(message, err);
            return;
        }
        Module receiver = modules.get(message.getReceiverId());
        if (receiver == null) {
            String err = "Receiver not found: " + message.getReceiverId();
            logger.log(message, "DROP_NO_RECEIVER", false, err);
            notifier.notifyAdmins("Message delivery failed", err + " | msg=" + message);
            dlq.put(message, err);
            return;
        }
        if (circuitBreaker.isOpen(message.getReceiverId())) {
            String err = "Circuit breaker OPEN for receiver=" + message.getReceiverId();
            logger.log(message, "DROP_CB_OPEN", false, err);
            notifier.notifyAdmins("Circuit breaker blocked message", err + " | msg=" + message);
            dlq.put(message, err);
            return;
        }
        deliverWithRetry(receiver, message);
    }

    private void deliverWithRetry(Module receiver, Message message) {
        int maxAttempts = retryPolicy.getMaxAttempts();
        Exception lastEx = null;

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                logger.log(message, attempt == 1 ? "DELIVER" : "RETRY_ATTEMPT_" + attempt, true, null);
                receiver.onMessage(message);
                circuitBreaker.onSuccess(message.getReceiverId());
                logger.log(message, "DELIVER_OK", true, null);
                return;
            } catch (Exception ex) {
                lastEx = ex;
                String err = "Receiver crashed: " + ex.getClass().getSimpleName() + ": " + ex.getMessage();
                logger.log(message, "DELIVER_FAIL_ATTEMPT_" + attempt, false, err);
                circuitBreaker.onFailure(message.getReceiverId());

                if (attempt < maxAttempts) {
                    retryPolicy.backoffSleep(attempt);
                    continue;
                }
                notifier.notifyAdmins("Module processing error isolated", err + " | msg=" + message);
                dlq.put(message, "FINAL_FAIL: " + err);
            }
        }
        if (lastEx != null) {

        }
    }
}
abstract class BaseModule implements Module {
    private final String id;
    protected final MessageMediator mediator;

    protected BaseModule(String id, MessageMediator mediator) {
        this.id = id;
        this.mediator = mediator;
    }

    @Override
    public String id() { return id; }

    @Override
    public void send(Message message) {
        mediator.send(message);
    }
}
final class OrdersModule extends BaseModule {
    public OrdersModule(String id, MessageMediator mediator) { super(id, mediator); }

    @Override
    public void onMessage(Message message) {
        System.out.println("[Orders] received: " + message.getType() + " from " + message.getSenderId());
    }
}
final class BillingModule extends BaseModule {
    public BillingModule(String id, MessageMediator mediator) { super(id, mediator); }

    @Override
    public void onMessage(Message message) {
        System.out.println("[Billing] received: " + message.getType() + " from " + message.getSenderId());
        if (message.getType() == MessageType.ORDER_CREATED) {
            String orderId = (String) message.getPayload().get("orderId");
            Map<String, Object> p = new HashMap<String, Object>();
            p.put("orderId", orderId);

            send(Message.create(MessageType.PAYMENT_CONFIRMED, id(), "shipping", p, message.getCorrelationId()));
        }
    }
}
final class ShippingModule extends BaseModule {
    public ShippingModule(String id, MessageMediator mediator) { super(id, mediator); }

    @Override
    public void onMessage(Message message) {
        System.out.println("[Shipping] received: " + message.getType() + " from " + message.getSenderId());
        Object fail = message.getPayload().get("failShipping");
        if (Boolean.TRUE.equals(fail)) {
            throw new RuntimeException("Simulated shipping failure");
        }
    }
}
