package dev.portfolio.payments;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@SpringBootApplication
@EnableScheduling
public class PaymentsApplication {
    public static void main(String[] args) { SpringApplication.run(PaymentsApplication.class, args); }
    @Bean Clock clock() { return Clock.systemUTC(); }
    @Bean @ConditionalOnProperty(name = "demo.kafka-enabled", havingValue = "true", matchIfMissing = true)
    NewTopic paymentsTopic() { return TopicBuilder.name("payment-intents.v1").partitions(3).replicas(1).build(); }
    @Bean CommonContainerStoppingErrorHandler stopOnPoisonEvent() { return new CommonContainerStoppingErrorHandler(); }
}

record IntentRequest(long amountMinor, String currency) {}
record Intent(String id, long amountMinor, String currency) {}
record Submission(Intent intent, boolean replayed) {}
record PaymentEvent(String eventId, String type, int version, String paymentId, long amountMinor, String currency) {}

@Service
class PaymentService {
    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final ObjectMapper json;
    PaymentService(JdbcTemplate db, PlatformTransactionManager manager, ObjectMapper json) {
        this.db = db; this.tx = new TransactionTemplate(manager); this.json = json;
    }

    Submission submit(String key, IntentRequest request) {
        if (key == null || !key.matches("[A-Za-z0-9._:-]{1,100}"))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid Idempotency-Key");
        if (request == null || request.amountMinor() <= 0 || request.amountMinor() > 1_000_000_000L
                || request.currency() == null || !Set.of("BRL", "USD", "EUR").contains(request.currency()))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid amountMinor or currency");
        Intent intent = new Intent(UUID.randomUUID().toString(), request.amountMinor(), request.currency());
        try {
            return tx.execute(status -> {
                db.update("INSERT INTO payment_intent(id,idempotency_key,amount_minor,currency) VALUES (?,?,?,?)",
                        intent.id(), key, intent.amountMinor(), intent.currency());
                PaymentEvent event = new PaymentEvent(UUID.randomUUID().toString(), "PaymentIntentCreated", 1,
                        intent.id(), intent.amountMinor(), intent.currency());
                db.update("INSERT INTO payment_outbox(event_id,payment_id,payload) VALUES (?,?,?)",
                        event.eventId(), intent.id(), encode(json, event));
                return new Submission(intent, false);
            });
        } catch (DuplicateKeyException duplicate) {
            // Read after the failed transaction has rolled back; PostgreSQL would reject reads in it.
            List<Intent> matches = db.query("SELECT id,amount_minor,currency FROM payment_intent WHERE idempotency_key=?",
                    (rs,n) -> new Intent(rs.getString(1), rs.getLong(2), rs.getString(3)), key);
            if (matches.isEmpty()) throw duplicate;
            Intent original = matches.get(0);
            if (original.amountMinor() != request.amountMinor() || !original.currency().equals(request.currency()))
                throw new ResponseStatusException(HttpStatus.CONFLICT, "Key already used for a different request");
            return new Submission(original, true);
        }
    }
    Intent find(String id) {
        return db.query("SELECT id,amount_minor,currency FROM payment_intent WHERE id=?",
                (rs,n) -> new Intent(rs.getString(1), rs.getLong(2), rs.getString(3)), id).stream().findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Intent not found"));
    }
    static String encode(ObjectMapper json, Object value) {
        try { return json.writeValueAsString(value); }
        catch (JsonProcessingException e) { throw new IllegalStateException("Cannot encode event", e); }
    }
}

@RestController
@RequestMapping("/payment-intents")
class PaymentController {
    private final PaymentService service;
    PaymentController(PaymentService service) { this.service = service; }
    @PostMapping
    ResponseEntity<Submission> create(@RequestHeader("Idempotency-Key") String key, @RequestBody IntentRequest request) {
        Submission result = service.submit(key, request);
        return ResponseEntity.status(result.replayed() ? HttpStatus.OK : HttpStatus.CREATED).body(result);
    }
    @GetMapping("/{id}")
    Intent get(@PathVariable String id) { return service.find(id); }
}

record OutboxEvent(String eventId, String paymentId, String payload, int attempts, String leaseToken) {}

@Component
class OutboxStore {
    private final JdbcTemplate db;
    private final Clock clock;
    OutboxStore(JdbcTemplate db, Clock clock) { this.db = db; this.clock = clock; }
    private static OffsetDateTime utc(Instant instant) { return instant.atOffset(ZoneOffset.UTC); }
    List<OutboxEvent> claim() {
        Instant now = clock.instant();
        return db.query("""
                SELECT event_id,payment_id,payload,attempts FROM payment_outbox
                WHERE published_at IS NULL AND next_attempt <= ? AND (lease_until IS NULL OR lease_until <= ?)
                ORDER BY next_attempt,event_id LIMIT 1
                """, (rs,n) -> new OutboxEvent(rs.getString(1),rs.getString(2),rs.getString(3),rs.getInt(4),UUID.randomUUID().toString()),
                utc(now), utc(now)).stream().filter(e -> db.update("""
                UPDATE payment_outbox SET lease_token=?,lease_until=?,attempts=attempts+1
                WHERE event_id=? AND published_at IS NULL AND next_attempt <= ? AND (lease_until IS NULL OR lease_until <= ?)
                """, e.leaseToken(), utc(now.plusSeconds(30)), e.eventId(),utc(now),utc(now)) == 1)
                .map(e -> new OutboxEvent(e.eventId(),e.paymentId(),e.payload(),e.attempts()+1,e.leaseToken()))
                .toList();
    }
    boolean complete(OutboxEvent e) {
        return db.update("UPDATE payment_outbox SET published_at=?,lease_until=NULL,lease_token=NULL WHERE event_id=? AND lease_token=? AND published_at IS NULL",
                utc(clock.instant()),e.eventId(),e.leaseToken()) == 1;
    }
    boolean retry(OutboxEvent e) {
        long seconds = Math.min(60, 1L << Math.min(e.attempts(), 6));
        return db.update("UPDATE payment_outbox SET next_attempt=?,lease_until=NULL,lease_token=NULL WHERE event_id=? AND lease_token=? AND published_at IS NULL",
                utc(clock.instant().plusSeconds(seconds)),e.eventId(),e.leaseToken()) == 1;
    }
}

@Component
@ConditionalOnProperty(name = "demo.kafka-enabled", havingValue = "true", matchIfMissing = true)
class OutboxPublisher {
    private static final Logger LOG = LoggerFactory.getLogger(OutboxPublisher.class);
    private final OutboxStore store;
    private final KafkaTemplate<String,String> kafka;
    OutboxPublisher(OutboxStore store, KafkaTemplate<String,String> kafka) { this.store = store; this.kafka = kafka; }
    @Scheduled(fixedDelayString = "${demo.poll-ms:1000}")
    void publishNext() {
        for (OutboxEvent event : store.claim()) {
            try {
                kafka.send("payment-intents.v1",event.paymentId(),event.payload()).get(12,TimeUnit.SECONDS);
                if (!store.complete(event)) LOG.warn("Lease was superseded, event may be replayed: {}", event.eventId());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                // Leave the lease to expire; send outcome is unknown.
            } catch (Exception e) {
                LOG.warn("Publish not confirmed: {} attempt {}",event.eventId(),event.attempts(),e);
                store.retry(event);
            }
        }
    }
}

@Service
class ProjectionConsumer {
    private final JdbcTemplate db;
    private final ObjectMapper json;
    private final TransactionTemplate tx;
    ProjectionConsumer(JdbcTemplate db, ObjectMapper json, PlatformTransactionManager manager) {
        this.db = db; this.json = json; this.tx = new TransactionTemplate(manager);
    }
    boolean apply(String payload) {
        PaymentEvent e;
        try { e = json.readValue(payload,PaymentEvent.class); }
        catch (JsonProcessingException bad) { throw new IllegalArgumentException("Invalid event",bad); }
        if (e.version() != 1 || !"PaymentIntentCreated".equals(e.type()) || e.eventId() == null
                || e.paymentId() == null || e.amountMinor() <= 0 || e.currency() == null)
            throw new IllegalArgumentException("Unsupported event");
        try {
            return Boolean.TRUE.equals(tx.execute(status -> {
                db.update("INSERT INTO event_inbox(event_id,payload) VALUES (?,?)",e.eventId(),payload);
                db.update("INSERT INTO payment_projection(payment_id,amount_minor,currency) VALUES (?,?,?)",
                        e.paymentId(),e.amountMinor(),e.currency());
                return true;
            }));
        } catch (DuplicateKeyException duplicate) {
            List<String> stored = db.queryForList("SELECT payload FROM event_inbox WHERE event_id=?",String.class,e.eventId());
            if (stored.size() == 1 && stored.get(0).equals(payload)) return false;
            throw duplicate; // conflicting duplicate or a different event collided with projection identity
        }
    }
}

@Component
@ConditionalOnProperty(name = "demo.kafka-enabled", havingValue = "true", matchIfMissing = true)
class KafkaProjectionListener {
    private final ProjectionConsumer projection;
    KafkaProjectionListener(ProjectionConsumer projection) { this.projection = projection; }
    @KafkaListener(topics = "payment-intents.v1")
    void receive(String payload, Acknowledgment acknowledgment) {
        projection.apply(payload); // durable inbox + effect first; acknowledgment second
        acknowledgment.acknowledge();
    }
}
