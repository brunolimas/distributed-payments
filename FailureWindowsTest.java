package dev.portfolio.payments;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.PlatformTransactionManager;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import static org.mockito.Mockito.*;

import java.time.OffsetDateTime;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:tests;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.username=sa", "spring.datasource.password=",
        "demo.kafka-enabled=false"
})
@AutoConfigureMockMvc
class FailureWindowsTest {
    @Autowired JdbcTemplate db;
    @Autowired PaymentService payments;
    @Autowired OutboxStore outbox;
    @Autowired ProjectionConsumer projection;
    @Autowired MockMvc http;
    @Autowired PlatformTransactionManager transactionManager;

    @BeforeEach void clean() {
        db.update("DELETE FROM payment_projection"); db.update("DELETE FROM event_inbox");
        db.update("DELETE FROM payment_outbox"); db.update("DELETE FROM payment_intent");
    }

    private int count(String table) {
        return db.queryForObject("SELECT COUNT(*) FROM " + table,Integer.class);
    }

    @Test void requestRetryUsesSameResourceAndConflictingPayloadIsRejected() throws Exception {
        var body = "{\"amountMinor\":1299,\"currency\":\"BRL\"}";
        var first = http.perform(post("/payment-intents").header("Idempotency-Key","checkout-42")
                .contentType("application/json").content(body))
                .andExpect(status().isCreated()).andExpect(jsonPath("$.replayed").value(false)).andReturn();
        var id = new com.fasterxml.jackson.databind.ObjectMapper().readTree(first.getResponse().getContentAsString())
                .at("/intent/id").asText();
        http.perform(post("/payment-intents").header("Idempotency-Key","checkout-42")
                .contentType("application/json").content(body))
                .andExpect(status().isOk()).andExpect(jsonPath("$.replayed").value(true))
                .andExpect(jsonPath("$.intent.id").value(id));
        http.perform(get("/payment-intents/" + id)).andExpect(status().isOk())
                .andExpect(jsonPath("$.amountMinor").value(1299));
        http.perform(post("/payment-intents").header("Idempotency-Key","checkout-42")
                .contentType("application/json").content("{\"amountMinor\":1300,\"currency\":\"BRL\"}"))
                .andExpect(status().isConflict());
        assertThat(count("payment_intent")).isEqualTo(1);
        assertThat(count("payment_outbox")).isEqualTo(1);
    }

    @Test void serializationFailureRollsBackIntentBeforeOutboxWrite() throws Exception {
        ObjectMapper broken = mock(ObjectMapper.class);
        when(broken.writeValueAsString(any())).thenThrow(new JsonProcessingException("injected failure") {});
        var faulty = new PaymentService(db, transactionManager, broken);
        assertThatThrownBy(() -> faulty.submit("injected", new IntentRequest(100, "BRL")))
                .isInstanceOf(IllegalStateException.class);
        assertThat(count("payment_intent")).isZero();
        assertThat(count("payment_outbox")).isZero();
        assertThat(payments.submit("injected", new IntentRequest(100, "BRL")).replayed()).isFalse();
    }

    @Test void concurrentRetriesCreateOneIntentAndOneEvent() throws Exception {
        var ready = new CountDownLatch(2); var start = new CountDownLatch(1);
        var workers = Executors.newFixedThreadPool(2);
        try {
            java.util.concurrent.Callable<Submission> request = () -> {
                ready.countDown();
                if (!start.await(5,TimeUnit.SECONDS)) throw new IllegalStateException("start timeout");
                return payments.submit("race",new IntentRequest(100,"BRL"));
            };
            var a = workers.submit(request); var b = workers.submit(request);
            assertThat(ready.await(5,TimeUnit.SECONDS)).isTrue(); start.countDown();
            var x=a.get(10,TimeUnit.SECONDS); var y=b.get(10,TimeUnit.SECONDS);
            assertThat(x.intent()).isEqualTo(y.intent());
            assertThat(x.replayed()).isNotEqualTo(y.replayed());
            assertThat(count("payment_intent")).isEqualTo(1);
            assertThat(count("payment_outbox")).isEqualTo(1);
        } finally { workers.shutdownNow(); }
    }

    @Test void brokerAckThenPublisherCrashAndConsumerAckLossCauseOneEffect() {
        payments.submit("incident-42",new IntentRequest(2500,"BRL"));
        var first=outbox.claim().get(0);
        assertThat(outbox.claim()).isEmpty(); // lease held by first publisher
        assertThat(projection.apply(first.payload())).isTrue();
        // Simulate broker accepted publish, consumer committed effect, both workers die before acknowledgment.
        // Advance only the persisted lease, not wall-clock time or Kafka internals.
        db.update("UPDATE payment_outbox SET lease_until=? WHERE event_id=?",
                OffsetDateTime.now().minusSeconds(1), first.eventId());
        var retry=outbox.claim().get(0);
        assertThat(retry.eventId()).isEqualTo(first.eventId());
        assertThat(retry.payload()).isEqualTo(first.payload());
        assertThat(retry.attempts()).isEqualTo(2);
        assertThat(outbox.complete(first)).isFalse(); // stale publisher cannot overwrite new lease
        assertThat(projection.apply(retry.payload())).isFalse();
        assertThat(outbox.complete(retry)).isTrue();
        assertThat(count("event_inbox")).isEqualTo(1);
        assertThat(count("payment_projection")).isEqualTo(1);
        assertThat(db.queryForObject("SELECT COUNT(*) FROM payment_outbox WHERE published_at IS NOT NULL",Integer.class)).isEqualTo(1);
    }

    @Test void unconfirmedPublishBacksOffAndCanBeReclaimed() {
        payments.submit("broker-down",new IntentRequest(100,"USD"));
        var first=outbox.claim().get(0);
        assertThat(outbox.retry(first)).isTrue();
        assertThat(outbox.claim()).isEmpty();
        db.update("UPDATE payment_outbox SET next_attempt=? WHERE event_id=?",OffsetDateTime.now().minusSeconds(1),first.eventId());
        assertThat(outbox.claim()).singleElement().satisfies(e -> {
            assertThat(e.eventId()).isEqualTo(first.eventId()); assertThat(e.attempts()).isEqualTo(2);
        });
    }

    @Test void failedProjectionRollsBackInboxMarker() {
        var first = payments.submit("bad-event",new IntentRequest(100,"BRL")).intent();
        db.update("INSERT INTO payment_projection(payment_id,amount_minor,currency) VALUES (?,?,?)",first.id(),100,"BRL");
        var event = outbox.claim().get(0);
        assertThatThrownBy(() -> projection.apply(event.payload())).isInstanceOf(DuplicateKeyException.class);
        assertThat(count("event_inbox")).isZero(); // no false acknowledgment
        db.update("DELETE FROM payment_projection WHERE payment_id=?",first.id());
        assertThat(projection.apply(event.payload())).isTrue();
    }
}
