package io.flowcontrol.engine;

import io.flowcontrol.engine.ChargeService.Charge;
import io.flowcontrol.engine.ChargeService.IdempotencyConflict;
import io.flowcontrol.limit.Priority;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/** Batch charges through Kafka: the API publishes them (202), and the consumers of every instance charge them with the capacity left over. */
@Component
@ConditionalOnProperty(name = "flowcontrol.batch-queue", havingValue = "kafka")
public class BatchQueue {

    static final String TOPIC = "batch-charges";
    static final String EVENTS = "charge-events";
    static final String DEAD_LETTERS = "batch-charges-dlt";

    // How long a batch charge keeps trying while nothing gets charged; well under Kafka's 5 min poll limit, or the group would think we died
    private static final Duration GIVE_UP_AFTER = Duration.ofSeconds(30);
    private static final Duration FIRST_WAIT = Duration.ofMillis(100);
    private static final Duration MAX_WAIT = Duration.ofSeconds(2);
    private static final Duration SEND_TIMEOUT = Duration.ofSeconds(2);

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final Logger log = LoggerFactory.getLogger(BatchQueue.class);

    /** One queued charge, as it travels through the topic. */
    record BatchCharge(String merchant, String key, long amountCents) {}

    /** What happened to a batch charge, published to charge-events for whoever needs it (ledger, analytics, the merchant's webhook). */
    record Event(String merchant, String key, String outcome, String provider, String reference) {}

    private final KafkaTemplate<String, String> kafka;
    private final ChargeService charges;

    public BatchQueue(KafkaTemplate<String, String> kafka, ChargeService charges) {
        this.kafka = kafka;
        this.charges = charges;
    }

    // Partitions are how work is shared: each one is read by one consumer of the group, so 6 lets 2 instances x 3 consumers all work
    @Bean
    static NewTopic batchChargesTopic() {
        return TopicBuilder.name(TOPIC).partitions(6).replicas(1).build();
    }

    @Bean
    static NewTopic chargeEventsTopic() {
        return TopicBuilder.name(EVENTS).partitions(3).replicas(1).build();
    }

    @Bean
    static NewTopic deadLettersTopic() {
        return TopicBuilder.name(DEAD_LETTERS).partitions(1).replicas(1).build();
    }

    // True once Kafka has stored it (acks=all), so a 202 is never a lie; false if Kafka can't be reached in time. Keyed by merchant: one merchant's charges stay in order
    public boolean enqueue(String merchant, String key, long amountCents) throws InterruptedException {
        try {
            kafka.send(TOPIC, merchant, JSON.writeValueAsString(new BatchCharge(merchant, key, amountCents))).get(SEND_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (ExecutionException | TimeoutException | KafkaException e) {
            log.warn("Couldn't queue batch charge {} for {}: {}", key, merchant, e.toString());
            return false;
        }
    }

    // Up to max-poll-records at a time, charged side by side on virtual threads; returning commits their offsets, throwing gets them delivered again
    @KafkaListener(topics = TOPIC, groupId = "flowcontrol-batch", batch = "true", concurrency = "3")
    void consume(List<String> values) throws Exception {
        List<Future<?>> done = new ArrayList<>();
        try (ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor()) {
            for (String value : values) {
                done.add(workers.submit(() -> {
                    process(value);
                    return null;
                }));
            }
        } // closing waits for every charge in the batch
        for (Future<?> future : done) {
            future.get(); // one interrupted (shutting down): throw, so the batch isn't committed and comes back; replays are harmless
        }
    }

    // At least once + the idempotency key = charged once: a record delivered again finds its key and is only replayed
    private void process(String value) throws InterruptedException {
        BatchCharge charge;
        try {
            charge = JSON.readValue(value, BatchCharge.class);
        } catch (JacksonException e) {
            deadLetter(value, "unreadable: " + e.getOriginalMessage());
            return;
        }

        long start = System.nanoTime();
        Duration wait = FIRST_WAIT;
        while (true) {
            Charge result;
            try {
                result = charges.charge(charge.merchant(), charge.key(), charge.amountCents(), Priority.BATCH);
            } catch (IdempotencyConflict e) {
                if (e.reason() == IdempotencyConflict.Reason.IN_PROGRESS) {
                    return; // another delivery of the same record is charging it right now; its outcome is the one
                }
                deadLetter(value, e.getMessage()); // same key, different amount: a client bug for a person to look at
                return;
            }

            // Charged, declined, or UNKNOWN (the reconciler settles that): done with this record
            if (!result.outcome().nothingCharged()) {
                publish(charge, result);
                return;
            }

            // Nothing charged (no capacity, throttled, failed): wait and try again; this is how batch fills the spare capacity
            if (System.nanoTime() - start + wait.toNanos() > GIVE_UP_AFTER.toNanos()) {
                deadLetter(value, "nothing charged after " + GIVE_UP_AFTER.toSeconds() + " s, last " + result.outcome());
                return;
            }
            Thread.sleep(wait);
            wait = wait.multipliedBy(2).compareTo(MAX_WAIT) > 0 ? MAX_WAIT : wait.multipliedBy(2);
        }
    }

    // Fire and forget: losing an event never loses a charge, the record in Redis is the truth
    private void publish(BatchCharge charge, Charge result) {
        kafka.send(EVENTS, charge.merchant(), JSON.writeValueAsString(new Event(charge.merchant(), charge.key(), result.outcome().name(), result.provider(), result.reference())));
    }

    private void deadLetter(String value, String reason) {
        log.warn("Batch charge dead-lettered ({}): {}", reason, value);
        kafka.send(DEAD_LETTERS, JSON.writeValueAsString(Map.of("record", value, "reason", reason)));
    }
}
