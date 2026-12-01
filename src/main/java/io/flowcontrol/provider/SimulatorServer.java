package io.flowcontrol.provider;

import io.flowcontrol.FlowControlConfig.ProviderSpec;
import io.flowcontrol.FlowControlConfig.Settings;
import java.time.Duration;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** The simulated providers as their own HTTP service on :9090, so every FlowControl instance shares the same providers and ledgers. */
@SpringBootApplication
@Profile("simulator") // the FlowControl server scans this package too; only a simulator run loads it
@EnableConfigurationProperties(Settings.class)
public class SimulatorServer {

    public static void main(String[] args) {
        new SpringApplicationBuilder(SimulatorServer.class).profiles("simulator").properties("server.port=9090").run(args);
    }

    /** One provider's answer on the wire; the caller measures its own latency, this is the provider's. */
    public record Answer(ChargeOutcome outcome, String reference, long latencyMs) {

        static Answer of(ChargeResult result) {
            return new Answer(result.outcome(), result.reference(), result.latency().toMillis());
        }
    }

    public record ChargeRequest(long amountCents) {}

    /** Under /sim/{provider}: POST charges, GET lookups (key in the Idempotency-Key header, as keys may contain '/'), PUT/DELETE condition for faults. */
    @RestController
    @Profile("simulator")
    @RequestMapping("/sim")
    static class Api implements AutoCloseable {

        // The server waits this long at most; the real timeout is the caller's, who stops listening and calls it UNKNOWN
        private static final Duration SERVER_WAIT = Duration.ofSeconds(10);

        private final Map<String, SimulatedProvider> providers = new LinkedHashMap<>();

        Api(Settings settings) {
            for (ProviderSpec spec : settings.providers()) {
                providers.put(spec.id(), SimulatedProvider.withCapacity(spec.id(), spec.capacityPerSecond(), spec.meanLatency(), spec.failureRate(), settings.declineRate(), settings.maxQueueWait()));
            }
        }

        @PostMapping("/{provider}/charges")
        Answer charge(@PathVariable("provider") String id, @RequestHeader("Idempotency-Key") String key, @RequestBody ChargeRequest request) throws InterruptedException {
            return Answer.of(provider(id).charge(key, request.amountCents(), SERVER_WAIT));
        }

        @GetMapping("/{provider}/charges")
        ResponseEntity<Answer> lookup(@PathVariable("provider") String id, @RequestHeader("Idempotency-Key") String key) {
            return provider(id).lookup(key).map(Answer::of).map(ResponseEntity::ok).orElse(ResponseEntity.notFound().build());
        }

        // The provider's own books: finished charges by outcome, so a benchmark can count what was really charged
        @GetMapping("/{provider}/ledger")
        Map<ChargeOutcome, Long> ledger(@PathVariable("provider") String id) {
            Map<ChargeOutcome, Long> counts = new EnumMap<>(ChargeOutcome.class);
            for (ChargeOutcome outcome : ChargeOutcome.values()) {
                counts.put(outcome, provider(id).countInLedger(outcome));
            }
            return counts;
        }

        // Across all providers: keys approved more than once, counted beyond the first (must stay 0; step 44)
        @GetMapping("/double-charges")
        long doubleCharges() {
            return SimulatedProvider.doubleCharges(providers.values());
        }

        @PutMapping("/{provider}/condition")
        SimulatedProvider.Condition degrade(@PathVariable("provider") String id, @RequestBody SimulatedProvider.Condition condition) {
            provider(id).degrade(condition.latencyFactor(), condition.failureRate());
            return provider(id).condition();
        }

        @DeleteMapping("/{provider}/condition")
        SimulatedProvider.Condition recover(@PathVariable("provider") String id) {
            provider(id).recover();
            return provider(id).condition();
        }

        private SimulatedProvider provider(String id) {
            SimulatedProvider provider = providers.get(id);
            if (provider == null) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "no provider " + id);
            }
            return provider;
        }

        // Spring calls this at shutdown: charges still running finish, so the ledgers are complete
        @Override
        public void close() {
            providers.values().forEach(SimulatedProvider::close);
        }
    }
}
