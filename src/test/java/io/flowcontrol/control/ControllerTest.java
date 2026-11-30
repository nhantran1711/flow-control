package io.flowcontrol.control;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.flowcontrol.control.Controller.Decision;
import io.flowcontrol.control.Controller.ProviderView;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class ControllerTest {

    private final Watched a = new Watched("a"), b = new Watched("b");
    private final Controller controller = new Controller(List.of(
            new Controller.Controlled(a, Duration.ofMillis(80)),
            new Controller.Controlled(b, Duration.ofMillis(120))));

    // The first tick has nothing to compare with, so throughput starts at 0
    @Test
    void firstTickHasNoThroughputYet() {
        a.stats = stats(0, 0, 80, 0, 500);

        assertEquals(0, controller.tick(0).providers().getFirst().perSecond());
    }

    // Throughput is the charges measured between two ticks over the time between them: 50 in 100 ms is 500/s
    @Test
    void throughputComesFromTheChangeBetweenTicks() {
        a.stats = stats(0, 0, 80, 0, 1_000);
        controller.tick(0);
        a.stats = stats(0, 0, 80, 0, 1_050);

        assertEquals(500, controller.tick(ms(100)).providers().getFirst().perSecond(), 1e-9);
    }

    // Latency is judged against each provider's own normal: 160 ms is 2x normal for A, 120 ms is normal for B
    @Test
    void latencyIsAMultipleOfItsOwnNormal() {
        a.stats = stats(0, 0, 160, 0, 10);
        b.stats = stats(0, 0, 120, 0, 10);

        List<ProviderView> views = controller.tick(0).providers();
        assertEquals(2.0, views.get(0).latencyRatio(), 1e-9);
        assertEquals(1.0, views.get(1).latencyRatio(), 1e-9);
    }

    // A provider not measured yet is assumed normal, rather than "infinitely fast" (latency 0)
    @Test
    void unmeasuredProviderIsAssumedNormal() {
        a.stats = Provider.Stats.NONE;

        assertEquals(1.0, controller.tick(0).providers().getFirst().latencyRatio(), 1e-9);
    }

    // The snapshot carries errors and load through, and ticks count up
    @Test
    void snapshotCarriesErrorsAndLoad() {
        a.stats = new Provider.Stats(7, 3, true, Duration.ofMillis(80), 0.25, 10);
        controller.tick(0);
        ProviderView view = controller.tick(ms(100)).providers().getFirst();

        assertEquals(0.25, view.errorRate(), 1e-9);
        assertEquals(7, view.inFlight());
        assertEquals(3, view.queued());
        assertTrue(view.full());
        assertEquals(2, controller.latest().tick());
    }

    // The decision log keeps the newest 100, oldest first
    @Test
    void decisionLogKeepsTheNewest() {
        for (int i = 1; i <= 150; i++) {
            controller.log(new Decision(i, "a", "change " + i, "test"));
        }

        List<Decision> kept = controller.decisions();
        assertEquals(100, kept.size());
        assertEquals(51, kept.getFirst().tick());
        assertEquals(150, kept.getLast().tick());
    }

    private static long ms(long millis) {
        return TimeUnit.MILLISECONDS.toNanos(millis);
    }

    private static Provider.Stats stats(int inFlight, int queued, long latencyMs, double errorRate, long samples) {
        return new Provider.Stats(inFlight, queued, false, Duration.ofMillis(latencyMs), errorRate, samples);
    }

    // A provider whose stats the test sets directly
    private static final class Watched implements Provider {
        private final String id;
        private Stats stats = Stats.NONE;

        Watched(String id) {
            this.id = id;
        }

        @Override public String getId() { return id; }
        @Override public ChargeResult charge(String key, long amountCents, Duration timeout) {
            return new ChargeResult(ChargeOutcome.APPROVED, "ref", Duration.ZERO);
        }
        @Override public Optional<ChargeResult> lookup(String key) { return Optional.empty(); }
        @Override public Stats stats() { return stats; }
        @Override public void close() {}
    }
}
