package io.flowcontrol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.flowcontrol.FlowControlConfig.ProviderSpec;
import io.flowcontrol.routing.Router;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class FlowControlConfigTest {

    private static final Duration TIMEOUT = Duration.ofMillis(250);

    private final ProviderSpec a = new ProviderSpec("provider-a", 500, Duration.ofMillis(80), 0.001, 2.9);
    private final ProviderSpec b = new ProviderSpec("provider-b", 300, Duration.ofMillis(120), 0.005, 2.5);

    // Fed at 90% of capacity, so A gets 450/s and B 270/s
    @Test
    void queueRateHoldsBackTenPercent() {
        assertEquals(450, a.queueRatePerSecond());
        assertEquals(270, b.queueRatePerSecond());
    }

    // Little's law: what it can hold = rate x latency (being worked on) + rate x slack (waiting in line)
    @Test
    void slotsAreWorkingPlusWaiting() {
        assertEquals(77, a.slots(TIMEOUT)); // 450 x 0.08 = 36, plus 450 x (0.25 - 0.16) = 40.5
        assertEquals(35, b.slots(TIMEOUT)); // 270 x 0.12 = 32.4, plus 270 x (0.25 - 0.24) = 2.7
    }

    // With no slack there's no line, so only the working part counts
    @Test
    void noSlackMeansNoWaitingSlots() {
        assertEquals(36, a.slots(Duration.ofMillis(160))); // timeout = service time
    }

    private final FlowControlConfig.Retry retry = new FlowControlConfig.Retry(2, Duration.ofMillis(10), Duration.ofMillis(50), 100);

    // Backoff doubles each retry: the cap is 10, 20, 40 ms, then stays at the 50 ms maximum
    @Test
    void backoffDoublesUpToTheMaximum() {
        assertEquals(Duration.ofMillis(10), retry.delay(0, 1.0));
        assertEquals(Duration.ofMillis(20), retry.delay(1, 1.0));
        assertEquals(Duration.ofMillis(40), retry.delay(2, 1.0));
        assertEquals(Duration.ofMillis(50), retry.delay(3, 1.0));
        assertEquals(Duration.ofMillis(50), retry.delay(40, 1.0), "no overflow however many retries");
    }

    // Jitter: the wait is somewhere between half the cap and the cap, so retries don't all land at once
    @Test
    void jitterSpreadsTheWaitBetweenHalfAndFull() {
        assertEquals(Duration.ofMillis(10), retry.delay(1, 0.0));
        assertEquals(Duration.ofMillis(15), retry.delay(1, 0.5));
        assertEquals(Duration.ofMillis(20), retry.delay(1, 1.0));
    }

    // Settings that make no sense are refused
    @Test
    void rejectsImpossibleRetrySettings() {
        assertThrows(IllegalArgumentException.class, () -> new FlowControlConfig.Retry(-1, Duration.ofMillis(10), Duration.ofMillis(50), 100));
        assertThrows(IllegalArgumentException.class, () -> new FlowControlConfig.Retry(1, Duration.ZERO, Duration.ofMillis(50), 100));
        assertThrows(IllegalArgumentException.class, () -> new FlowControlConfig.Retry(1, Duration.ofMillis(10), Duration.ofMillis(50), 0));
        assertThrows(IllegalArgumentException.class, () -> new FlowControlConfig.Retry(1, Duration.ofMillis(60), Duration.ofMillis(50), 100));
    }

    // Reconciliation waits 100 ms, then doubles, capped at 2 s
    @Test
    void reconcileIntervalsDoubleUpToTheMaximum() {
        FlowControlConfig.Reconcile r = FlowControlConfig.Reconcile.DEFAULT;

        assertEquals(Duration.ofMillis(100), r.interval(0));
        assertEquals(Duration.ofMillis(200), r.interval(1));
        assertEquals(Duration.ofMillis(1_600), r.interval(4));
        assertEquals(Duration.ofSeconds(2), r.interval(5));
        assertEquals(Duration.ofSeconds(2), r.interval(50), "no overflow");
    }

    // Load-aware routers are weighted by slots, the rest by rate
    @Test
    void weightSuitsTheRouter() {
        assertEquals(500, a.weightFor(Router.Strategy.SMOOTH_WEIGHTED, TIMEOUT));
        assertEquals(500, a.weightFor(Router.Strategy.ROUND_ROBIN, TIMEOUT));
        assertEquals(77, a.weightFor(Router.Strategy.LEAST_LOADED, TIMEOUT));
        assertEquals(77, a.weightFor(Router.Strategy.POWER_OF_TWO, TIMEOUT));
        assertEquals(77, a.weightFor(Router.Strategy.SCORED, TIMEOUT));
    }
}
