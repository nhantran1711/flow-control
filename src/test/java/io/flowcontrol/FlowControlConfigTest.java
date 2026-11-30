package io.flowcontrol;

import static org.junit.jupiter.api.Assertions.assertEquals;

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
