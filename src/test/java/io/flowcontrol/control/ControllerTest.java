package io.flowcontrol.control;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.flowcontrol.control.Controller.Decision;
import io.flowcontrol.control.Controller.ProviderView;
import io.flowcontrol.limit.TokenBucket;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class ControllerTest {

    private final Watched a = new Watched("a"), b = new Watched("b");
    private final Controller controller = new Controller(List.of(
            new Controller.Controlled(a, Duration.ofMillis(80), 500),
            new Controller.Controlled(b, Duration.ofMillis(120), 300)), true);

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
        a.stats = new Provider.Stats(7, 3, true, Duration.ofMillis(80), 0.25, 10, 0);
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

    // A tick with `samples` more charges measured than the last one, at this latency, `congested` of them timed out or refused
    private long total = 0, totalCongested = 0, clock = 0;

    private ProviderView tickA(int samples, long latencyMs, int congested) {
        total += samples;
        totalCongested += congested;
        a.stats = new Provider.Stats(0, 0, false, Duration.ofMillis(latencyMs), 0, total, totalCongested);
        clock += ms(100);
        return controller.tick(clock).providers().getFirst();
    }

    // Healthy: the rate grows by 2% of capacity a tick (500/s → +10), up to capacity, and reaching it is logged
    @Test
    void healthyRaisesTheRateUpToCapacity() {
        a.bucket = new TokenBucket(450, 45);

        assertEquals(460, tickA(50, 80, 0).rate(), 1e-9);
        for (int i = 0; i < 10; i++) tickA(50, 80, 0);
        assertEquals(500, a.bucket.ratePerSecond(), 1e-9, "never above configured capacity");
        assertTrue(controller.decisions().getLast().change().contains("back to 500"));
    }

    // A step that would overshoot stops exactly at capacity: 495 + 10 is 500, not 505
    @Test
    void aRaiseNeverOvershootsCapacity() {
        a.bucket = new TokenBucket(495, 45);

        assertEquals(500, tickA(50, 80, 0).rate(), 1e-9);
    }

    // Latency above 1.5x normal cuts the rate to 85%, and the decision says why
    @Test
    void slowLatencyCutsTheRate() {
        a.bucket = new TokenBucket(450, 45);

        assertEquals(382.5, tickA(50, 160, 0).rate(), 1e-9);
        Decision cut = controller.decisions().getLast();
        assertTrue(cut.change().startsWith("rate 450 → 38"), cut.change());
        assertTrue(cut.reason().contains("2.0x normal"));
    }

    // After a cut it waits 3 ticks before cutting again: the averages need time to show whether the cut helped
    @Test
    void oneCutPerCoolDown() {
        a.bucket = new TokenBucket(450, 45);
        tickA(50, 160, 0);              // tick 1: cut to 382.5
        tickA(50, 160, 0);              // tick 2: still slow, but cooling down
        assertEquals(382.5, tickA(50, 160, 0).rate(), 1e-9, "tick 3: still cooling down");
        assertEquals(325.125, tickA(50, 160, 0).rate(), 1e-9, "tick 4: cut again");
    }

    // More than 5% of a tick's charges timing out or refused also counts as congestion
    @Test
    void timeoutsAndRefusalsCutTheRate() {
        a.bucket = new TokenBucket(450, 45);

        assertEquals(382.5, tickA(100, 80, 10).rate(), 1e-9);
        assertTrue(controller.decisions().getLast().reason().contains("10% timed out or refused"));
    }

    // A handful of charges is too few to judge by share: 3 of 3 timed out doesn't cut (latency still can)
    @Test
    void fewChargesAreTooFewToJudge() {
        a.bucket = new TokenBucket(450, 45);

        assertEquals(460, tickA(3, 80, 3).rate(), 1e-9);
    }

    // However bad it gets, the rate never drops below 10% of capacity: a bad reading can't switch a provider off
    @Test
    void neverBelowTheFloor() {
        a.bucket = new TokenBucket(450, 45);
        for (int i = 0; i < 60; i++) tickA(50, 400, 25);

        assertEquals(50, a.bucket.ratePerSecond(), 1e-9);
    }

    // Switched off (the server's default), it only observes: the rate stays as configured and nothing is logged
    @Test
    void observeOnlyLeavesRatesAlone() {
        Controller watching = new Controller(List.of(new Controller.Controlled(a, Duration.ofMillis(80), 500)), false);
        a.bucket = new TokenBucket(450, 45);
        a.stats = new Provider.Stats(0, 0, false, Duration.ofMillis(400), 0, 100, 50);

        assertEquals(450, watching.tick(ms(100)).providers().getFirst().rate(), 1e-9);
        assertEquals(450, a.bucket.ratePerSecond(), 1e-9);
        assertTrue(watching.decisions().isEmpty());
    }

    // A provider with no rate limit is observed but not adjusted
    @Test
    void noRateLimitMeansNothingToAdjust() {
        assertEquals(0, tickA(50, 400, 25).rate());
        assertTrue(controller.decisions().isEmpty());
    }

    // A (500/s) and B (300/s) with the given error rates; returns what the controller switched this tick, if anything
    private final List<Boolean> switches = new ArrayList<>();
    private final Controller watcher = new Controller(List.of(
            new Controller.Controlled(a, Duration.ofMillis(80), 500),
            new Controller.Controlled(b, Duration.ofMillis(120), 300)), false, List.of(switches::add));
    private long watchClock = 0;

    private boolean tickWith(double errorsA, double errorsB) {
        a.stats = new Provider.Stats(0, 0, false, Duration.ofMillis(80), errorsA, 100, 0);
        b.stats = new Provider.Stats(0, 0, false, Duration.ofMillis(120), errorsB, 100, 0);
        watchClock += ms(100);
        return watcher.tick(watchClock).systemic();
    }

    // B alone in trouble is 300 of 800 (37.5%): local, so nothing is switched however long it lasts
    @Test
    void oneProviderInTroubleIsLocal() {
        for (int i = 0; i < 10; i++) {
            assertEquals(false, tickWith(0, 0.4));
        }
        assertTrue(switches.isEmpty());
    }

    // Both in trouble (100% of capacity) for 2 ticks: systemic mode starts, the actions are switched on, and it's logged
    @Test
    void halfTheCapacityInTroubleIsSystemic() {
        assertEquals(false, tickWith(0.4, 0.4), "one tick isn't enough");
        assertEquals(true, tickWith(0.4, 0.4));
        assertEquals(List.of(true), switches);
        assertTrue(watcher.decisions().getLast().change().startsWith("systemic mode on"));
    }

    // Leaving takes 3 ticks under 25%: B still troubled (37.5%) keeps it on, then healthy ticks end it
    @Test
    void leavingNeedsAClearRecovery() {
        tickWith(0.4, 0.4);
        tickWith(0.4, 0.4);
        assertEquals(true, tickWith(0, 0.4), "37.5% isn't under 25%: still systemic");
        assertEquals(true, tickWith(0, 0));
        assertEquals(true, tickWith(0, 0));
        assertEquals(false, tickWith(0, 0), "the 3rd healthy tick ends it");
        assertEquals(List.of(true, false), switches);
    }

    // One noisy tick doesn't count: the streak restarts, so trouble must be steady to switch
    @Test
    void aSingleBadTickDoesNotSwitch() {
        tickWith(0.4, 0.4);
        tickWith(0, 0);
        assertEquals(false, tickWith(0.4, 0.4));
        assertTrue(switches.isEmpty());
    }

    // Slowness counts as trouble too: A at 2x normal with B fine is 62.5% of capacity
    @Test
    void slownessCountsAsTrouble() {
        a.stats = new Provider.Stats(0, 0, false, Duration.ofMillis(160), 0, 100, 0);
        b.stats = new Provider.Stats(0, 0, false, Duration.ofMillis(120), 0, 100, 0);
        watcher.tick(ms(100));
        assertTrue(watcher.tick(ms(200)).systemic());
        assertTrue(watcher.latest().providers().getFirst().troubled());
    }

    private static long ms(long millis) {
        return TimeUnit.MILLISECONDS.toNanos(millis);
    }

    private static Provider.Stats stats(int inFlight, int queued, long latencyMs, double errorRate, long samples) {
        return new Provider.Stats(inFlight, queued, false, Duration.ofMillis(latencyMs), errorRate, samples, 0);
    }

    // A provider whose stats the test sets directly
    private static final class Watched implements Provider {
        private final String id;
        private Stats stats = Stats.NONE;
        private TokenBucket bucket; // the rate limit the controller adjusts, if any

        Watched(String id) {
            this.id = id;
        }

        @Override public String getId() { return id; }
        @Override public ChargeResult charge(String key, long amountCents, Duration timeout) {
            return new ChargeResult(ChargeOutcome.APPROVED, "ref", Duration.ZERO);
        }
        @Override public Optional<ChargeResult> lookup(String key) { 
            return Optional.empty(); 
        }
        @Override public Stats stats() { 
            return stats; 
        }
        @Override public Optional<TokenBucket> rateLimit() { 
            return Optional.ofNullable(bucket); 
        }
        
        @Override public void close() {}
    }
}
