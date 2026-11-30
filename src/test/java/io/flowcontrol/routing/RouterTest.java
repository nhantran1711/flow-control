package io.flowcontrol.routing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.flowcontrol.provider.CapacityGate;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import io.flowcontrol.provider.SimulatedProvider;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.LongAdder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class RouterTest {

    private final SimulatedProvider a = provider("a");
    private final SimulatedProvider b = provider("b");
    private final SimulatedProvider c = provider("c");

    @AfterEach
    void closeProviders() {
        List.of(a, b, c).forEach(SimulatedProvider::close);
    }

    // Round robin hands out turns in order and wraps around: A, B, C, A, B, C
    @Test
    void roundRobinTakesTurnsInOrder() {
        Router router = Router.roundRobin(List.of(a, b, c));

        for (SimulatedProvider expected : List.of(a, b, c, a, b, c)) {
            assertSame(expected, router.pick());
        }
    }

    // With nobody to route to, the router refuses to be built instead of failing on the first charge
    @Test
    void roundRobinNeedsAtLeastOneProvider() {
        assertThrows(IllegalArgumentException.class, () -> Router.roundRobin(List.of()));
    }

    // The router keeps its own copy, so changing the caller's list afterwards doesn't change the turns
    @Test
    void roundRobinIgnoresLaterChangesToTheList() {

        List<SimulatedProvider> providers = new ArrayList<>(List.of(a, b));
        Router router = Router.roundRobin(providers);
        providers.add(c);

        // The router only sees the two providers it was given when it was built, not the later addition
        for (SimulatedProvider expected : List.of(a, b, a, b)) {
            assertSame(expected, router.pick());
        }
    }

    // Under many threads at once no turn is lost or repeated, so every provider gets exactly its share
    @Test
    void roundRobinIsFairUnderConcurrency() {
        Router router = Router.roundRobin(List.of(a, b, c));
        int picksPerProvider = 10_000;
        Map<Provider, LongAdder> counts = new ConcurrentHashMap<>();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 3 * picksPerProvider; i++) {
                executor.submit(() -> counts.computeIfAbsent(router.pick(), p -> new LongAdder()).increment());
            }
        } // closing waits for every pick

        for (SimulatedProvider provider : List.of(a, b, c)) {
            assertEquals(picksPerProvider, counts.get(provider).sum(), provider.getId());
        }
    }

    // Capacities 500, 300 and 200: a 5:3:2 split
    private List<Router.Weighted> weighted() {
        return List.of(new Router.Weighted(a, 500), new Router.Weighted(b, 300), new Router.Weighted(c, 200));
    }

    // Random picks every provider about equally often over many picks
    @Test
    void randomIsEqualOnAverage() {
        Map<Provider, Integer> counts = count(Router.random(List.of(a, b, c)), 30_000);

        for (Provider provider : List.of(a, b, c)) {
            assertTrue(Math.abs(counts.get(provider) - 10_000) < 500, provider.getId() + " got " + counts.get(provider));
        }
    }

    // Weighted random follows the weights on average: about 50%, 30% and 20%
    @Test
    void weightedRandomFollowsTheWeights() {
        Map<Provider, Integer> counts = count(Router.weightedRandom(weighted()), 100_000);

        assertTrue(Math.abs(counts.get(a) - 50_000) < 1_500, "a got " + counts.get(a));
        assertTrue(Math.abs(counts.get(b) - 30_000) < 1_500, "b got " + counts.get(b));
        assertTrue(Math.abs(counts.get(c) - 20_000) < 1_500, "c got " + counts.get(c));
    }

    // Small weights expose an off-by-one in the ranges that big ones hide (1 ticket in 1,000 is invisible; 1 in 2 is not)
    @Test
    void weightedRandomIsFairWithSmallWeights() {
        Map<Provider, Integer> counts = count(Router.weightedRandom(List.of(new Router.Weighted(a, 1), new Router.Weighted(b, 1))), 10_000);

        assertTrue(Math.abs(counts.getOrDefault(a, 0) - 5_000) < 400, "a got " + counts.getOrDefault(a, 0));
        assertTrue(Math.abs(counts.getOrDefault(b, 0) - 5_000) < 400, "b got " + counts.getOrDefault(b, 0));
    }

    // Smooth weighted gives exact shares in every run of 10 picks, not just on average
    @Test
    void smoothWeightedIsExactInEveryCycle() {
        Router router = Router.smoothWeighted(weighted());

        for (int cycle = 0; cycle < 100; cycle++) {
            Map<Provider, Integer> counts = count(router, 10);
            assertEquals(5, counts.get(a));
            assertEquals(3, counts.get(b));
            assertEquals(2, counts.get(c));
        }
    }

    // ...and spread out: the 5 picks of A are interleaved with B and C, never more than two in a row
    @Test
    void smoothWeightedSpreadsPicksOut() {
        Router router = Router.smoothWeighted(weighted());

        List<String> sequence = new ArrayList<>();
        for (int i = 0; i < 10; i++) sequence.add(router.pick().getId());

        assertEquals(List.of("a", "b", "c", "a", "a", "b", "a", "c", "b", "a"), sequence);
    }

    // Weighted random, by contrast, often gives one provider long runs by chance
    @Test
    void weightedRandomHasRandomRuns() {
        Router router = Router.weightedRandom(weighted());

        int longestRun = 0, run = 0;
        Provider previous = null;
        for (int i = 0; i < 10_000; i++) {
            Provider picked = router.pick();
            run = picked == previous ? run + 1 : 1;
            longestRun = Math.max(longestRun, run);
            previous = picked;
        }
        assertTrue(longestRun >= 8, "at 50%, a run of 8+ in 10,000 picks is near-certain; was " + longestRun);
    }

    // Under many threads at once smooth weighted still gives exact shares, since every pick is one atomic step
    @Test
    void smoothWeightedIsExactUnderConcurrency() {
        Router router = Router.smoothWeighted(weighted());
        Map<Provider, LongAdder> counts = new ConcurrentHashMap<>();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 30_000; i++) {
                executor.submit(() -> counts.computeIfAbsent(router.pick(), p -> new LongAdder()).increment());
            }
        }
        assertEquals(15_000, counts.get(a).sum());
        assertEquals(9_000, counts.get(b).sum());
        assertEquals(6_000, counts.get(c).sum());
    }

    // Each config strategy builds the router that behaves like it; round robin and random ignore the weights
    @Test
    void strategyBuildsTheMatchingRouter() {
        Router roundRobin = Router.create(Router.Strategy.ROUND_ROBIN, weighted());
        assertEquals(List.of(a, b, c), List.of(roundRobin.pick(), roundRobin.pick(), roundRobin.pick()));

        Router smooth = Router.create(Router.Strategy.SMOOTH_WEIGHTED, weighted());
        List<String> sequence = new ArrayList<>();
        for (int i = 0; i < 10; i++) sequence.add(smooth.pick().getId());
        assertEquals(List.of("a", "b", "c", "a", "a", "b", "a", "c", "b", "a"), sequence);

        int weightedShare = count(Router.create(Router.Strategy.WEIGHTED_RANDOM, weighted()), 30_000).get(a);
        assertTrue(Math.abs(weightedShare - 15_000) < 900, "weighted random gives a about half, got " + weightedShare);

        int randomShare = count(Router.create(Router.Strategy.RANDOM, weighted()), 30_000).get(a);
        assertTrue(Math.abs(randomShare - 10_000) < 600, "random gives a about a third, got " + randomShare);
    }

    // A weight below one could never be picked, and no providers can't be routed to: both are config errors
    @Test
    void rejectsImpossibleWeightsAndEmptyLists() {
        assertThrows(IllegalArgumentException.class, () -> new Router.Weighted(a, 0));
        assertThrows(IllegalArgumentException.class, () -> Router.weightedRandom(List.of()));
        assertThrows(IllegalArgumentException.class, () -> Router.smoothWeighted(List.of()));
        assertThrows(IllegalArgumentException.class, () -> Router.random(List.of()));
    }

    // Least loaded picks the provider with the lowest (in flight + queued + 1) / weight
    @Test
    void leastLoadedPicksTheLeastBusy() {
        Loaded x = new Loaded("x", 9, 0), y = new Loaded("y", 2, 0), z = new Loaded("z", 5, 0);

        assertSame(y, Router.leastLoaded(List.of(new Router.Weighted(x, 1), new Router.Weighted(y, 1), new Router.Weighted(z, 1))).pick());
    }

    // Requests waiting in our queue are load too: a provider with nothing in flight but a long line isn't idle
    @Test
    void leastLoadedCountsTheQueue() {
        Loaded idleButQueued = new Loaded("queued", 0, 50), busy = new Loaded("busy", 10, 0);

        assertSame(busy, Router.leastLoaded(List.of(new Router.Weighted(idleButQueued, 1), new Router.Weighted(busy, 1))).pick());
    }

    // Load is relative to size: 10 in flight on a provider of weight 500 is lighter than 5 on one of weight 200
    @Test
    void leastLoadedIsRelativeToWeight() {
        Loaded big = new Loaded("big", 10, 0), small = new Loaded("small", 5, 0);

        assertSame(big, Router.leastLoaded(List.of(new Router.Weighted(big, 500), new Router.Weighted(small, 200))).pick()); // 11/500 < 6/200
    }

    // Power of two never picks the most loaded provider (it loses to whichever other one it's paired with), but uses all the others
    @Test
    void powerOfTwoNeverPicksTheWorst() {
        Loaded light = new Loaded("light", 1, 0), medium = new Loaded("medium", 5, 0), heavy = new Loaded("heavy", 20, 0);
        Router router = Router.powerOfTwo(List.of(new Router.Weighted(light, 1), new Router.Weighted(medium, 1), new Router.Weighted(heavy, 1)));

        Map<Provider, Integer> counts = count(router, 3_000);
        assertEquals(null, counts.get(heavy));
        assertTrue(counts.get(light) > 1_800, "light wins both pairs it's in (2 of 3), got " + counts.get(light));
        assertTrue(counts.get(medium) > 800, "medium wins the pair without light (1 of 3), got " + counts.get(medium));
    }

    // A provider that would refuse right now isn't chosen however light it looks: refusing fast must not attract traffic
    @Test
    void fullProviderIsNotABlackHole() {
        Loaded fastRefuser = new Loaded("refuser", 1, 3, true), busy = new Loaded("busy", 30, 20);
        List<Router.Weighted> both = List.of(new Router.Weighted(fastRefuser, 300), new Router.Weighted(busy, 500));

        assertSame(busy, Router.leastLoaded(both).pick());
        assertEquals(null, count(Router.powerOfTwo(both), 1_000).get(fastRefuser));
    }

    // When every provider is full, the least loaded still goes first rather than refusing outright here
    @Test
    void whenAllAreFullTheLeastLoadedStillGoes() {
        Loaded light = new Loaded("light", 1, 3, true), heavy = new Loaded("heavy", 30, 20, true);

        assertSame(light, Router.leastLoaded(List.of(new Router.Weighted(heavy, 1), new Router.Weighted(light, 1))).pick());
    }

    // With a single provider there's no choice to make, but it still works
    @Test
    void powerOfTwoWithOneProvider() {
        Loaded only = new Loaded("only", 3, 0);

        assertSame(only, Router.powerOfTwo(List.of(new Router.Weighted(only, 1))).pick());
    }

    // The queue's waiting count reaches the stats through the rate limit, so routers can see it
    @Test
    void rateLimitAddsItsQueueToTheStats() throws Exception {
        Loaded base = new Loaded("base", 2, 0);
        Provider queued = base.queuedTo(1, Duration.ofSeconds(5), Duration.ZERO); // burst 1, so the second charge waits

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            queued.charge("k1", 1_000, Duration.ofSeconds(5));
            executor.submit(() -> queued.charge("k2", 1_000, Duration.ofSeconds(5)));
            long deadline = System.nanoTime() + 5_000_000_000L;
            while (queued.stats().queued() != 1) {
                assertTrue(System.nanoTime() < deadline, "the second charge never queued");
                Thread.onSpinWait();
            }
            assertEquals(2, queued.stats().inFlight(), "in flight still comes from underneath");
        }
    }

    // The queue's "full" reaches the stats through the rate limit, so routers stop sending to a provider that would refuse
    @Test
    void rateLimitReportsAFullQueue() throws Exception {
        Provider queued = new Loaded("base", 0, 0).queuedTo(1, Duration.ofSeconds(1), Duration.ZERO); // burst 1, line of 1
        assertFalse(queued.stats().full());

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            queued.charge("k1", 1_000, Duration.ofSeconds(1)); // spends the token
            executor.submit(() -> queued.charge("k2", 1_000, Duration.ofSeconds(1))); // takes the only place in line
            long deadline = System.nanoTime() + 5_000_000_000L;
            while (queued.stats().queued() != 1) {
                assertTrue(System.nanoTime() < deadline, "the second charge never queued");
                Thread.onSpinWait();
            }
            assertTrue(queued.stats().full(), "no token and the line is full");
        }
    }

    private static Map<Provider, Integer> count(Router router, int picks) {
        Map<Provider, Integer> counts = new HashMap<>();
        for (int i = 0; i < picks; i++) counts.merge(router.pick(), 1, Integer::sum);
        return counts;
    }

    // A provider whose load a test sets directly; charges are answered at once
    private static final class Loaded implements Provider {
        private final String id;
        private final Stats stats;

        Loaded(String id, int inFlight, int queued) {
            this(id, inFlight, queued, false);
        }

        Loaded(String id, int inFlight, int queued, boolean full) {
            this.id = id;
            this.stats = new Stats(inFlight, queued, full, Duration.ZERO, 0, 0);
        }

        @Override public String getId() { return id; }
        @Override public ChargeResult charge(String key, long amountCents, Duration timeout) {
            return new ChargeResult(ChargeOutcome.APPROVED, "ref", Duration.ZERO);
        }
        @Override public Optional<ChargeResult> lookup(String key) { return Optional.empty(); }
        @Override public Stats stats() { return stats; }
        @Override public void close() {}
    }

    // A provider is never charged here, so its sizes don't matter
    private static SimulatedProvider provider(String id) {
        return new SimulatedProvider(id, Duration.ofMillis(50), 0, 0, new CapacityGate(1, 0, Duration.ZERO));
    }
}
