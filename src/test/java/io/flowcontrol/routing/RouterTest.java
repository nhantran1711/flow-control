package io.flowcontrol.routing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.flowcontrol.provider.CapacityGate;
import io.flowcontrol.provider.Provider;
import io.flowcontrol.provider.SimulatedProvider;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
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

    // A provider is never charged here, so its sizes don't matter
    private static SimulatedProvider provider(String id) {
        return new SimulatedProvider(id, Duration.ofMillis(50), 0, 0, new CapacityGate(1, 0, Duration.ZERO));
    }
}
