package io.flowcontrol.routing;

import io.flowcontrol.provider.Provider;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Decides which provider handles the next charge.
 *
 * Callers only depend on this interface, so routing strategies can be swapped without changing them.
 * Implementations must be safe to call from many threads at once.
 */
@FunctionalInterface
public interface Router {

    /** Picks the provider for the next charge. */
    Provider pick();

    /** A provider and its share of the traffic, e.g. its capacity per second. */
    record Weighted(Provider provider, int weight) {

        public Weighted {
            if (weight < 1) {
                throw new IllegalArgumentException("weight must be at least 1, was " + weight + " for " + provider.getId());
            }
        }
    }

    /** The routers to choose from in config, e.g. {@code flowcontrol.routing: smooth-weighted}. */
    enum Strategy { ROUND_ROBIN, RANDOM, WEIGHTED_RANDOM, SMOOTH_WEIGHTED }

    // Builds the router for a strategy; the ones that ignore weights just use the providers
    static Router create(Strategy strategy, List<Weighted> providers) {
        List<Provider> plain = providers.stream().map(Weighted::provider).toList();
        return switch (strategy) {
            case ROUND_ROBIN -> roundRobin(plain);
            case RANDOM -> random(plain);
            case WEIGHTED_RANDOM -> weightedRandom(providers);
            case SMOOTH_WEIGHTED -> smoothWeighted(providers);
        };
    }

    /**
     * Takes turns: A, B, C, A, B, C... Every provider gets an equal share,
     * however big or busy it is.
     */
    static Router roundRobin(List<? extends Provider> providers) {

        // If providers is empty
        if (providers.isEmpty()) {
            throw new IllegalArgumentException("need at least one provider");
        }

        // Immutable copy of the list, so it's safe to share between threads
        List<Provider> turns = List.copyOf(providers); // immutable, so it's safe to share between threads
        AtomicLong next = new AtomicLong();                     // atomic, so two threads never get the same turn

        return () -> turns.get((int) (next.getAndIncrement() % turns.size()));
    }
}
