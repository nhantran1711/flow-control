package io.flowcontrol.routing;

import io.flowcontrol.provider.Provider;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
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

    // Any provider, equally likely each time: equal shares on average, but with random clumps
    static Router random(List<? extends Provider> providers) {
        List<Provider> choices = copyOfNonEmpty(providers);
        return () -> choices.get(ThreadLocalRandom.current().nextInt(choices.size()));
    }

    // Random in proportion to weight: right on average, but a provider can get several in a row by chance
    static Router weightedRandom(List<Weighted> providers) {
        List<Weighted> choices = copyOfNonEmpty(providers);

        // Running totals, e.g. weights 5, 3, 2 → 5, 8, 10; a random number below 10 lands in one provider's range
        int[] upTo = new int[choices.size()];
        int total = 0;
        for (int i = 0; i < choices.size(); i++) {
            total += choices.get(i).weight();
            upTo[i] = total;
        }
        int sum = total;

        return () -> {
            int ticket = ThreadLocalRandom.current().nextInt(sum);
            int found = Arrays.binarySearch(upTo, ticket + 1); // the first range whose end is above the ticket
            return choices.get(found >= 0 ? found : -found - 1).provider();
        };
    }

    // nginx's smooth weighted round robin: exact shares, spread out evenly (5:3:2 interleaves A, B and C instead of A A A A A B B B C C)
    static Router smoothWeighted(List<Weighted> providers) {
        List<Weighted> choices = copyOfNonEmpty(providers);
        int total = choices.stream().mapToInt(Weighted::weight).sum();
        int[] current = new int[choices.size()];

        return () -> {
            synchronized (current) {
                // Everyone gains their weight; the one furthest ahead goes, and pays back the total
                int best = 0;
                for (int i = 0; i < current.length; i++) {
                    current[i] += choices.get(i).weight();
                    if (current[i] > current[best]) {
                        best = i;
                    }
                }
                current[best] -= total;
                return choices.get(best).provider();
            }
        };
    }

    private static <T> List<T> copyOfNonEmpty(List<? extends T> items) {
        if (items.isEmpty()) {
            throw new IllegalArgumentException("need at least one provider");
        }
        return List.copyOf(items);
    }
}
