package io.flowcontrol.routing;

import io.flowcontrol.provider.Provider;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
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

    // For spillover: a provider not tried yet, or null if picking a few more times only finds tried ones (cheap, and works for every router)
    default Provider pickOther(Set<Provider> tried) {
        for (int i = 0; i < 10; i++) {
            Provider candidate = pick();
            if (!tried.contains(candidate)) {
                return candidate;
            }
        }
        return null;
    }

    /** A provider, its share of the traffic (e.g. its capacity per second), what it charges per payment, and its normal latency when healthy. */
    record Weighted(Provider provider, int weight, double feePercent, Duration normalLatency) {

        public Weighted {
            if (weight < 1) {
                throw new IllegalArgumentException("weight must be at least 1, was " + weight + " for " + provider.getId());
            }
            if (feePercent < 0) {
                throw new IllegalArgumentException("fee cannot be negative for " + provider.getId());
            }
        }

        // For routers that don't care about cost or latency
        public Weighted(Provider provider, int weight) {
            this(provider, weight, 0, Duration.ZERO);
        }
    }

    /** How much each part of the score counts; each part is a plain number of about 0 to 1, so the weights compare like with like. */
    record ScoreWeights(double latency, double errors, double cost, double congestion) {

        // Errors count 4x, so a provider failing half its charges (2.0) loses even to a healthy one that's nearly full (congestion ≈ 1)
        public static final ScoreWeights DEFAULT = new ScoreWeights(1, 4, 0.5, 1);
    }


    /** The routers to choose from in config, e.g. {@code flowcontrol.routing: smooth-weighted}. */
    enum Strategy {
        ROUND_ROBIN, RANDOM, WEIGHTED_RANDOM, SMOOTH_WEIGHTED, LEAST_LOADED, POWER_OF_TWO, SCORED;

        // Load-aware routers compare requests held, so their weight must be how many a provider can hold, not its rate
        public boolean loadAware() {
            return this == LEAST_LOADED || this == POWER_OF_TWO || this == SCORED;
        }
    }

    // Builds the router for a strategy; the ones that ignore weights just use the providers. The timeout scales latency in the score
    static Router create(Strategy strategy, List<Weighted> providers, Duration timeout) {
        List<Provider> plain = providers.stream().map(Weighted::provider).toList();
        return switch (strategy) {
            case ROUND_ROBIN -> roundRobin(plain);
            case RANDOM -> random(plain);
            case WEIGHTED_RANDOM -> weightedRandom(providers);
            case SMOOTH_WEIGHTED -> smoothWeighted(providers);
            case LEAST_LOADED -> leastLoaded(providers);
            case POWER_OF_TWO -> powerOfTwo(providers);
            case SCORED -> scored(providers, ScoreWeights.DEFAULT, timeout);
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

    // Checks every provider and picks the least loaded: reacts to load as it happens, but every router reading the same stale numbers picks the same one
    static Router leastLoaded(List<Weighted> providers) {
        List<Weighted> choices = copyOfNonEmpty(providers);
        return () -> {
            Weighted best = choices.getFirst();
            for (Weighted candidate : choices) {
                if (load(candidate) < load(best)) {
                    best = candidate;
                }
            }
            return best.provider();
        };
    }

    // Power of two choices: two providers at random, the less loaded one goes; almost as good as checking all, and it doesn't herd
    static Router powerOfTwo(List<Weighted> providers) {
        List<Weighted> choices = copyOfNonEmpty(providers);
        if (choices.size() == 1) {
            return () -> choices.getFirst().provider();
        }
        return () -> {
            ThreadLocalRandom random = ThreadLocalRandom.current();
            int first = random.nextInt(choices.size());
            int second = random.nextInt(choices.size() - 1);
            if (second >= first) {
                second++; // two different providers
            }
            Weighted x = choices.get(first), y = choices.get(second);
            return (load(x) <= load(y) ? x : y).provider();
        };
    }

    // Adaptive: two random providers, the lower score goes; 5% of picks explore at random so no provider's numbers go stale
    static Router scored(List<Weighted> providers, ScoreWeights weights, Duration timeout) {
        List<Weighted> choices = copyOfNonEmpty(providers);
        double maxFee = choices.stream().mapToDouble(Weighted::feePercent).max().orElse(0);
        double explore = 0.05; // share of picks that go to a random provider, so every provider keeps getting measured
        if (choices.size() == 1) {
            return () -> choices.getFirst().provider();
        }
        return () -> {
            ThreadLocalRandom random = ThreadLocalRandom.current();
            if (random.nextDouble() < explore) {
                return choices.get(random.nextInt(choices.size())).provider();
            }
            int first = random.nextInt(choices.size());
            int second = random.nextInt(choices.size() - 1);
            if (second >= first) {
                second++;
            }
            Weighted x = choices.get(first), y = choices.get(second);
            return (score(x, weights, timeout, maxFee) <= score(y, weights, timeout, maxFee) ? x : y).provider();
        };
    }

    // Lower is better: latency above its normal as a share of the timeout, error rate, fee relative to the dearest, and how full it is
    static double score(Weighted candidate, ScoreWeights weights, Duration timeout, double maxFee) {
        Provider.Stats stats = candidate.provider().stats();
        // Only slowness beyond its own normal counts: a healthy provider that's naturally slower meets its own standard (0 until measured)
        double latency = Math.max(0, stats.latency().toNanos() - candidate.normalLatency().toNanos()) / (double) timeout.toNanos();
        double cost = maxFee > 0 ? candidate.feePercent() / maxFee : 0;
        return weights.latency() * latency
                + weights.errors() * stats.errorRate()
                + weights.cost() * cost
                + weights.congestion() * load(candidate);
    }

    // How full a provider would be with one more request: (in flight + queued + 1) / weight, where weight = what it can hold.
    // One that would refuse it right now ranks after every one that wouldn't: refusing fast must not look idle (a "black hole")
    private static double load(Weighted candidate) {
        Provider.Stats stats = candidate.provider().stats();
        double relative = (stats.inFlight() + stats.queued() + 1.0) / candidate.weight();
        return stats.full() ? 1e9 + relative : relative; // 1e9 is far above any real load, so a full provider goes only when all are full
    }

    private static <T> List<T> copyOfNonEmpty(List<? extends T> items) {
        if (items.isEmpty()) {
            throw new IllegalArgumentException("need at least one provider");
        }
        return List.copyOf(items);
    }
}
