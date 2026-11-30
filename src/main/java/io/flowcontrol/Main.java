package io.flowcontrol;

import io.flowcontrol.FlowControlConfig.ProviderSpec;
import io.flowcontrol.limit.Priority;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import io.flowcontrol.provider.SimulatedProvider;
import io.flowcontrol.routing.Router;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;
import java.util.function.LongUnaryOperator;

/** The benchmark: each traffic pattern against each setup (router + overload handling), repeated to show how noisy the numbers are. */
public class Main {

    // How long the caller waits for a provider's answer before giving up
    private static final Duration TIMEOUT = Duration.ofMillis(250);

    // How long a request may wait in a provider's line for a free worker
    private static final Duration MAX_QUEUE_WAIT = Duration.ofMillis(200);

    // Every provider declines 2% of charges (the customer's bank says no)
    private static final double DECLINE_RATE = 0.02;

    // The three providers from the scenario: capacity, mean latency and failure rate (1 - reliability)
    private static final List<ProviderSpec> SPECS = List.of(
            new ProviderSpec("provider-a", 500, Duration.ofMillis(80), 0.001),   // 99.9% reliable
            new ProviderSpec("provider-b", 300, Duration.ofMillis(120), 0.005),  // 99.5% reliable
            new ProviderSpec("provider-c", 200, Duration.ofMillis(50), 0.0001)); // 99.99% reliable

    // Every run lasts this long, half of each run's charges are batch, and each scenario is repeated this many times
    private static final Duration RUN = Duration.ofSeconds(3);
    private static final double BATCH_SHARE = 0.5;
    private static final int REPEATS = 3;

    // One charge's result, which provider it was sent to, and how urgent it was
    private record Routed(Provider provider, Priority priority, ChargeResult result) {}

    // What happens to traffic over a provider's capacity: none (week 1), reject at 100% (step 11) or 90%, or week 2's queue + priority
    private enum Shedding { NONE, REJECT, REJECT_90, QUEUE }

    // One row of the benchmark: which router, and how overload is handled
    private record Setup(String label, Router.Strategy routing, Shedding shedding) {}

    // Week 1's baseline, then week 2's queue under each router, so only the router changes between those rows
    private static final List<Setup> SETUPS = List.of(
            new Setup("week 1: round robin, no limits", Router.Strategy.ROUND_ROBIN, Shedding.NONE),
            new Setup("round robin + queue", Router.Strategy.ROUND_ROBIN, Shedding.QUEUE),
            new Setup("random + queue", Router.Strategy.RANDOM, Shedding.QUEUE),
            new Setup("weighted random + queue", Router.Strategy.WEIGHTED_RANDOM, Shedding.QUEUE),
            new Setup("smooth weighted + queue", Router.Strategy.SMOOTH_WEIGHTED, Shedding.QUEUE));

    // A traffic pattern: how many charges should have arrived `elapsed` nanoseconds into the run
    private record Load(String name, LongUnaryOperator arrivedBy) {}

    // The providers can handle 1,000 req/s together
    private static final List<Load> LOADS = List.of(
            new Load("steady 900/s (fits on average)", e -> e * 900 / 1_000_000_000L),
            new Load("steady 2,000/s (2x overload)", e -> e * 2_000 / 1_000_000_000L),
            new Load("bursts: 450/s arriving in clumps every 200 ms", e -> (e / 200_000_000L + 1) * 90),
            new Load("spike: 600/s, then 3,000/s for 1 s, then 600/s", Main::spikeArrivals));

    // What one run measured
    private record Metrics(double rejected, double unknown, double hidden, double p99, double checkoutRejected, double batchRejected) {}

    public static void main(String[] args) throws Exception {
        System.out.printf("Timeout %d ms, %d s per run, %.0f%% batch, %d runs each: median (min-max)%n",
                TIMEOUT.toMillis(), RUN.toSeconds(), BATCH_SHARE * 100, REPEATS);

        for (Load load : LOADS) {
            Map<Setup, List<Metrics>> results = new LinkedHashMap<>();

            // Modes take turns within each repeat, so a slow moment on this machine doesn't all land on one mode
            for (int run = 0; run < REPEATS; run++) {
                for (Setup setup : SETUPS) {
                    results.computeIfAbsent(setup, s -> new ArrayList<>()).add(runLoad(load, setup));
                    System.err.print(".");
                }
            }
            System.err.println();
            printSummary(load, results);
        }
    }

    // Run one load through the setup's router against fresh providers, so their ledgers only hold this run
    private static Metrics runLoad(Load load, Setup setup) throws Exception {
        List<SimulatedProvider> providers = SPECS.stream().map(Main::newProvider).toList();

        // With limits, each provider sits behind a token bucket at its capacity; excess is refused, or waits while there's time
        List<Router.Weighted> routes = new ArrayList<>();
        for (int i = 0; i < providers.size(); i++) {
            SimulatedProvider provider = providers.get(i);
            ProviderSpec spec = SPECS.get(i);
            Provider route = switch (setup.shedding()) {
                case NONE -> provider;
                case REJECT -> provider.limitedTo(spec.capacityPerSecond());
                case REJECT_90 -> provider.limitedTo(spec.queueRatePerSecond());
                case QUEUE -> provider.queuedTo(spec.queueRatePerSecond(), TIMEOUT, spec.serviceTime());
            };
            routes.add(new Router.Weighted(route, spec.capacityPerSecond())); // weighted by capacity, as in the server
        }
        Router router = Router.create(setup.routing(), routes);

        List<Routed> routed;

        // Send the load, then close the providers to wait for any leftover work they were still doing after the caller gave up
        try {
            routed = sendLoad(router, load);
        } finally {
            providers.forEach(SimulatedProvider::close);
        }

        return measure(providers, routed);
    }

    // Sizes a provider from its capacity with Little's law (A: 40 workers, line of 100)
    private static SimulatedProvider newProvider(ProviderSpec spec) {
        return SimulatedProvider.withCapacity(spec.id(), spec.capacityPerSecond(), spec.meanLatency(), spec.failureRate(), DECLINE_RATE, MAX_QUEUE_WAIT);
    }

    // Send charges on the load's schedule for one run, letting the router pick each one's provider
    private static List<Routed> sendLoad(Router router, Load load) throws Exception {
        List<Future<Routed>> futures = new ArrayList<>();

        // Use a virtual thread executor so that we can have many threads without using many OS threads
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            long start = System.nanoTime();

            for (long elapsed = 0; elapsed < RUN.toNanos(); elapsed = System.nanoTime() - start) {

                // Catch up to the schedule, then check again in about a millisecond
                long due = load.arrivedBy().applyAsLong(elapsed);
                while (futures.size() < due) {
                    Provider provider = router.pick();
                    Priority priority = ThreadLocalRandom.current().nextDouble() < BATCH_SHARE ? Priority.BATCH : Priority.INTERACTIVE;
                    futures.add(executor.submit(
                            () -> new Routed(provider, priority, provider.charge(UUID.randomUUID().toString(), 1_000, TIMEOUT, priority)))); // a new payment, $10.00
                }
                Thread.sleep(1);
            }
        } // closing the executor waits for every caller to get an answer or give up

        List<Routed> routed = new ArrayList<>(futures.size());
        for (Future<Routed> future : futures) {
            routed.add(future.get());
        }
        return routed;
    }

    // 600/s for the first second, 3,000/s for the next, then 600/s again
    private static long spikeArrivals(long elapsedNanos) {
        double s = elapsedNanos / 1e9;
        double arrived = s < 1 ? 600 * s : s < 2 ? 600 + 3_000 * (s - 1) : 3_600 + 600 * (s - 2);
        return (long) arrived;
    }

    // Compares what the caller saw with what the providers' books say actually happened
    private static Metrics measure(List<SimulatedProvider> providers, List<Routed> routed) {
        Map<ChargeOutcome, Integer> counts = new EnumMap<>(ChargeOutcome.class);
        List<Duration> answered = new ArrayList<>();

        for (Routed r : routed) {
            ChargeOutcome outcome = r.result().outcome();
            counts.merge(outcome, 1, Integer::sum);

            // Only charges answered in time have a meaningful latency; rejected and UNKNOWN ones don't
            if (outcome != ChargeOutcome.REJECTED && outcome != ChargeOutcome.UNKNOWN) {
                answered.add(r.result().latency());
            }
        }
        answered.sort(null);

        // Approvals in the providers' books that the caller never heard about
        long ledgerApproved = providers.stream().mapToLong(p -> p.countInLedger(ChargeOutcome.APPROVED)).sum();
        long hidden = ledgerApproved - counts.getOrDefault(ChargeOutcome.APPROVED, 0);

        int total = routed.size();
        return new Metrics(
                percent(counts.getOrDefault(ChargeOutcome.REJECTED, 0), total),
                percent(counts.getOrDefault(ChargeOutcome.UNKNOWN, 0), total),
                hidden,
                percentileMillis(answered, 0.99),
                rejectedPercent(routed, Priority.INTERACTIVE),
                rejectedPercent(routed, Priority.BATCH));
    }

    // Share of this priority's charges that were rejected
    private static double rejectedPercent(List<Routed> routed, Priority priority) {
        List<Routed> mine = routed.stream().filter(r -> r.priority() == priority).toList();
        long rejected = mine.stream().filter(r -> r.result().outcome() == ChargeOutcome.REJECTED).count();
        return percent(rejected, mine.size());
    }

    // One table per load: a row per mode, each cell the median and the range over the repeats
    private static void printSummary(Load load, Map<Setup, List<Metrics>> results) {
        System.out.printf("%n== %s%n", load.name());
        System.out.printf("  %-31s %-20s %-18s %-20s %-16s %-20s %s%n",
                "", "rejected", "UNKNOWN", "hidden charges", "P99 ms", "checkout rejected", "batch rejected");

        for (Setup setup : SETUPS) {
            List<Metrics> runs = results.get(setup);
            System.out.printf("  %-31s %-20s %-18s %-20s %-16s %-20s %s%n", setup.label(),
                    spread(runs, Metrics::rejected, "%.1f%%"), spread(runs, Metrics::unknown, "%.1f%%"),
                    spread(runs, Metrics::hidden, "%,.0f"), spread(runs, Metrics::p99, "%.0f"),
                    spread(runs, Metrics::checkoutRejected, "%.1f%%"), spread(runs, Metrics::batchRejected, "%.1f%%"));
        }
    }

    // "median (min-max)" of one metric over the repeats
    private static String spread(List<Metrics> runs, Function<Metrics, Double> metric, String format) {
        List<Double> values = runs.stream().map(metric).sorted().toList();
        String median = String.format(format, values.get(values.size() / 2));
        return median + " (" + String.format(format, values.getFirst()) + "-" + String.format(format, values.getLast()) + ")";
    }

    private static double percent(long part, long whole) {
        return whole == 0 ? 0 : 100.0 * part / whole;
    }

    // Nearest-rank percentile of sorted latencies in milliseconds, or 0 if there are none
    private static double percentileMillis(List<Duration> sorted, double p) {
        if (sorted.isEmpty()) return 0;
        int rank = (int) Math.ceil(p * sorted.size()); // 1-based position in the sorted list
        return sorted.get(Math.max(rank, 1) - 1).toMillis();
    }
}
