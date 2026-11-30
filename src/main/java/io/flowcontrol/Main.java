package io.flowcontrol;

import io.flowcontrol.FlowControlConfig.ProviderSpec;
import io.flowcontrol.FlowControlConfig.Retry;
import io.flowcontrol.FlowControlConfig.Settings;
import io.flowcontrol.control.Controller;
import io.flowcontrol.limit.CircuitBreaker;
import io.flowcontrol.engine.ChargeService;
import io.flowcontrol.engine.ChargeService.Charge;
import io.flowcontrol.limit.Priority;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import io.flowcontrol.provider.SimulatedProvider;
import io.flowcontrol.routing.Router;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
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
            new ProviderSpec("provider-a", 500, Duration.ofMillis(80), 0.001, 2.9),   // 99.9% reliable, 2.9% fee
            new ProviderSpec("provider-b", 300, Duration.ofMillis(120), 0.005, 2.5),  // 99.5% reliable, 2.5% fee
            new ProviderSpec("provider-c", 200, Duration.ofMillis(50), 0.0001, 3.1)); // 99.99% reliable, 3.1% fee

    // Every run lasts this long, half of each run's charges are batch, and each scenario is repeated this many times
    private static final Duration RUN = Duration.ofSeconds(3);
    private static final double BATCH_SHARE = 0.5;
    private static final int REPEATS = 3;

    // One charge's result, which provider it was sent to, and how urgent it was
    private record Routed(String providerId, Priority priority, ChargeResult result) {}

    // What happens to traffic over a provider's capacity: none (week 1), reject at 100% (step 11) or 90%, or week 2's queue + priority
    private enum Shedding { NONE, REJECT, REJECT_90, QUEUE }

    // One row of the benchmark: which router, how overload is handled, and how old the router's stats are (zero = live)
    // Circuit breakers: none, each deciding alone (step 25), or as one group that never opens them all (step 27b)
    private enum Breakers { NONE, ALONE, GROUP }

    private record Setup(String label, Router.Strategy routing, Shedding shedding, Duration statsAge, boolean spillover, Breakers breakers, Retry retry, boolean reconcile, boolean controller) {}

    // Step 26's retries (up to 2, waiting 5-10 ms then 10-20 ms) without a budget worth the name, and with step 27's 10% budget
    private static final Retry RETRIES = new Retry(2, Duration.ofMillis(10), Duration.ofMillis(50), 100);
    private static final Retry BUDGETED = new Retry(2, Duration.ofMillis(10), Duration.ofMillis(50), 0.1);

    // Week 4's full system, without and with the controller's local-vs-systemic detection (AIMD off, as in the server)
    private static final List<Setup> SETUPS = List.of(
            new Setup("week 4", Router.Strategy.SCORED, Shedding.QUEUE, Duration.ZERO, true, Breakers.GROUP, BUDGETED, true, false),
            new Setup("+ systemic mode", Router.Strategy.SCORED, Shedding.QUEUE, Duration.ZERO, true, Breakers.GROUP, BUDGETED, true, true));

    // A traffic pattern: how many charges should have arrived `elapsed` nanoseconds into the run
    private record Load(String name, LongUnaryOperator arrivedBy, List<Fault> faults) {

        Load(String name, LongUnaryOperator arrivedBy) {
            this(name, arrivedBy, List.of());
        }
    }

    // Trouble injected into one provider for part of the run: answers latencyFactor x slower and failureRate of charges failing
    private record Fault(String provider, Duration from, Duration until, double latencyFactor, double failureRate) {

        boolean activeAt(long elapsedNanos) {
            return elapsedNanos >= from.toNanos() && elapsedNanos < until.toNanos();
        }
    }

    // The providers can handle 1,000 req/s together
    private static final List<Load> LOADS = List.of(
            new Load("steady 900/s (fits on average)", e -> e * 900 / 1_000_000_000L),
            new Load("steady 2,000/s (2x overload)", e -> e * 2_000 / 1_000_000_000L),
            new Load("bursts: 450/s arriving in clumps every 200 ms", e -> (e / 200_000_000L + 1) * 90),
            new Load("spike: 600/s, then 3,000/s for 1 s, then 600/s", Main::spikeArrivals),
            new Load("900/s, B 4x slower from 1 s to 2 s", e -> e * 900 / 1_000_000_000L,
                    List.of(new Fault("provider-b", Duration.ofSeconds(1), Duration.ofSeconds(2), 4, 0.005))),
            new Load("900/s, C fails half its charges from 1 s to 2 s", e -> e * 900 / 1_000_000_000L,
                    List.of(new Fault("provider-c", Duration.ofSeconds(1), Duration.ofSeconds(2), 1, 0.5))),
            new Load("900/s, C stops answering (20x slower: every charge times out) from 1 s to 2 s", e -> e * 900 / 1_000_000_000L,
                    List.of(new Fault("provider-c", Duration.ofSeconds(1), Duration.ofSeconds(2), 20, 0.0001))),
            new Load("900/s, everyone is flaky: every provider fails 40% from 1 s to 2 s", e -> e * 900 / 1_000_000_000L,
                    List.of(new Fault("provider-a", Duration.ofSeconds(1), Duration.ofSeconds(2), 1, 0.4),
                            new Fault("provider-b", Duration.ofSeconds(1), Duration.ofSeconds(2), 1, 0.4),
                            new Fault("provider-c", Duration.ofSeconds(1), Duration.ofSeconds(2), 1, 0.4))),
            new Load("900/s, B flaps: fails everything for 200 ms, three times between 1 s and 2 s", e -> e * 900 / 1_000_000_000L,
                    List.of(new Fault("provider-b", Duration.ofMillis(1_000), Duration.ofMillis(1_200), 1, 1.0),
                            new Fault("provider-b", Duration.ofMillis(1_400), Duration.ofMillis(1_600), 1, 1.0),
                            new Fault("provider-b", Duration.ofMillis(1_800), Duration.ofMillis(2_000), 1, 1.0))));

    // What one run measured
    private record Metrics(double rejected, double failed, double unknown, double hidden, double p99, double checkoutRejected, double stillUnknown, double sendsPerCharge) {}

    public static void main(String[] args) throws Exception {
        System.out.printf("Timeout %d ms, %d s per run, %.0f%% batch, %d runs each: median (min-max)%n",
                TIMEOUT.toMillis(), RUN.toSeconds(), BATCH_SHARE * 100, REPEATS);

        // With arguments, only the loads whose name contains one of them, e.g. `Main flaky 2,000`
        List<Load> chosen = args.length == 0 ? LOADS
                : LOADS.stream().filter(l -> Arrays.stream(args).anyMatch(a -> l.name().contains(a))).toList();

        for (Load load : chosen) {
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
        CircuitBreaker.Group group = new CircuitBreaker.Group(); // only used by the grouped setup

        // With limits, each provider sits behind a token bucket at its capacity; excess is refused, or waits while there's time
        List<Router.Weighted> routes = new ArrayList<>();
        for (int i = 0; i < providers.size(); i++) {
            SimulatedProvider provider = providers.get(i);
            ProviderSpec spec = SPECS.get(i);
            Provider route = switch (setup.shedding()) {
                case NONE -> provider;
                case REJECT -> provider.limitedTo(spec.capacityPerSecond());
                case REJECT_90 -> provider.limitedTo(spec.queueRatePerSecond());
                case QUEUE -> provider.measured().queuedTo(spec.queueRatePerSecond(), TIMEOUT, spec.serviceTime()); // as in the server
            };
            Provider guardedRoute = switch (setup.breakers()) { // the breaker outside the queue, as in the server
                case NONE -> route;
                case ALONE -> route.guarded();
                case GROUP -> route.guarded(group);
            };
            Provider seen = setup.statsAge().isPositive() ? new StaleStats(guardedRoute, setup.statsAge()) : guardedRoute;
            routes.add(new Router.Weighted(seen, spec.weightFor(setup.routing(), TIMEOUT), spec.feePercent(), spec.meanLatency())); // as in the server
        }
        Router router = Router.create(setup.routing(), routes, TIMEOUT);

        // The real engine, so spillover and idempotency are part of what's measured; the API's own limits are set out of the way
        Settings settings = new Settings(TIMEOUT, MAX_QUEUE_WAIT, DECLINE_RATE, 1_000_000, 1_000_000, setup.routing(), setup.spillover(), setup.retry(), FlowControlConfig.Reconcile.DEFAULT, FlowControlConfig.ControllerSettings.OFF, SPECS);
        ChargeService service = new ChargeService(router, settings);

        // The control loop over the same providers, ticking every 100 ms during the run, as in the server
        List<Controller.Controlled> controlled = new ArrayList<>();
        for (int i = 0; i < routes.size(); i++) {
            controlled.add(new Controller.Controlled(routes.get(i).provider(), SPECS.get(i).meanLatency(), SPECS.get(i).capacityPerSecond()));
        }

        // The controller is ticking in the background; in systemic trouble it holds the breakers and pauses retries (AIMD off, as in the server)
        Controller controller = new Controller(controlled, false, List.of(group::hold, service::pauseRetries));
        ScheduledExecutorService ticker = Executors.newSingleThreadScheduledExecutor();

        if (setup.controller()) {
            ticker.scheduleWithFixedDelay(controller::tickNow, 100, 100, TimeUnit.MILLISECONDS);
        }

        List<Routed> routed;

        // Send the load, then close the providers to wait for any leftover work they were still doing after the caller gave up
        try {
            routed = sendLoad(service, load, providers);
        } finally {
            ticker.shutdownNow();
            providers.forEach(SimulatedProvider::close);
        }

        // Every provider has finished now; with the reconciler on, let it look everything up once (as if 5 s had passed)
        if (setup.reconcile()) {
            service.reconcile(System.nanoTime() + Duration.ofSeconds(5).toNanos());
        }
        return measure(providers, routed, service.openUnknowns());
    }

    // Sizes a provider from its capacity with Little's law (A: 40 workers, line of 100)
    private static SimulatedProvider newProvider(ProviderSpec spec) {
        return SimulatedProvider.withCapacity(spec.id(), spec.capacityPerSecond(), spec.meanLatency(), spec.failureRate(), DECLINE_RATE, MAX_QUEUE_WAIT);
    }

    // Send charges on the load's schedule for one run, letting the router pick each one's provider
    private static List<Routed> sendLoad(ChargeService service, Load load, List<SimulatedProvider> providers) throws Exception {
        List<Future<Routed>> futures = new ArrayList<>();
        Set<SimulatedProvider> degraded = new HashSet<>();

        // Use a virtual thread executor so that we can have many threads without using many OS threads
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            long start = System.nanoTime();

            for (long elapsed = 0; elapsed < RUN.toNanos(); elapsed = System.nanoTime() - start) {

                // Catch up to the schedule, then check again in about a millisecond
                applyFaults(load, providers, degraded, elapsed);
                long due = load.arrivedBy().applyAsLong(elapsed);
                while (futures.size() < due) {
                    Priority priority = ThreadLocalRandom.current().nextDouble() < BATCH_SHARE ? Priority.BATCH : Priority.INTERACTIVE;

                    // The service picks on the charge's own thread, just before charging, as the server does
                    futures.add(executor.submit(() -> {
                        Charge charge = service.charge("bench", UUID.randomUUID().toString(), 1_000, priority); // a new payment, $10.00
                        return new Routed(charge.provider(), priority, new ChargeResult(charge.outcome(), charge.reference(), charge.latency()));
                    }));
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

    // Puts each provider in the condition its faults call for at this moment; `degraded` remembers who to put back to normal
    private static void applyFaults(Load load, List<SimulatedProvider> providers, Set<SimulatedProvider> degraded, long elapsedNanos) {
        for (SimulatedProvider provider : providers) {
            Fault active = load.faults().stream()
                    .filter(f -> f.provider().equals(provider.getId()) && f.activeAt(elapsedNanos))
                    .findFirst().orElse(null);
            if (active != null && degraded.add(provider)) {
                provider.degrade(active.latencyFactor(), active.failureRate()); // the fault starts
            } else if (active == null && degraded.remove(provider)) {
                provider.recover();                                              // the fault ends
            }
        }
    }

    // 600/s for the first second, 3,000/s for the next, then 600/s again
    private static long spikeArrivals(long elapsedNanos) {
        double s = elapsedNanos / 1e9;
        double arrived = s < 1 ? 600 * s : s < 2 ? 600 + 3_000 * (s - 1) : 3_600 + 600 * (s - 2);
        return (long) arrived;
    }

    // Compares what the caller saw with what the providers' books say actually happened
    private static Metrics measure(List<SimulatedProvider> providers, List<Routed> routed, int stillUnknown) {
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
                percent(counts.getOrDefault(ChargeOutcome.FAILED, 0), total),
                percent(counts.getOrDefault(ChargeOutcome.UNKNOWN, 0), total),
                hidden,
                percentileMillis(answered, 0.99),
                rejectedPercent(routed, Priority.INTERACTIVE),
                stillUnknown, // UNKNOWNs nobody has settled: without the reconciler, all of them until a client asks
                // How many requests reached a provider per charge: 1.0 = no retries or spillover; above that is amplification
                total == 0 ? 0 : (double) providers.stream().mapToInt(SimulatedProvider::requestsReceived).sum() / total);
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
        System.out.printf("  %-16s %-20s %-18s %-20s %-16s %-14s %-20s %-20s %s%n",
                "", "rejected", "failed", "UNKNOWN", "hidden charges", "P99 ms", "checkout rejected", "still unknown", "sends/charge");

        for (Setup setup : SETUPS) {
            List<Metrics> runs = results.get(setup);
            System.out.printf("  %-16s %-20s %-18s %-20s %-16s %-14s %-20s %-20s %s%n", setup.label(),
                    spread(runs, Metrics::rejected, "%.1f%%"), spread(runs, Metrics::failed, "%.1f%%"), spread(runs, Metrics::unknown, "%.1f%%"),
                    spread(runs, Metrics::hidden, "%,.0f"), spread(runs, Metrics::p99, "%.0f"),
                    spread(runs, Metrics::checkoutRejected, "%.1f%%"), spread(runs, Metrics::stillUnknown, "%.0f"), spread(runs, Metrics::sendsPerCharge, "%.2f"));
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

    // Shows routers a provider's stats as they were up to `age` ago, the way a shared snapshot would; everything else passes straight through
    private static final class StaleStats implements Provider {
        private final Provider delegate;
        private final long ageNanos;
        private Stats snapshot = Stats.NONE;
        private long takenAt = Long.MIN_VALUE;

        StaleStats(Provider delegate, Duration age) {
            this.delegate = delegate;
            this.ageNanos = age.toNanos();
        }

        @Override public String getId() { return delegate.getId(); }
        @Override public ChargeResult charge(String key, long amountCents, Duration timeout) throws InterruptedException {
            return delegate.charge(key, amountCents, timeout);
        }
        @Override public ChargeResult charge(String key, long amountCents, Duration timeout, Priority priority) throws InterruptedException {
            return delegate.charge(key, amountCents, timeout, priority);
        }
        @Override public Optional<ChargeResult> lookup(String key) { return delegate.lookup(key); }
        @Override public void close() { delegate.close(); }

        @Override
        public synchronized Stats stats() {
            long now = System.nanoTime();
            if (now - takenAt >= ageNanos) {
                snapshot = delegate.stats();
                takenAt = now;
            }
            return snapshot;
        }
    }

    // Nearest-rank percentile of sorted latencies in milliseconds, or 0 if there are none
    private static double percentileMillis(List<Duration> sorted, double p) {
        if (sorted.isEmpty()) return 0;
        int rank = (int) Math.ceil(p * sorted.size()); // 1-based position in the sorted list
        return sorted.get(Math.max(rank, 1) - 1).toMillis();
    }
}
