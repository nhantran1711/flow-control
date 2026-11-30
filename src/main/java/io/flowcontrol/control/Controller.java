package io.flowcontrol.control;

import io.flowcontrol.limit.TokenBucket;
import io.flowcontrol.provider.Provider;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.function.Consumer;
import org.springframework.scheduling.annotation.Scheduled;

/** The control loop: every tick it observes each provider and (from step 32 on) decides and adjusts; every decision is logged. */
public class Controller {

    /** A provider under control, its latency when healthy (to judge "slower than normal"), and its configured capacity (the ceiling). */
    public record Controlled(Provider provider, Duration normalLatency, int capacityPerSecond) {}

    /** What one tick saw of one provider: throughput since the last tick, latency as a multiple of normal, errors, and load. */
    public record ProviderView(String id, double perSecond, double latencyRatio, double errorRate, int inFlight, int queued, boolean full, double rate, boolean troubled) {}

    /** One tick's view of every provider. */
    public record Snapshot(long tick, List<ProviderView> providers, boolean systemic) {

        public static final Snapshot NONE = new Snapshot(0, List.of(), false);
    }

    /** One thing the controller changed, and why, so its behaviour can always be explained. */
    public record Decision(long tick, String provider, String change, String reason) {}

    private static final int KEPT_DECISIONS = 100;

    // AIMD, as in TCP: congested → rate x 0.85 (at most once per 3 ticks, while the averages catch up); healthy → + 2% of capacity
    static final double CUT = 0.85; // 0.7 (TCP-like) cut too deep: the sawtooth averaged well below the fixed 90% (measured)
    static final double STEP = 0.02;
    static final double FLOOR = 0.1;           // never below 10% of capacity: a bad reading can't switch a provider off
    static final double SLOW = 1.5;            // latency above 1.5x its normal counts as congested
    static final double CONGESTED_SHARE = 0.05; // so does more than 5% of this tick's charges timing out or refused
    static final int COOL_DOWN_TICKS = 3;

    // Local or systemic: a provider is troubled when latency > 1.5x normal or errors > 25%; when troubled providers hold half
    // the capacity or more for 2 ticks, it's systemic; it ends only when they're under a quarter for 3 ticks (hysteresis)
    static final double TROUBLED_ERRORS = 0.25;
    static final double ENTER_SHARE = 0.5;
    static final double LEAVE_SHARE = 0.25;
    static final int ENTER_TICKS = 2;
    static final int LEAVE_TICKS = 3;

    private final List<Controlled> controlled;
    private final long[] lastSamples;
    private final long[] lastCongestion;
    private final long[] lastCutTick;
    private final boolean adaptiveRates;
    private final List<Consumer<Boolean>> onSystemic; // what to switch when systemic mode starts (true) or ends (false)
    private boolean systemic = false;
    private int streak = 0; // ticks in a row that point to switching mode
    private long lastTickAt = Long.MIN_VALUE;
    private long ticks = 0;
    private Snapshot latest = Snapshot.NONE;
    private final Deque<Decision> decisions = new ArrayDeque<>();

    // With adaptiveRates false it only observes: rates stay as configured
    public Controller(List<Controlled> controlled, boolean adaptiveRates) {
        this(controlled, adaptiveRates, List.of());
    }

    // onSystemic: called with true when systemic trouble starts and false when it ends, e.g. to pause retries and hold breakers
    public Controller(List<Controlled> controlled, boolean adaptiveRates, List<Consumer<Boolean>> onSystemic) {
        this.adaptiveRates = adaptiveRates;
        this.onSystemic = List.copyOf(onSystemic);

        this.controlled = List.copyOf(controlled);
        this.lastSamples = new long[controlled.size()];
        this.lastCongestion = new long[controlled.size()];
        this.lastCutTick = new long[controlled.size()];
        Arrays.fill(lastCutTick, -COOL_DOWN_TICKS);
    }

    // Every 100 ms in the server (@EnableScheduling)
    @Scheduled(fixedDelay = 100)
    public void tickNow() {
        tick(System.nanoTime());
    }

    // One turn of the loop at `now` (a System.nanoTime() value): observe each provider, then adjust its rate by AIMD
    public synchronized Snapshot tick(long now) {
        double seconds = lastTickAt == Long.MIN_VALUE ? 0 : (now - lastTickAt) / 1e9;
        
        List<ProviderView> views = new ArrayList<>();
        
        // 1. Observe each provider's throughput, latency, errors, and load since the last tick
        for (int i = 0; i < controlled.size(); i++) {
            views.add(observe(i, seconds));
        }

        // 2. Record the tick and its observations, so the controller can explain its behaviour later
        lastTickAt = now;
        ++ticks;
        classify(views);
        latest = new Snapshot(ticks, List.copyOf(views), systemic);
        
        return latest;
    }

    public synchronized Snapshot latest() {
        return latest;
    }

    // The most recent decisions, oldest first
    public synchronized List<Decision> decisions() {
        return List.copyOf(decisions);
    }

    // Records a decision, keeping only the newest KEPT_DECISIONS
    synchronized void log(Decision decision) {
        decisions.addLast(decision);

        // Keep only the most recent KEPT_DECISIONS, so the list doesn't grow forever
        while (decisions.size() > KEPT_DECISIONS) {
            decisions.removeFirst();
        }
    }

    // Throughput comes from how many more charges were measured since the last tick; 0 on the first tick (nothing to compare with)
    private ProviderView observe(int i, double seconds) {
        Controlled c = controlled.get(i);
        Provider.Stats stats = c.provider().stats();


        long newSamples = stats.samples() - lastSamples[i];
        long newCongestion = stats.congestion() - lastCongestion[i];
        double perSecond = seconds > 0 ? newSamples / seconds : 0;

        lastSamples[i] = stats.samples();
        lastCongestion[i] = stats.congestion();

        double normal = c.normalLatency().toNanos();
        double ratio = normal > 0 && stats.samples() > 0 ? stats.latency().toNanos() / normal : 1.0; // unmeasured: assume normal

        double rate = c.provider().rateLimit()
                .map(bucket -> adaptiveRates ? adjust(i, bucket, ratio, newSamples, newCongestion) : bucket.ratePerSecond())
                .orElse(0.0);
        boolean troubled = ratio > SLOW || stats.errorRate() > TROUBLED_ERRORS;
        return new ProviderView(c.provider().getId(), perSecond, ratio, stats.errorRate(), stats.inFlight(), stats.queued(), stats.full(), rate, troubled);
    }

    // One provider in trouble is local (route around it, break it); half the capacity or more is systemic (stop making it worse)
    private void classify(List<ProviderView> views) {
        double total = 0, troubled = 0;
        List<String> names = new ArrayList<>();
        for (int i = 0; i < views.size(); i++) {
            total += controlled.get(i).capacityPerSecond();
            if (views.get(i).troubled()) {
                troubled += controlled.get(i).capacityPerSecond();
                names.add(views.get(i).id());
            }
        }
        double share = total > 0 ? troubled / total : 0;

        boolean pointsToSwitch = systemic ? share < LEAVE_SHARE : share >= ENTER_SHARE;
        streak = pointsToSwitch ? streak + 1 : 0;
        if (streak >= (systemic ? LEAVE_TICKS : ENTER_TICKS)) {
            systemic = !systemic;
            streak = 0;
            onSystemic.forEach(action -> action.accept(systemic));
            String reason = String.format("troubled: %.0f%% of capacity %s", share * 100, names);
            log(new Decision(ticks, "all", systemic ? "systemic mode on: retries paused, breakers held" : "systemic mode off", reason));
        }
    }

    // The AIMD rule for one provider's rate this tick; returns the rate it leaves
    private double adjust(int i, TokenBucket bucket, double latencyRatio, long newSamples, long newCongestion) {
        Controlled c = controlled.get(i);
        double rate = bucket.ratePerSecond();
        double ceiling = c.capacityPerSecond(), floor = Math.max(1, ceiling * FLOOR);
        double congestedShare = newSamples > 0 ? (double) newCongestion / newSamples : 0;
        boolean slow = latencyRatio > SLOW;
        boolean congested = slow || (newSamples >= 5 && congestedShare > CONGESTED_SHARE); // a handful of charges is too few to judge

        // If the provider is congested, cut its rate by CUT (at most once per COOL_DOWN_TICKS) and log it; otherwise raise it by STEP of capacity, up to ceiling
        if (congested) {
            if (ticks + 1 - lastCutTick[i] < COOL_DOWN_TICKS) {
                return rate; // just cut: give the averages time to show whether it helped
            }

            // Cut the rate by CUT, but never below floor, and log it, so the controller can explain its behaviour later
            double cut = Math.max(floor, rate * CUT);
            bucket.setRate(cut);
            lastCutTick[i] = ticks + 1;

            // Log it, so the controller can explain its behaviour later
            String why = slow ? String.format("latency %.1fx normal", latencyRatio) : String.format("%.0f%% timed out or refused", congestedShare * 100);
            log(new Decision(ticks + 1, c.provider().getId(), String.format("rate %.0f → %.0f/s", rate, cut), why));
            
            return cut;
        }

        // Healthy: raise the rate by STEP of capacity, up to ceiling, and log it if it reaches ceiling
        if (rate < ceiling) {
            double raised = Math.min(ceiling, rate + ceiling * STEP);
            bucket.setRate(raised);

            // Log it when it reaches ceiling, so the controller can explain its behaviour later
            if (raised == ceiling) {
                log(new Decision(ticks + 1, c.provider().getId(), String.format("rate back to %.0f/s", raised), "healthy"));
            }

            return raised;
        }
        return rate;
    }
}
