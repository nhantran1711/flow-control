package io.flowcontrol.control;

import io.flowcontrol.provider.Provider;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import org.springframework.scheduling.annotation.Scheduled;

/** The control loop: every tick it observes each provider and (from step 32 on) decides and adjusts; every decision is logged. */
public class Controller {

    /** A provider under control, and its latency when healthy (to judge "slower than normal"). */
    public record Controlled(Provider provider, Duration normalLatency) {}

    /** What one tick saw of one provider: throughput since the last tick, latency as a multiple of normal, errors, and load. */
    public record ProviderView(String id, double perSecond, double latencyRatio, double errorRate, int inFlight, int queued, boolean full) {}

    /** One tick's view of every provider. */
    public record Snapshot(long tick, List<ProviderView> providers) {

        public static final Snapshot NONE = new Snapshot(0, List.of());
    }

    /** One thing the controller changed, and why, so its behaviour can always be explained. */
    public record Decision(long tick, String provider, String change, String reason) {}

    private static final int KEPT_DECISIONS = 100;

    private final List<Controlled> controlled;
    private final long[] lastSamples;
    private long lastTickAt = Long.MIN_VALUE;
    private long ticks = 0;
    private Snapshot latest = Snapshot.NONE;
    private final Deque<Decision> decisions = new ArrayDeque<>();

    public Controller(List<Controlled> controlled) {

        this.controlled = List.copyOf(controlled);
        this.lastSamples = new long[controlled.size()];
    }

    // Every 100 ms in the server (@EnableScheduling)
    @Scheduled(fixedDelay = 100)
    public void tickNow() {
        tick(System.nanoTime());
    }

    // One turn of the loop at `now` (a System.nanoTime() value): observe now; deciding and acting come in later steps
    public synchronized Snapshot tick(long now) {
        double seconds = lastTickAt == Long.MIN_VALUE ? 0 : (now - lastTickAt) / 1e9;
        
        List<ProviderView> views = new ArrayList<>();
        
        // 1. Observe each provider's throughput, latency, errors, and load since the last tick
        for (int i = 0; i < controlled.size(); i++) {
            views.add(observe(i, seconds));
        }

        // 2. Record the tick and its observations, so the controller can explain its behaviour later
        lastTickAt = now;
        latest = new Snapshot(++ticks, List.copyOf(views));
        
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


        double perSecond = seconds > 0 ? (stats.samples() - lastSamples[i]) / seconds : 0;

        lastSamples[i] = stats.samples();

        double normal = c.normalLatency().toNanos();
        double ratio = normal > 0 && stats.samples() > 0 ? stats.latency().toNanos() / normal : 1.0; // unmeasured: assume normal
        
        return new ProviderView(c.provider().getId(), perSecond, ratio, stats.errorRate(), stats.inFlight(), stats.queued(), stats.full());
    }
}
