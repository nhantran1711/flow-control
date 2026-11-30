package io.flowcontrol.limit;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.LongSupplier;

/** Stops calls to something that keeps failing: closed (normal), open (refuse everything for a cool-down), half-open (a few trial calls). */
public class CircuitBreaker {

    public enum State { CLOSED, OPEN, HALF_OPEN }

    /** Breakers that cover for each other: one may open only if another in service looks healthy, so a problem everywhere opens none. */
    public static final class Group {
        private final List<Double> failureRates = new ArrayList<>(); // each member's latest, as it reports them
        private final List<Boolean> out = new ArrayList<>();         // open or half-open
        private boolean held = false;                                // systemic trouble: every member stays in service

        // Held: no member may open, and open ones let calls through, since cutting anyone off only removes capacity
        public synchronized void hold(boolean on) {
            held = on;
        }

        private synchronized boolean held() {
            return held;
        }

        // Members call in with their own lock held; the group never calls back into a breaker, so locks only nest breaker → group
        private synchronized int join() {
            failureRates.add(0.0);
            out.add(false);
            return failureRates.size() - 1;
        }

        private synchronized void report(int member, double failureRate) {
            failureRates.set(member, failureRate);
        }

        // May this member go out? Only if another in service is clearly healthy (under half the threshold) and can take its traffic;
        // if the others are failing too, the problem isn't this provider, and cutting it off only removes capacity
        private synchronized boolean tryLeave(int member, double threshold) {
            if (held) {
                return false;
            }
            for (int other = 0; other < failureRates.size(); other++) {
                if (other != member && !out.get(other) && failureRates.get(other) < threshold / 2) {
                    out.set(member, true);
                    return true;
                }
            }
            return false;
        }

        private synchronized void rejoin(int member) {
            out.set(member, false);
            failureRates.set(member, 0.0); // back with a clean window
        }
    }

    /** Permission for one call; report how it went exactly once. Outcomes from before the last state change are ignored. */
    public final class Permit {

        private final long generation;
        private boolean reported;

        private Permit(long generation) {
            this.generation = generation;
        }

        public void success() {
            report(this, false);
        }

        public void failure() {
            report(this, true);
        }

        // The call told us nothing about health (e.g. refused for capacity): it doesn't count, and a trial slot is given back
        public void cancel() {
            release(this);
        }
    }

    private final int minCalls;
    private final double failureThreshold;
    private final long openForNanos;
    private final int trialCalls;
    private final LongSupplier clock;
    private final Group group; // null: this breaker decides alone
    private final int member;  // our place in the group

    // The last `window.length` outcomes in a ring (true = failed), and how many of them are filled in
    private final boolean[] window;
    private int next = 0;
    private int filled = 0;
    private int failures = 0;

    private State state = State.CLOSED;
    private long generation = 0;   // goes up on every state change, so late outcomes from before it are ignored
    private long openedAt;
    private int trialsGiven = 0;   // half-open: permits handed out
    private int trialsPassed = 0;  // half-open: of those, succeeded

    // Opens when, over the last windowSize calls (at least minCalls of them), failureThreshold or more failed
    public CircuitBreaker(int windowSize, int minCalls, double failureThreshold, Duration openFor, int trialCalls, LongSupplier clock) {
        this(windowSize, minCalls, failureThreshold, openFor, trialCalls, clock, null);
    }

    // As part of a group: it won't open if it's the last member still in service
    public CircuitBreaker(int windowSize, int minCalls, double failureThreshold, Duration openFor, int trialCalls, LongSupplier clock, Group group) {
        
        // Validate the arguments before using them, so a bad breaker can never exist
        if (windowSize < 1)  {
            throw new IllegalArgumentException("windowSize must be at least 1");
        }
        if (minCalls < 1 || minCalls > windowSize)  {
            throw new IllegalArgumentException("minCalls must be between 1 and windowSize");
        }
        if (!(failureThreshold > 0 && failureThreshold <= 1)) {
            throw new IllegalArgumentException("failureThreshold must be above 0 and at most 1");
        }
        if (!openFor.isPositive()) {
            throw new IllegalArgumentException("openFor must be positive");
        }
        if (trialCalls < 1) {
            throw new IllegalArgumentException("trialCalls must be at least 1");
        }

        this.window = new boolean[windowSize];
        this.minCalls = minCalls;
        this.failureThreshold = failureThreshold;
        this.openForNanos = openFor.toNanos();
        this.trialCalls = trialCalls;
        this.clock = clock;
        this.group = group;
        this.member = group != null ? group.join() : -1;
    }

    // Uses the real clock
    public CircuitBreaker(int windowSize, int minCalls, double failureThreshold, Duration openFor, int trialCalls) {
        this(windowSize, minCalls, failureThreshold, openFor, trialCalls, System::nanoTime);
    }

    // A permit if the call may go ahead; empty while open, or while half-open with all trial calls handed out
    public synchronized Optional<Permit> tryAcquire() {
        if (group != null && group.held()) {
            return Optional.of(new Permit(-1)); // held: let it through; its outcome is ignored (says nothing about this provider)
        }
        if (state == State.OPEN && clock.getAsLong() - openedAt >= openForNanos) {
            moveTo(State.HALF_OPEN); // cool-down over: let a few trial calls find out whether it has recovered
        }
        switch (state) {
            case CLOSED:
                return Optional.of(new Permit(generation));
            case HALF_OPEN:
                if (trialsGiven < trialCalls) {
                    trialsGiven++;
                    return Optional.of(new Permit(generation));
                }
                return Optional.empty();
            default:
                return Optional.empty();
        }
    }

    public synchronized State state() {
        return state;
    }

    // True while calls are being refused right now: open and still cooling down, or half-open with no trial left
    public synchronized boolean refusing() {
        if (group != null && group.held()) {
            return false;
        }
        if (state == State.OPEN) {
            return clock.getAsLong() - openedAt < openForNanos;
        }
        return state == State.HALF_OPEN && trialsGiven >= trialCalls;
    }

    private synchronized void release(Permit permit) {
        markReported(permit);
        if (permit.generation == generation && state == State.HALF_OPEN) {
            trialsGiven--; // someone else may try instead
        }
    }

    private void markReported(Permit permit) {
        if (permit.reported) {
            throw new IllegalStateException("each permit is reported once");
        }
        permit.reported = true;
    }

    private synchronized void report(Permit permit, boolean failed) {
        // Each permit is reported once, and only if it was issued for the current state (generation)
        markReported(permit);
        if (permit.generation != generation) {
            return; // let through before the last state change: it says nothing about now
        }

        // Half-open: if it failed, trip again; if it succeeded, count it and recover if all trials passed
        if (state == State.HALF_OPEN) {
            if (failed) {
                trip(); // still broken: back to open, and the cool-down starts again
            } else if (++trialsPassed == trialCalls) {
                moveTo(State.CLOSED); // every trial passed: recovered
            }
            return;
        }

        // Closed: remember the outcome, dropping the oldest once the window is full
        if (filled == window.length && window[next]) {
            failures--;
        }
        window[next] = failed;
        if (failed) {
            failures++;
        }
        next = (next + 1) % window.length;
        filled = Math.min(filled + 1, window.length);

        if (group != null && filled >= minCalls) {
            group.report(member, (double) failures / filled); // so the group can tell "this provider" from "everything"
        }
        if (filled >= minCalls && (double) failures / filled >= failureThreshold) {
            trip();
        }
    }

    private void trip() {
        // From closed, the group must agree; a failed trial was already out of service, so it just stays out
        if (state == State.CLOSED && group != null && !group.tryLeave(member, failureThreshold)) {
            return; // nobody healthy to take over: keep serving, degraded, rather than remove capacity
        }
        moveTo(State.OPEN);
        openedAt = clock.getAsLong();
    }

    // Every change starts clean: new generation, no trials, and an empty window when (re)closing
    private void moveTo(State newState) {
        if (newState == State.CLOSED && state != State.CLOSED && group != null) {
            group.rejoin(member); // back in service, so another member may go out now
        }
        state = newState;
        generation++;
        trialsGiven = 0;
        trialsPassed = 0;

        // Every change starts clean: new generation, no trials, and an empty window when (re)closing
        if (newState == State.CLOSED) {
            Arrays.fill(window, false);
            next = 0;
            filled = 0;
            failures = 0;
        }
    }
}
