package io.flowcontrol.limit;

/** Caps retries at a share of real traffic: each new charge earns `ratio` of a retry, each retry spends one, up to `maxSaved` saved up. */
public class RetryBudget {

    // Counted in millionths of a retry, in a long: 0.1 added ten times is exactly one (as doubles it's 0.9999999999999999)
    private static final long ONE = 1_000_000;

    private final long earnedPerCharge;
    private final long maxSaved;
    private long saved; // millionths of a retry we can afford right now

    // e.g. ratio 0.1: at most about 1 retry per 10 charges, however many fail; starts full so early failures can be retried
    public RetryBudget(double ratio, int maxSaved) {
        if (!(ratio > 0)) {
            throw new IllegalArgumentException("ratio must be positive");
        }
        if (maxSaved < 1) {
            throw new IllegalArgumentException("maxSaved must be at least 1");
        }
        this.earnedPerCharge = Math.max(1, Math.round(ratio * ONE));
        this.maxSaved = maxSaved * ONE;
        this.saved = this.maxSaved;
    }

    // A new charge (not a retry) arrived: it earns a little budget
    public synchronized void deposit() {
        saved = Math.min(maxSaved, saved + earnedPerCharge);
    }

    // Spends one retry if the budget allows; false means retrying now would add more load than we allow
    public synchronized boolean tryRetry() {
        if (saved < ONE) {
            return false;
        }
        saved -= ONE;
        return true;
    }
}
