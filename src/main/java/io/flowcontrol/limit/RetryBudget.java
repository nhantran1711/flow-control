package io.flowcontrol.limit;

/** Caps retries at a share of real traffic: each new charge earns `ratio` of a retry, each retry spends one, up to `maxSaved` saved up. */
public class RetryBudget {

    private final double ratio;
    private final double maxSaved;
    private double saved; // retries we can afford right now

    // e.g. ratio 0.1: at most about 1 retry per 10 charges, however many fail; starts full so early failures can be retried
    public RetryBudget(double ratio, int maxSaved) {
        if (!(ratio > 0)) {
            throw new IllegalArgumentException("ratio must be positive");
        }
        if (maxSaved < 1) {
            throw new IllegalArgumentException("maxSaved must be at least 1");
        }
        this.ratio = ratio;
        this.maxSaved = maxSaved;
        this.saved = maxSaved;
    }

    // A new charge (not a retry) arrived: it earns a little budget
    public synchronized void deposit() {
        saved = Math.min(maxSaved, saved + ratio);
    }

    // Spends one retry if the budget allows; false means retrying now would add more load than we allow
    public synchronized boolean tryRetry() {
        if (saved < 1) {
            return false;
        }
        saved -= 1;
        return true;
    }
}
