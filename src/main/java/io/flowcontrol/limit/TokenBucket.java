package io.flowcontrol.limit;

import java.time.Duration;
import java.util.function.LongSupplier;

/** A rate limiter: tokens refill at a steady rate up to a burst size, and each request spends one or is refused. */
public class TokenBucket {

    private double ratePerSecond; // as given, so reading it back is exact (x / 1e9 * 1e9 isn't always x); changeable by setRate
    private double tokensPerNano; // derived from ratePerSecond
    private final int burst;
    private final LongSupplier clock;

    private double tokens;     // tokens available right now; fractional, so slow rates still add up
    private long lastRefill;   // clock reading when tokens was last brought up to date

    // Uses the real clock; the bucket starts full, so a burst is allowed straight away
    public TokenBucket(double ratePerSecond, int burst) {
        this(ratePerSecond, burst, System::nanoTime);
    }

    // A limit of `perSecond` that allows a burst of 100 ms worth of requests
    public static TokenBucket perSecond(int perSecond) {
        return new TokenBucket(perSecond, Math.max(1, perSecond / 10));
    }

    // The clock (in nanoseconds) can be passed in, so tests can move time forward without sleeping
    public TokenBucket(double ratePerSecond, int burst, LongSupplier clock) {
        
        // Validate the arguments before using them, so a bad bucket can never exist
        if (!(ratePerSecond > 0)) {
            throw new IllegalArgumentException("ratePerSecond must be positive");
        }

        // A burst of 0 would never allow any requests, so it doesn't make sense
        if (burst < 1) {
            throw new IllegalArgumentException("burst must be at least 1");
        }

        this.ratePerSecond = ratePerSecond;
        this.tokensPerNano = ratePerSecond / 1e9;
        this.burst = burst;
        this.clock = clock;
        this.tokens = burst;
        this.lastRefill = clock.getAsLong();
    }

    // Spends one token if there is one; never waits, so a refused caller can be turned away at once
    public synchronized boolean tryAcquire() {
        return tryAcquire(0);
    }

    // Spends one token if there is one, but reserves some for later: a caller that wants to spend 1 + reserve tokens will be refused if the bucket has less than that
    public synchronized boolean tryAcquire(double reserve) {
        refill();
        if (tokens < 1 + reserve) {
            return false;
        }
        tokens -= 1;
        return true;
    }

    // How long until a token is available: zero if one is there now; used for HTTP Retry-After
    public synchronized Duration timeUntilNextToken() {
        refill();
        
        return tokens >= 1 ? Duration.ZERO : Duration.ofNanos((long) Math.ceil((1 - tokens) / tokensPerNano));
    }

    // Changes the rate from now on; tokens already earned at the old rate are kept (the burst size stays as it is)
    public synchronized void setRate(double ratePerSecond) {
        if (!(ratePerSecond > 0)) {
            throw new IllegalArgumentException("ratePerSecond must be positive");
        }
        refill();
        this.ratePerSecond = ratePerSecond;
        this.tokensPerNano = ratePerSecond / 1e9;
    }

    public int burst() {
        return burst;
    }

    public synchronized double ratePerSecond() {
        return ratePerSecond;
    }

    // A full bucket behaves exactly like a brand-new one, so it can be thrown away and recreated later
    public synchronized boolean isFull() {
        refill();
        return tokens >= burst;
    }

    // Lazy refill: no background timer, just add what accrued since last time, capped at the burst size
    private void refill() {
        long now = clock.getAsLong();
        tokens = Math.min(burst, tokens + (now - lastRefill) * tokensPerNano);
        lastRefill = now;
    }
}
