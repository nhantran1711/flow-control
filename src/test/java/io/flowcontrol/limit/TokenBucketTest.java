package io.flowcontrol.limit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.junit.jupiter.api.Test;

class TokenBucketTest {

    // A fake clock: time only moves when the test says so
    private final AtomicLong now = new AtomicLong();

    // A new bucket is full, so a burst of that size gets through at once, and the next request is refused
    @Test
    void startsFullAndAllowsOneBurst() {
        TokenBucket bucket = new TokenBucket(10, 5, now::get);

        for (int i = 0; i < 5; i++) {
            assertTrue(bucket.tryAcquire(), "token " + (i + 1));
        }
        assertFalse(bucket.tryAcquire());
    }

    // At 10 per second a token takes 100 ms to come back: not at 99 ms, but at 100 ms
    @Test
    void refillsAtTheConfiguredRate() {
        TokenBucket bucket = new TokenBucket(10, 1, now::get);
        assertTrue(bucket.tryAcquire());

        advance(99);
        assertFalse(bucket.tryAcquire());
        advance(1);
        assertTrue(bucket.tryAcquire());
    }

    // However long the bucket sits idle, it never holds more than the burst size
    @Test
    void idleTimeIsCappedAtTheBurstSize() {
        TokenBucket bucket = new TokenBucket(10, 3, now::get);
        bucket.tryAcquire();

        advance(TimeUnit.HOURS.toMillis(1));

        int granted = 0;
        for (int i = 0; i < 100; i++) { // bounded, so a bucket that never runs dry fails instead of hanging
            if (bucket.tryAcquire()) granted++;
        }
        assertEquals(3, granted);
    }

    // Fractions of a token carry over, so a slow rate isn't lost to rounding between checks
    @Test
    void partialTokensAddUp() {
        TokenBucket bucket = new TokenBucket(2, 1, now::get); // one token every 500 ms
        assertTrue(bucket.tryAcquire());

        for (int i = 0; i < 4; i++) {
            advance(100);
            assertFalse(bucket.tryAcquire()); // each check sees only part of a token
        }
        advance(100);
        assertTrue(bucket.tryAcquire()); // the five 100 ms parts made one whole token
    }

    // Under constant overload, what gets through over 10 s is the burst plus rate x time, no more
    @Test
    void longRunThroughputMatchesTheRate() {
        TokenBucket bucket = new TokenBucket(100, 20, now::get);

        int granted = 0;
        for (int ms = 0; ms < 10_000; ms++) {
            for (int attempt = 0; attempt < 5; attempt++) { // 5,000 req/s against a 100 req/s limit
                if (bucket.tryAcquire()) granted++;
            }
            advance(1);
        }
        assertEquals(20 + 100 * 10 - 1, granted, "burst + rate x 10 s (the last ms has not refilled yet)");
    }

    // Many threads at once can't spend the same token twice
    @Test
    void neverGrantsMoreThanItHasUnderConcurrency() {
        TokenBucket bucket = new TokenBucket(1, 1_000, now::get); // time frozen, so exactly 1,000 tokens
        LongAdder granted = new LongAdder();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 10_000; i++) {
                executor.submit(() -> { if (bucket.tryAcquire()) granted.increment(); });
            }
        }
        assertEquals(1_000, granted.sum());
    }

    // Retry-After needs the wait for the next token: zero while one is there, then the time left until it refills
    @Test
    void reportsTimeUntilTheNextToken() {
        TokenBucket bucket = new TokenBucket(10, 1, now::get); // one token every 100 ms
        assertEquals(Duration.ZERO, bucket.timeUntilNextToken());

        bucket.tryAcquire();
        assertEquals(Duration.ofMillis(100), bucket.timeUntilNextToken());
        advance(30);
        assertEquals(Duration.ofMillis(70), bucket.timeUntilNextToken());
        advance(70);
        assertEquals(Duration.ZERO, bucket.timeUntilNextToken());
    }

    // A new rate applies from now on, and tokens already earned are kept
    @Test
    void rateCanBeChangedWhileRunning() {
        TokenBucket bucket = new TokenBucket(10, 1, now::get); // a token every 100 ms
        bucket.tryAcquire();
        advance(50);                                            // half a token earned at the old rate

        bucket.setRate(100);                                    // now a token every 10 ms
        advance(5);                                             // + another half
        assertTrue(bucket.tryAcquire());
        assertEquals(100, bucket.ratePerSecond(), 1e-9);
        assertThrows(IllegalArgumentException.class, () -> bucket.setRate(0));
    }

    // A rate of zero or less, or a burst below one, would refuse everything forever, so it's a config error
    @Test
    void rejectsImpossibleSettings() {
        assertThrows(IllegalArgumentException.class, () -> new TokenBucket(0, 1, now::get));
        assertThrows(IllegalArgumentException.class, () -> new TokenBucket(Double.NaN, 1, now::get));
        assertThrows(IllegalArgumentException.class, () -> new TokenBucket(10, 0, now::get));
    }

    private void advance(long millis) {
        now.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
    }
}
