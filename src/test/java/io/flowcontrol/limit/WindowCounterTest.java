package io.flowcontrol.limit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

class WindowCounterTest {

    private static final Duration SECOND = Duration.ofSeconds(1);

    private final AtomicLong now = new AtomicLong(); // fake clock

    // The weakness of a fixed window: 10 just before the boundary and 10 just after, so 20 pass within 20 ms
    @Test
    void fixedWindowLetsDoubleTheLimitThroughAtABoundary() {
        WindowCounter fixed = WindowCounter.fixed(10, SECOND, now::get);

        assertEquals(20, boundaryBurst(fixed::tryAcquire));
    }

    // The sliding window still counts most of the previous window at 1.01 s, so the second burst is refused
    @Test
    void slidingWindowSmoothsTheBoundary() {
        WindowCounter sliding = WindowCounter.sliding(10, SECOND, now::get);

        assertEquals(11, boundaryBurst(sliding::tryAcquire)); // 10, then 1 (10 x 0.99 = 9.9 < 10)
    }

    // A token bucket with the same rate also stops it: only 0.2 tokens refill in those 20 ms
    @Test
    void tokenBucketAlsoStopsTheBoundaryBurst() {
        TokenBucket bucket = new TokenBucket(10, 10, now::get);

        assertEquals(10, boundaryBurst(bucket::tryAcquire));
    }

    // A fixed window starts from zero again in each new window
    @Test
    void fixedWindowResetsEachWindow() {
        WindowCounter fixed = WindowCounter.fixed(3, SECOND, now::get);
        assertEquals(3, attempts(fixed::tryAcquire, 10));

        advance(1_000);
        assertEquals(3, attempts(fixed::tryAcquire, 10));
    }

    // Halfway through the next window, half of the previous window still counts against the limit
    @Test
    void slidingWindowCountsPartOfThePreviousWindow() {
        WindowCounter sliding = WindowCounter.sliding(10, SECOND, now::get);
        assertEquals(10, attempts(sliding::tryAcquire, 10));

        advance(1_500); // 0.5 s into the next window: 10 x 0.5 = 5 still count
        assertEquals(5, attempts(sliding::tryAcquire, 20));
    }

    // After a full idle window nothing recent is left, so the whole limit is available again
    @Test
    void slidingWindowForgetsAfterAnIdleWindow() {
        WindowCounter sliding = WindowCounter.sliding(10, SECOND, now::get);
        attempts(sliding::tryAcquire, 10);

        advance(2_000);
        assertEquals(10, attempts(sliding::tryAcquire, 20));
    }

    // Under constant overload for 10 s, the sliding window lets through about the limit per second
    @Test
    void slidingWindowLongRunMatchesTheLimit() {
        WindowCounter sliding = WindowCounter.sliding(100, SECOND, now::get);

        int granted = 0;
        for (int ms = 0; ms < 10_000; ms++) {
            granted += attempts(sliding::tryAcquire, 5); // 5,000 req/s against 100 per second
            advance(1);
        }
        assertTrue(granted >= 950 && granted <= 1_050, "about 100/s for 10 s, was " + granted);
    }

    // Many threads at once can't push the count past the limit
    @Test
    void neverAllowsMoreThanTheLimitUnderConcurrency() {
        WindowCounter fixed = WindowCounter.fixed(1_000, SECOND, now::get);
        LongAdder granted = new LongAdder();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 10_000; i++) {
                executor.submit(() -> { if (fixed.tryAcquire()) granted.increment(); });
            }
        }
        assertEquals(1_000, granted.sum());
    }

    // A limit below one or an empty window could never allow anything, so they're config errors
    @Test
    void rejectsImpossibleSettings() {
        assertThrows(IllegalArgumentException.class, () -> WindowCounter.fixed(0, SECOND, now::get));
        assertThrows(IllegalArgumentException.class, () -> WindowCounter.sliding(10, Duration.ZERO, now::get));
    }

    // 20 requests at 0.99 s, then 20 more at 1.01 s: how many get through in total
    private int boundaryBurst(BooleanSupplier limiter) {
        advance(990);

        int granted = attempts(limiter, 20);

        advance(20);
        
        return granted + attempts(limiter, 20);
    }

    private static int attempts(BooleanSupplier limiter, int count) {
        int granted = 0;
        
        // Try to acquire `count` times, counting how many succeed
        for (int i = 0; i < count; i++) {
            if (limiter.getAsBoolean()) granted++;
        }
        return granted;
    }

    private void advance(long millis) {
        now.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
    }
}
