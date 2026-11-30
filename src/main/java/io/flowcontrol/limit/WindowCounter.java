package io.flowcontrol.limit;

import java.time.Duration;
import java.util.function.LongSupplier;

/** "At most N per window" limits: fixed (count resets each window) or sliding (also counts part of the last window). */
public class WindowCounter {

    private final int limit;
    private final long windowNanos;
    private final boolean sliding;
    private final LongSupplier clock;

    private long window = Long.MIN_VALUE; // which window the counts belong to (clock / windowNanos)
    private int current;                  // requests allowed in this window
    private int previous;                 // requests allowed in the window before it

    private WindowCounter(int limit, Duration window, boolean sliding, LongSupplier clock) {
        
        // Limit must be at least 1, and the window must be positive, so a bad counter can never exist
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be at least 1");
        }
        if (!window.isPositive()) {
            throw new IllegalArgumentException("window must be positive");
        }


        this.limit = limit;
        this.windowNanos = window.toNanos();
        this.sliding = sliding;
        this.clock = clock;
    }

    // Counts reset at each window boundary, so up to 2 x limit can pass in a moment that straddles one
    public static WindowCounter fixed(int limit, Duration window, LongSupplier clock) {
        return new WindowCounter(limit, window, false, clock);
    }

    // Weighs the previous window by how much of it is still inside the last `window`, which smooths the boundary
    public static WindowCounter sliding(int limit, Duration window, LongSupplier clock) {
        return new WindowCounter(limit, window, true, clock);
    }

    // Allows the request if the (estimated) count over the last window is below the limit
    public synchronized boolean tryAcquire() {
        long now = clock.getAsLong();
        moveTo(Math.floorDiv(now, windowNanos));

        double estimate = current;

        // If the previous window is still partially inside the last `window`, count it too, weighted by how much of it is still inside
        if (sliding) {
            double elapsed = (double) Math.floorMod(now, windowNanos) / windowNanos; // how far into this window, 0..1
            estimate += previous * (1 - elapsed); // assumes the previous window's requests were spread evenly
        }

        if (estimate >= limit) {
            return false;
        }
        current++;
        return true;
    }

    // Rolls the counts forward when time has moved into a later window
    private void moveTo(long newWindow) {
        if (newWindow == window) {
            return;
        }
        previous = newWindow == window + 1 ? current : 0; // a gap of two or more windows means nothing recent
        current = 0;
        window = newWindow;
    }
}
