package io.flowcontrol.provider;

import java.time.Duration;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Limits how many requests a provider works on at once.
 *
 * There are {@code workers} slots. 
 * If they are all busy, a request joins a waiting line of at most {@code maxQueued} requests and waits up to {@code maxWait} for a slot. 
 * If the line is full, or the wait runs out, the request is turned away (like an HTTP 429 / 503 from a real provider).
 *
 * Every {@link #enter()} that returns true must be matched by exactly one {@link #leave()}.
 */
public class CapacityGate {

    private final int workers;
    private final int maxQueued;
    private final Duration maxWait;

    // One lock guards both counters, so they always change together.
    private final ReentrantLock lock = new ReentrantLock();

    // Waiting requests sleep on this until a worker frees up.
    private final Condition workerFreed = lock.newCondition();

    private int inFlight = 0; // requests being worked on right now
    private int queued = 0;   // requests waiting for a worker

    public CapacityGate(int workers, int maxQueued, Duration maxWait) {
        if (workers < 1) throw new IllegalArgumentException("workers must be at least 1");
        if (maxQueued < 0) throw new IllegalArgumentException("maxQueued cannot be negative");
        if (maxWait.isNegative()) throw new IllegalArgumentException("maxWait cannot be negative");
        
        
        this.workers = workers;
        this.maxQueued = maxQueued;
        this.maxWait = maxWait;
    }

    // Tries to get a worker slot. Returns true if the caller may proceed, false if the line is full or the wait ran out.
    public boolean enter() throws InterruptedException {
        lock.lock();
        try {
            // 1. Fast path: a worker is free and nobody is waiting ahead of us.
            if (inFlight < workers && queued == 0) {
                inFlight++;
                return true;
            }

            // 2. The line is full: turn the request away straight away.
            if (queued >= maxQueued) {
                return false;
            }

            // 3. Join the line and wait, but only up to maxWait in total.
            queued++;
            boolean admitted = false;
            try {
                long remainingNanos = maxWait.toNanos();
                while (inFlight >= workers) {          // a loop, because wake-ups can be spurious
                    if (remainingNanos <= 0) {
                        return false;                  // waited too long
                    }
                    // Releases the lock while asleep, takes it back on waking.
                    remainingNanos = workerFreed.awaitNanos(remainingNanos);
                }
                inFlight++;
                admitted = true;
                return true;
            } finally {
                queued--;
                // If we were woken for a free worker but leave without it (timeout or interrupt),
                // pass the wake-up on so the next waiter isn't stuck.
                if (!admitted && inFlight < workers) {
                    workerFreed.signal();
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /** Gives a worker back and wakes one waiting request. */
    public void leave() {
        lock.lock();
        try {
            if (inFlight == 0) throw new IllegalStateException("leave() without a matching enter()");
            inFlight--;
            workerFreed.signal();
        } finally {
            lock.unlock();
        }
    }
}
