package io.flowcontrol.limit;

import java.time.Duration;
import java.util.Comparator;
import java.util.PriorityQueue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/** A waiting line in front of a token bucket: requests leave one at a time at the bucket's rate, or drop out at their deadline. */
public class PacedQueue {

    private final TokenBucket bucket;
    private final int maxQueued;
    private final long headStartNanos;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition lineMoved = lock.newCondition();

    // One waiting request; rank = arrival time minus any head start, so a lower rank goes first and never changes
    private static final class Waiter {
        final long rank;
        final long seq;  // arrival order, to break ties
        boolean bumped;  // pushed out of a full line by a higher-ranked newcomer

        Waiter(long rank, long seq) {
            this.rank = rank;
            this.seq = seq;
        }
    }

    private static final Comparator<Waiter> ORDER = Comparator.<Waiter>comparingLong(w -> w.rank).thenComparingLong(w -> w.seq);

    // Waiting requests by rank; only the one at the front may take the next token
    private final PriorityQueue<Waiter> line = new PriorityQueue<>(ORDER);
    private long nextSeq = 0;

    // A plain first-come-first-served line; maxQueued = 0 means no line at all, so excess is refused at once
    public PacedQueue(TokenBucket bucket, int maxQueued) {
        this(bucket, maxQueued, Duration.ZERO);
    }

    // INTERACTIVE requests rank as if they'd arrived headStart earlier, so a BATCH request that has waited longer than that can't be overtaken
    public PacedQueue(TokenBucket bucket, int maxQueued, Duration headStart) {
        if (maxQueued < 0) {
            throw new IllegalArgumentException("maxQueued cannot be negative");
        }
        if (headStart.isNegative()) {
            throw new IllegalArgumentException("headStart cannot be negative");
        }
        this.bucket = bucket;
        this.maxQueued = maxQueued;
        this.headStartNanos = headStart.toNanos();
    }

    // Waits for a token until deadlineNanos (a System.nanoTime() value); false if the line is full or the deadline passes
    public boolean await(long deadlineNanos) throws InterruptedException {
        return await(deadlineNanos, Priority.INTERACTIVE);
    }

    // Waits for a token until deadlineNanos (a System.nanoTime() value); false if refused, bumped, or the deadline passes
    public boolean await(long deadlineNanos, Priority priority) throws InterruptedException {

        // Already too late (e.g. after spilling over with little time left): refuse before even the fast path, never send it
        if (deadlineNanos - System.nanoTime() <= 0) {
            return false;
        }

        lock.lock();
        try {
            // 1. Fast path: nobody waiting ahead of us and a token is there
            if (line.isEmpty() && bucket.tryAcquire()) {
                return true;
            }

            // 2. Our place in line: interactive requests count as having arrived headStart earlier
            long headStart = priority == Priority.INTERACTIVE ? headStartNanos : 0;
            Waiter me = new Waiter(System.nanoTime() - headStart, nextSeq++);

            // 3. The line is full: a newcomer that outranks the last one in line takes its place, otherwise it's refused
            if (line.size() >= maxQueued) {
                Waiter last = line.stream().max(ORDER).orElse(null);
                if (last == null || ORDER.compare(me, last) > 0) {
                    return false;
                }
                line.remove(last);
                last.bumped = true;
                lineMoved.signalAll(); // so the bumped one finds out now, not at its deadline
            }

            // 4. Wait until we're at the front and a token is there, or until it's too late to be worth sending
            line.add(me);
            try {
                while (true) {
                    if (me.bumped) {
                        return false; // pushed out by a more urgent request: never sent, so nothing charged
                    }

                    boolean atFront = line.peek() == me;
                    if (atFront && bucket.tryAcquire()) {
                        return true;
                    }

                    long left = deadlineNanos - System.nanoTime();
                    if (left <= 0) {
                        return false; // expired: dropped here, never sent, so nothing charged
                    }

                    // The front waits for the next token; everyone else waits to be told the line moved
                    long sleep = atFront ? Math.min(left, bucket.timeUntilNextToken().toNanos()) : left;
                    lineMoved.awaitNanos(Math.max(sleep, 1));
                }
            } finally {
                // Leaving for any reason (served, expired, interrupted) lets the next one move up
                line.remove(me);
                lineMoved.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }

    // True if a request arriving now would be refused at once: the line is full and it can't go straight through
    public boolean full() {
        lock.lock();
        try {
            boolean straightThrough = line.isEmpty() && bucket.timeUntilNextToken().isZero();
            return !straightThrough && line.size() >= maxQueued;
        } finally {
            lock.unlock();
        }
    }

    // The bucket that paces this line, so its rate can be adjusted
    public TokenBucket bucket() {
        return bucket;
    }

    // How many requests are waiting right now
    public int queued() {
        lock.lock();
        try {
            return line.size();
        } finally {
            lock.unlock();
        }
    }
}
