package io.flowcontrol.limit;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/** A waiting line in front of a token bucket: requests leave one at a time at the bucket's rate, or drop out at their deadline. */
public class PacedQueue {

    private final TokenBucket bucket;
    private final int maxQueued;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition lineMoved = lock.newCondition();

    // Waiting requests in arrival order; only the one at the front may take the next token
    private final Deque<Thread> line = new ArrayDeque<>();

    // maxQueued = 0 means no line at all: a request that can't go straight away is refused at once
    public PacedQueue(TokenBucket bucket, int maxQueued) {
        if (maxQueued < 0) {
            throw new IllegalArgumentException("maxQueued cannot be negative");
        }
        this.bucket = bucket;
        this.maxQueued = maxQueued;
    }

    // Waits for a token until deadlineNanos (a System.nanoTime() value); false if the line is full or the deadline passes
    public boolean await(long deadlineNanos) throws InterruptedException {
        lock.lock();
        try {
            // 1. Fast path: nobody waiting ahead of us and a token is there
            if (line.isEmpty() && bucket.tryAcquire()) {
                return true;
            }

            // 2. The line is full: refuse at once
            if (line.size() >= maxQueued) {
                return false;
            }

            // 3. Join the back of the line and wait our turn, or until it's too late to be worth sending
            Thread me = Thread.currentThread();
            line.addLast(me);
            try {
                while (true) {
                    boolean atFront = line.peekFirst() == me;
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
