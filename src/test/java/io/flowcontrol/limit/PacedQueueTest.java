package io.flowcontrol.limit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class PacedQueueTest {

    // Real clock here: the queue really waits. 20 per second = one token every 50 ms, burst 1
    private final TokenBucket bucket = new TokenBucket(20, 1);

    // With a token free and nobody waiting, a request goes straight through
    @Test
    void goesStraightThroughWhenATokenIsFree() throws InterruptedException {
        PacedQueue queue = new PacedQueue(bucket, 5);

        assertTrue(queue.await(inMillis(1_000)));
    }

    // With no line allowed, a request that can't go now is refused at once (step 11's behaviour)
    @Test
    void noLineMeansInstantRefusal() throws InterruptedException {
        PacedQueue queue = new PacedQueue(bucket, 0);
        queue.await(inMillis(1_000)); // spends the only token

        long start = System.nanoTime();
        assertFalse(queue.await(inMillis(1_000)));
        assertTrue(elapsedMillis(start) < 40, "refused without waiting for the next token");
    }

    // Waiting requests are released one at a time, in arrival order, at the bucket's rate
    @Test
    void releasesInArrivalOrderAtTheRate() throws Exception {
        PacedQueue queue = new PacedQueue(bucket, 5);
        queue.await(inMillis(1_000)); // spends the only token, so the next three must wait
        List<Integer> served = new CopyOnWriteArrayList<>();
        long start = System.nanoTime();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 1; i <= 3; i++) {
                int id = i;
                executor.submit(() -> { if (queue.await(inMillis(2_000))) served.add(id); return null; });
                awaitQueued(queue, i); // so arrival order is certain
            }
        }

        assertEquals(List.of(1, 2, 3), served);
        assertTrue(elapsedMillis(start) >= 140, "three tokens at 50 ms each, so about 150 ms");
    }

    // A newcomer can't take a token that appears while the front is still asleep; it must wait behind it
    @Test
    void newcomerCannotJumpTheLine() throws Exception {
        AtomicLong fakeNow = new AtomicLong(); // the bucket's clock moves only when we say, while the front really sleeps
        PacedQueue queue = new PacedQueue(new TokenBucket(1, 1, fakeNow::get), 5);
        queue.await(inMillis(1_000)); // spends the only token; the next is 1 s away on the fake clock

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Boolean> front = executor.submit(() -> queue.await(inMillis(3_000))); // sleeps about 1 s for its token
            awaitQueued(queue, 1);

            fakeNow.addAndGet(TimeUnit.SECONDS.toNanos(1)); // a token is there now, but the front hasn't woken yet
            assertFalse(queue.await(inMillis(100)), "the newcomer must not take the front's token");
            assertTrue(front.get(3, TimeUnit.SECONDS), "the front gets it when it wakes");
        }
    }

    // A request whose deadline passes in line is dropped, so it's never sent too late to finish
    @Test
    void expiredRequestIsDropped() throws InterruptedException {
        PacedQueue queue = new PacedQueue(bucket, 5);
        queue.await(inMillis(1_000));

        long start = System.nanoTime();
        assertFalse(queue.await(inMillis(20))); // the next token is 50 ms away
        long waited = elapsedMillis(start);
        assertTrue(waited >= 20 && waited < 45, "gave up at its 20 ms deadline, not at the token, was " + waited);
        assertEquals(0, queue.queued(), "it left the line");
    }

    // An expired request at the front doesn't hold up the ones behind it
    @Test
    void expiredFrontDoesNotBlockTheRest() throws Exception {
        PacedQueue queue = new PacedQueue(bucket, 5);
        queue.await(inMillis(1_000));

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Boolean> impatient = executor.submit(() -> queue.await(inMillis(10)));
            awaitQueued(queue, 1);
            Future<Boolean> patient = executor.submit(() -> queue.await(inMillis(2_000)));

            assertFalse(impatient.get(1, TimeUnit.SECONDS));
            assertTrue(patient.get(1, TimeUnit.SECONDS));
        }
    }

    // When the line is full a newcomer is refused at once instead of waiting
    @Test
    void fullLineRefusesAtOnce() throws Exception {
        PacedQueue queue = new PacedQueue(bucket, 1);
        queue.await(inMillis(1_000));

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Boolean> first = executor.submit(() -> queue.await(inMillis(2_000)));
            awaitQueued(queue, 1);

            long start = System.nanoTime();
            assertFalse(queue.await(inMillis(2_000)));
            assertTrue(elapsedMillis(start) < 40, "refused without waiting");
            assertTrue(first.get(1, TimeUnit.SECONDS));
        }
    }

    // An interrupted waiter leaves the line, so it can't block the ones behind it
    @Test
    void interruptedWaiterLeavesTheLine() throws Exception {
        PacedQueue queue = new PacedQueue(bucket, 5);
        queue.await(inMillis(1_000));

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Boolean> interrupted = executor.submit(() -> queue.await(inMillis(5_000)));
            awaitQueued(queue, 1);
            interrupted.cancel(true); // interrupts the waiting thread

            awaitQueued(queue, 0);
            assertTrue(queue.await(inMillis(2_000)), "the line is free again");
        }
    }

    // A negative line length makes no sense, so it's a config error
    @Test
    void rejectsNegativeLine() {
        assertThrows(IllegalArgumentException.class, () -> new PacedQueue(bucket, -1));
    }

    private static long inMillis(long millis) {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
    }

    private static long elapsedMillis(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    // Waits (bounded) until the line holds exactly `count` requests; avoids guessing with a sleep
    private static void awaitQueued(PacedQueue queue, int count) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (queue.queued() != count) {
            assertTrue(System.nanoTime() < deadline, "line never reached " + count);
            Thread.onSpinWait();
        }
    }
}
