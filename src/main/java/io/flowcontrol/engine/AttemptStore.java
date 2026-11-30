package io.flowcontrol.engine;

import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Where ChargeService remembers each idempotency key and the follow-ups it owes; every change is conditional, so two requests (or instances) never overwrite each other. */
public interface AttemptStore {

    /** One merchant's idempotency key: two merchants using "order-1" are two different charges. */
    record Key(String merchant, String key) {

        // The key the provider sees: unique per merchant, and the same every time; the length prefix makes it unambiguous
        public String forProvider() {
            return merchant.length() + ":" + merchant + ":" + key;
        }
    }

    /** What we remember about one key: the request, where it was sent, and its result (null while in progress). */
    record Attempt(long amountCents, Provider provider, ChargeResult result) {

        public Attempt withResult(ChargeResult newResult) {
            return new Attempt(amountCents, provider, newResult);
        }

        // Final (APPROVED or DECLINED): can be forgotten after a while; in progress or UNKNOWN never can, it may have charged
        public boolean settled() {
            return result != null && result.outcome() != ChargeOutcome.UNKNOWN;
        }
    }

    /** Claims the key: returns null if this call stored the attempt, else the attempt already there. */
    Attempt putIfAbsent(Key key, Attempt attempt);

    /** The attempt for this key, or null if it's free. */
    Attempt get(Key key);

    /** Swaps in `updated` only if the key still holds `expected`. */
    boolean replace(Key key, Attempt expected, Attempt updated);

    /** Frees the key only if it still holds `expected`. */
    boolean remove(Key key, Attempt expected);

    /** A key waiting for a follow-up lookup: since when, and how many lookups so far. */
    record Pending(Key key, long since, int lookups) {}

    /** The clock for `since` and due times, in nanoseconds; shared by every instance that uses this store. */
    long now();

    /** Adds the key to the follow-up queue, or moves it, due at `dueAt`. */
    void schedule(Key key, long since, int lookups, long dueAt);

    /** Takes up to `max` due keys and pushes each back by `lease`, so no other instance takes them meanwhile; if this one dies, they come due again. */
    List<Pending> takeDue(long now, Duration lease, int max);

    /** Removes the key from the follow-up queue: it's settled. */
    void unschedule(Key key);

    /** Moves the key from the queue to the dead letters, for a person to check; its record stays, so it's never charged twice. */
    void deadLetter(Key key);

    /** How many keys are waiting for a follow-up, and how many were given up on. */
    int scheduled();

    int deadLetters();

    /** In this process only: lost on restart and invisible to other instances (fine for one instance, the tests and the benchmark). */
    final class InMemory implements AttemptStore {

        private record Due(long since, int lookups, long dueAt) {}

        private final Map<Key, Attempt> attempts = new ConcurrentHashMap<>();
        private final Map<Key, Due> pending = new ConcurrentHashMap<>();
        private final Set<Key> deadLetters = ConcurrentHashMap.newKeySet();

        @Override
        public Attempt putIfAbsent(Key key, Attempt attempt) {
            return attempts.putIfAbsent(key, attempt);
        }

        @Override
        public Attempt get(Key key) {
            return attempts.get(key);
        }

        @Override
        public boolean replace(Key key, Attempt expected, Attempt updated) {
            return attempts.replace(key, expected, updated);
        }

        @Override
        public boolean remove(Key key, Attempt expected) {
            return attempts.remove(key, expected);
        }

        // One process, so its own monotonic clock will do
        @Override
        public long now() {
            return System.nanoTime();
        }

        @Override
        public void schedule(Key key, long since, int lookups, long dueAt) {
            pending.put(key, new Due(since, lookups, dueAt));
        }

        @Override
        public List<Pending> takeDue(long now, Duration lease, int max) {
            List<Pending> taken = new ArrayList<>();
            for (Key key : pending.keySet()) {
                if (taken.size() >= max) {
                    break;
                }
                // compute() is atomic per key, so two reconcilers can't both take the same one
                Due[] took = new Due[1];
                pending.computeIfPresent(key, (k, due) -> {
                    if (due.dueAt() > now) {
                        return due;
                    }
                    took[0] = due;
                    return new Due(due.since(), due.lookups(), now + lease.toNanos());
                });
                if (took[0] != null) {
                    taken.add(new Pending(key, took[0].since(), took[0].lookups()));
                }
            }
            return taken;
        }

        @Override
        public void unschedule(Key key) {
            pending.remove(key);
        }

        @Override
        public void deadLetter(Key key) {
            pending.remove(key);
            deadLetters.add(key);
        }

        @Override
        public int scheduled() {
            return pending.size();
        }

        @Override
        public int deadLetters() {
            return deadLetters.size();
        }
    }
}
