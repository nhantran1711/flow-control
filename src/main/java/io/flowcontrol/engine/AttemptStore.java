package io.flowcontrol.engine;

import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Where ChargeService remembers each idempotency key; every change is conditional, so two requests (or instances) never overwrite each other. */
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

    /** In this process only: lost on restart and invisible to other instances (fine for one instance, the tests and the benchmark). */
    final class InMemory implements AttemptStore {

        private final Map<Key, Attempt> attempts = new ConcurrentHashMap<>();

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
    }
}
