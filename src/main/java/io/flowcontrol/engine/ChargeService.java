package io.flowcontrol.engine;

import io.flowcontrol.FlowControlConfig;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.SimulatedProvider;
import io.flowcontrol.routing.Router;
import java.io.Serial;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Service;

/** Charges through the router, at most once per idempotency key. */
@Service
public class ChargeService {

    /** The answer to a charge request; `replayed` means it's the stored result of an earlier request with the same key. */
    public record Charge(ChargeOutcome outcome, String provider, String reference, Duration latency, boolean replayed) {}



    /** Thrown when a key can't be used right now, or was already used for a different request. */
    public static class IdempotencyConflict extends RuntimeException {

        /** Why the key was refused. */
        public enum Reason { IN_PROGRESS, DIFFERENT_REQUEST }

        // Exceptions are Serializable, so they declare a version number for their serialized form
        @Serial
        private static final long serialVersionUID = 1L;

        private final Reason reason;

        IdempotencyConflict(Reason reason, String message) {
            super(message);
            this.reason = reason;
        }

        public Reason reason() {
            return reason;
        }
    }

    // What we remember about one key: the request, and its result once there is one (null while in progress)
    private record Attempt(long amountCents, String provider, ChargeResult result) {}

    // Every key seen so far; in memory for now, so it's lost on restart (Redis in week 6)
    private final Map<String, Attempt> attempts = new ConcurrentHashMap<>();

    private final Router router;
    private final Duration timeout;

    public ChargeService(Router router, FlowControlConfig.Settings settings) {
        this.router = router;
        this.timeout = settings.timeout();
    }

    public Charge charge(String key, long amountCents) throws InterruptedException {

        // 1. Claim the key atomically: only one request per key ever gets past this line
        Attempt existing = attempts.putIfAbsent(key, new Attempt(amountCents, null, null));
        if (existing != null) {
            return replay(key, existing, amountCents);
        }

        // 2. We own the key: route and charge
        SimulatedProvider provider = router.pick();
        ChargeResult result;

        try {
            result = provider.charge(amountCents, timeout);

        } catch (InterruptedException | RuntimeException e) {
            // The request may already be at the provider, so hold the key as UNKNOWN rather than freeing it
            ChargeResult unknown = new ChargeResult(ChargeOutcome.UNKNOWN, null, Duration.ZERO);
            attempts.put(key, new Attempt(amountCents, provider.getId(), unknown));
            
            throw e;
        }

        // 3. Nothing charged: free the key so a retry can try again. Otherwise remember the result for retries
        if (result.outcome().nothingCharged()) {
            attempts.remove(key);
        } else {
            attempts.put(key, new Attempt(amountCents, provider.getId(), result));
        }

        return new Charge(result.outcome(), provider.getId(), result.reference(), result.latency(), false);
    }

    // A second request with a key we've seen: never charge again, only report what the first one did
    private static Charge replay(String key, Attempt existing, long amountCents) {
        
        // The first request was for a different amount, or is still in progress, so the second request can't be satisfied
        if (existing.amountCents() != amountCents) {
            throw new IdempotencyConflict(IdempotencyConflict.Reason.DIFFERENT_REQUEST,
                    "key " + key + " was already used for a charge of " + existing.amountCents() + " cents");
        }

        // The first request is still in progress, so the second request can't be satisfied yet
        if (existing.result() == null) {
            throw new IdempotencyConflict(IdempotencyConflict.Reason.IN_PROGRESS,
                    "a charge with key " + key + " is still in progress");
        }

        // The first request is done, so the second request can report its result without charging again
        ChargeResult first = existing.result();

        return new Charge(first.outcome(), existing.provider(), first.reference(), first.latency(), true);
    }
}
