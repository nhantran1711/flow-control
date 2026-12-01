package io.flowcontrol.engine;

import io.flowcontrol.FlowControlConfig;
import io.flowcontrol.engine.AttemptStore.Attempt;
import io.flowcontrol.engine.AttemptStore.Key;
import io.flowcontrol.limit.Admission;
import io.flowcontrol.limit.RetryBudget;
import io.flowcontrol.limit.Priority;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import io.flowcontrol.routing.Router;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;
import java.io.Serial;
import java.time.Duration;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/** Charges through the router, at most once per idempotency key, and resolves UNKNOWN charges by asking the provider. */
@Service
public class ChargeService {

    /** The answer to a charge request; `replayed` means it's the stored result of an earlier request with the same key. */
    public record Charge(ChargeOutcome outcome, String provider, String reference, Duration latency, boolean replayed) {}
        
    // Stands in for a provider's answer when it has no record of the key: the request never arrived, so nothing was charged
    private static final ChargeResult NEVER_ARRIVED = new ChargeResult(ChargeOutcome.FAILED, null, Duration.ZERO);

    /** Thrown when a key can't be used right now, or was already used for a different request. */
    public static class IdempotencyConflict extends RuntimeException {

        /** Why the key was refused. */
        public enum Reason { IN_PROGRESS, DIFFERENT_REQUEST }

        // Exceptions are Serializable, so they declare a version number for their serialized form
        @Serial
        private static final long serialVersionUID = 1L;

        private final Reason reason;

        public IdempotencyConflict(Reason reason, String message) {
            super(message);
            this.reason = reason;
        }

        public Reason reason() {
            return reason;
        }
    }

    // Every key seen so far: in this process, or in Redis so all instances share them and a restart keeps them (step 39)
    private final AttemptStore attempts;

    private final Router router;
    private final Duration timeout;
    private final boolean spillover;
    private final FlowControlConfig.Retry retry;

    // Each new charge earns budget.ratio of a retry; at most 10 saved up, so a short run of failures can still be retried
    private final RetryBudget retryBudget;

    // Set by the controller in systemic trouble: retries would only spend capacity that every provider is short of
    private volatile boolean retriesPaused = false;

    // UNKNOWNs waiting to be reconciled live in the store too (step 40), so any instance can finish another's work
    private final FlowControlConfig.Reconcile reconcileSettings;

    // A charge in progress for longer than its timeout plus this has lost its instance (crashed mid-charge): it's treated as UNKNOWN.
    // Generous, so a merely slow instance (a GC pause) is never mistaken for a dead one
    private static final Duration IN_PROGRESS_GRACE = Duration.ofSeconds(5);

    // How long a reconciler keeps the keys it took before another instance may take them (lookups are reads, so overlap is harmless)
    private static final Duration LEASE = Duration.ofSeconds(5);
    private static final Logger log = LoggerFactory.getLogger(ChargeService.class);

    // Caps new charges per merchant and across the whole API (this instance's, or shared in Redis); replays and status checks never spend from them
    private final Admission admission;

    // Remembers keys in this process only (the tests and the benchmark)
    public ChargeService(Router router, FlowControlConfig.Settings settings) {
        this(router, settings, new AttemptStore.InMemory(), new Admission.Local(settings.globalLimitPerSecond(), settings.merchantLimitPerSecond()));
    }

    @Autowired // the server's constructor: store and limits come from FlowControlConfig (flowcontrol.idempotency-store, limit-store)
    public ChargeService(Router router, FlowControlConfig.Settings settings, AttemptStore attempts, Admission admission) {
        this.attempts = attempts;
        this.admission = admission;
        this.router = router;
        this.timeout = settings.timeout();
        this.spillover = settings.spillover();
        this.retry = settings.retry();
        this.retryBudget = new RetryBudget(retry.budget(), 10);
        this.reconcileSettings = settings.reconcile();
    }

    // A charge with no priority given is treated as a customer waiting at checkout
    public Charge charge(String merchant, String key, long amountCents) throws InterruptedException {
        return charge(merchant, key, amountCents, Priority.INTERACTIVE);
    }

    // Every charge timed into flowcontrol.charges by outcome, priority and provider (step 51); a no-op outside Spring (no registry)
    public Charge charge(String merchant, String key, long amountCents, Priority priority) throws InterruptedException {
        long start = System.nanoTime();
        
        String outcome = "ERROR", provider = "none"; // ERROR: an exception, e.g. the idempotency store unreachable (503)
        
        try {
            Charge charge = chargeUnmeasured(merchant, key, amountCents, priority);
            
            outcome = charge.outcome().name();
            provider = charge.provider() == null ? "none" : charge.provider();
            
            return charge;
        } finally {
            Timer.builder("flowcontrol.charges").tag("outcome", outcome).tag("priority", priority.name()).tag("provider", provider)
                    .register(Metrics.globalRegistry).record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }

    private Charge chargeUnmeasured(String merchant, String key, long amountCents, Priority priority) throws InterruptedException {
        Key id = new Key(merchant, key);

        // 1. Choose the provider first, so the claim records where the charge went and it can be looked up there later
        Provider provider = router.pick();
        Attempt sent = new Attempt(amountCents, provider, null);

        // 2. Claim the key atomically: only one request per key ever gets past this line
        Attempt existing = attempts.putIfAbsent(id, sent);
        if (existing != null) {
            return retry(id, existing, amountCents, priority);
        }

        // 3. Check the rate limits: if either is full, free the key and return THROTTLED
        if (!admission.tryAcquire(merchant, priority)) {
            attempts.remove(id, sent);
            return new Charge(ChargeOutcome.THROTTLED, null, null, Duration.ZERO, false);
        }

        // 4. We own the key: charge, spilling over if a provider refuses for capacity and retrying elsewhere if one fails
        // A safety net first: if this instance dies before storing the outcome, another one finds the key here and looks it up
        long claimed = attempts.now();
        attempts.schedule(id, claimed, 0, claimed + timeout.plus(IN_PROGRESS_GRACE).toNanos());
        retryBudget.deposit(); // a real new charge, so retries may grow with it
        long start = System.nanoTime();
        Set<Provider> tried = new HashSet<>();
        int retries = 0;
        ChargeResult result;
        while (true) {
            tried.add(provider);
            Duration left = timeout.minusNanos(System.nanoTime() - start); // every provider shares the caller's one timeout
            try {
                result = provider.charge(id.forProvider(), amountCents, left, priority);
            } catch (InterruptedException | RuntimeException e) {
                // The request may already be at the provider, so hold the key as UNKNOWN rather than freeing it
                attempts.replace(id, sent, sent.withResult(new ChargeResult(ChargeOutcome.UNKNOWN, null, Duration.ZERO)));
                awaitReconciliation(id);
                throw e;
            }

            // Both REJECTED and FAILED charged nothing, so another provider may try: REJECTED spills over at once,
            // FAILED is retried after a backoff. UNKNOWN never moves: it may already be charged
            boolean spill = spillover && result.outcome() == ChargeOutcome.REJECTED;
            boolean again = result.outcome() == ChargeOutcome.FAILED && retries < retry.maxRetries() && !retriesPaused;
            if (!(spill || again) || !timeLeft(start)) {
                break;
            }
            // Find somewhere to go first, so a retry is never paid for when there's no provider left to try
            Provider next = router.pickOther(tried);
            if (next == null) {
                break;
            }
            if (again) {
                Duration wait = retry.delay(retries, ThreadLocalRandom.current().nextDouble());
                if (!timeLeft(start, wait)) {
                    break; // the wait alone would use up the caller's time
                }
                if (!retryBudget.tryRetry()) {
                    break; // retries are already at their share of traffic: answer FAILED rather than pile on
                }
                retries++;
                Thread.sleep(wait);
            }

            // Record the move before sending, so a lookup always asks the provider that has the request
            Attempt moved = new Attempt(amountCents, next, null);
            attempts.replace(id, sent, moved);
            sent = moved;
            provider = next;
        }

        // The caller waited for every provider tried, not just the last one
        result = new ChargeResult(result.outcome(), result.reference(), Duration.ofNanos(System.nanoTime() - start));

        // 5. Nothing charged: free the key so a retry can try again. Otherwise remember the result for retries
        if (result.outcome().nothingCharged()) {
            attempts.remove(id, sent);
            attempts.unschedule(id);
        } else {
            attempts.replace(id, sent, sent.withResult(result)); // we hold the key, so nobody else changed it
            if (result.outcome() == ChargeOutcome.UNKNOWN) {
                awaitReconciliation(id);
            } else {
                attempts.unschedule(id);
            }
        }

        return toCharge(sent.withResult(result), false);
    }

    private boolean timeLeft(long startNanos) {
        return timeLeft(startNanos, Duration.ZERO);
    }

    // True if, after waiting `wait`, some of the caller's timeout would still be left
    private boolean timeLeft(long startNanos, Duration wait) {
        return System.nanoTime() - startNanos + wait.toNanos() < timeout.toNanos();
    }

    // How long a throttled merchant should wait before trying again: until both its own and the global limit allow it
    public Duration retryAfter(String merchant) {
        return admission.retryAfter(merchant);
    }

    // Every 50 ms in the server (@EnableScheduling): settles what it can, on the store's clock (shared by every instance)
    @Scheduled(fixedDelay = 50)
    public void reconcileNow() {
        int settled = reconcile(attempts.now());
        if (settled > 0) {
            log.info("Reconciled {} UNKNOWN charge(s); {} still open, {} dead letters", settled, openUnknowns(), deadLetterCount());
        }
    }

    // Looks up each UNKNOWN that's due at the provider that has it; returns how many were settled. `now` is on the store's clock
    public int reconcile(long now) {
        int settled = 0;
        for (AttemptStore.Pending due : attempts.takeDue(now, LEASE, 100)) {
            Key id = due.key();
            Attempt attempt = attempts.get(id);

            // Settled meanwhile (its own instance finished, or the client's GET or retry): nothing left to do
            if (attempt == null || attempt.settled()) {
                attempts.unschedule(id);
                continue;
            }

            // Still in progress past its timeout + grace: the instance that owned it died mid-charge, so from here on it's an UNKNOWN
            if (attempt.result() == null) {
                Attempt unknown = attempt.withResult(new ChargeResult(ChargeOutcome.UNKNOWN, null, Duration.ZERO));
                if (!attempts.replace(id, attempt, unknown)) {
                    continue; // its owner stored an answer just now; the next pass will see it
                }
                log.warn("Charge {} for {} was left in progress (its instance died?): now UNKNOWN, looking it up at {}", id.key(), id.merchant(), attempt.provider().getId());
                attempt = unknown;
            }

            if (resolve(id, attempt).result().outcome() != ChargeOutcome.UNKNOWN) {
                attempts.unschedule(id);
                settled++;
            } else if (now - due.since() >= reconcileSettings.giveUpAfter().toNanos()) {
                // Unknown for too long: a person must check with the provider. The key stays held, so it can never be charged twice
                attempts.deadLetter(id);
                log.warn("Charge {} for {} still UNKNOWN at {} after {}: parked as a dead letter",
                        id.key(), id.merchant(), attempt.provider().getId(), reconcileSettings.giveUpAfter());
            } else {
                int lookups = due.lookups() + 1;
                attempts.schedule(id, due.since(), lookups, now + reconcileSettings.interval(lookups).toNanos());
            }
        }
        return settled;
    }

    public void pauseRetries(boolean paused) {
        this.retriesPaused = paused;
    }

    // How many UNKNOWNs are still being reconciled, and which ones were given up on
    public int openUnknowns() {
        return attempts.scheduled();
    }

    public int deadLetterCount() {
        return attempts.deadLetters();
    }

    private void awaitReconciliation(Key id) {
        long now = attempts.now();
        attempts.schedule(id, now, 0, now + reconcileSettings.interval(0).toNanos());
    }

    // What we know about this merchant's key, asking the provider first if it's still unresolved; empty if never seen
    public Optional<Charge> status(String merchant, String key) {
        // 1. Look up the key in our memory, which may be unresolved (still in progress or UNKNOWN after a timeout)
        Key id = new Key(merchant, key);
        Attempt attempt = attempts.get(id);

        // 2. If we don't know, or if we do but it's still unresolved, ask the provider what happened to the request with this key
        if (attempt == null) {
            return Optional.empty();
        }

        // 3. If the provider still doesn't know, return UNKNOWN; if it finished, return its result; if it never arrived, return empty
        if (attempt.result() == null) {
            return Optional.of(toCharge(attempt.withResult(new ChargeResult(ChargeOutcome.UNKNOWN, null, Duration.ZERO)), true));
        }
        return Optional.of(toCharge(isUnresolved(attempt) ? resolve(id, attempt) : attempt, true));
    }

    // Another request with a key we've seen: never charge twice, only report, unless the provider confirms nothing was charged
    private Charge retry(Key id, Attempt existing, long amountCents, Priority priority) throws InterruptedException {

        // The first request was for a different amount, so this one can't be the same payment
        if (existing.amountCents() != amountCents) {
            throw new IdempotencyConflict(IdempotencyConflict.Reason.DIFFERENT_REQUEST,
                    "key " + id.key() + " was already used for a charge of " + existing.amountCents() + " cents");
        }

        // The first request is still waiting for its answer, so this one can't be satisfied yet
        if (existing.result() == null) {
            throw new IdempotencyConflict(IdempotencyConflict.Reason.IN_PROGRESS,
                    "a charge with key " + id.key() + " is still in progress");
        }

        // The first request ended UNKNOWN: ask the same provider what really happened before deciding anything
        Attempt known = existing.result().outcome() == ChargeOutcome.UNKNOWN ? resolve(id, existing) : existing;

        // The provider confirms nothing was charged, and resolve() freed the key, so this retry can charge for real
        if (known.result().outcome().nothingCharged()) {
            return charge(id.merchant(), id.key(), amountCents, priority);
        }

        return toCharge(known, true);
    }

    // Asks the provider that got the request what happened, and updates what we remember once the answer is final
    private Attempt resolve(Key id, Attempt attempt) {
        
        // 1. Ask the provider what happened to the request with this key, which may still be running or may have finished
        ChargeResult actual = attempt.provider().lookup(id.forProvider()).orElse(NEVER_ARRIVED);
        Attempt known = attempt.withResult(actual);

        // The provider still doesn't know what happened, so we can't decide yet
        if (actual.outcome() == ChargeOutcome.UNKNOWN) {
            return known; // still running at the provider: ask again later
        }

        // Conditional updates, so we never overwrite a newer attempt that another request stored meanwhile
        if (actual.outcome().nothingCharged()) {
            attempts.remove(id, attempt);
        } else {
            attempts.replace(id, attempt, known);
        }

        return known;
    }

    // True while we don't know the final outcome yet: still in progress here, or UNKNOWN after a timeout
    private static boolean isUnresolved(Attempt attempt) {
        return attempt.result() == null || attempt.result().outcome() == ChargeOutcome.UNKNOWN;
    }

    // Converts the internal Attempt to the public Charge, which includes whether this is a replay of an earlier request
    private static Charge toCharge(Attempt attempt, boolean replayed) {
        ChargeResult result = attempt.result();
        return new Charge(result.outcome(), attempt.provider().getId(), result.reference(), result.latency(), replayed);
    }
}
