package io.flowcontrol.engine;

import io.flowcontrol.FlowControlConfig;
import io.flowcontrol.limit.KeyedLimiter;
import io.flowcontrol.limit.RetryBudget;
import io.flowcontrol.limit.Priority;
import io.flowcontrol.limit.TokenBucket;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import io.flowcontrol.routing.Router;
import java.io.Serial;
import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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

    // What we remember about one key: the request, where it was sent, and its result (null while in progress)
    private record Attempt(long amountCents, Provider provider, ChargeResult result) {

        Attempt withResult(ChargeResult newResult) {
            return new Attempt(amountCents, provider, newResult);
        }
    }


    // An idempotency key belongs to one merchant, so two merchants using "order-1" are two different charges
    private record ChargeKey(String merchant, String key) {

        // The key the provider sees: unique per merchant, and the same every time; the length prefix makes it unambiguous
        String forProvider() {
            return merchant.length() + ":" + merchant + ":" + key;
        }
    }

    // Every key seen so far; in memory for now, so it's lost on restart (Redis in week 6)
    private final Map<ChargeKey, Attempt> attempts = new ConcurrentHashMap<>();

    private final Router router;
    private final Duration timeout;
    private final boolean spillover;
    private final FlowControlConfig.Retry retry;

    // Each new charge earns budget.ratio of a retry; at most 10 saved up, so a short run of failures can still be retried
    private final RetryBudget retryBudget;

    // Set by the controller in systemic trouble: retries would only spend capacity that every provider is short of
    private volatile boolean retriesPaused = false;

    // UNKNOWNs waiting to be reconciled: since when, how many lookups so far, and when the next one is due (System.nanoTime())
    private record Pending(long since, int lookups, long nextAt) {}

    private final Map<ChargeKey, Pending> pending = new ConcurrentHashMap<>();
    private final Set<ChargeKey> deadLetters = ConcurrentHashMap.newKeySet();
    private final FlowControlConfig.Reconcile reconcileSettings;
    private static final Logger log = LoggerFactory.getLogger(ChargeService.class);

    // Most merchants tracked at once; a flood of made-up Merchant-Ids can't grow memory past this
    private static final int MAX_TRACKED_MERCHANTS = 10_000;

    // Caps new charges across the whole API, and per merchant; replays and status checks never spend from them
    private final TokenBucket globalLimit;
    private final KeyedLimiter merchantLimits;

    public ChargeService(Router router, FlowControlConfig.Settings settings) {
        this.router = router;
        this.timeout = settings.timeout();
        this.spillover = settings.spillover();
        this.retry = settings.retry();
        this.retryBudget = new RetryBudget(retry.budget(), 10);
        this.reconcileSettings = settings.reconcile();
        this.globalLimit = TokenBucket.perSecond(settings.globalLimitPerSecond());
        this.merchantLimits = new KeyedLimiter(() -> TokenBucket.perSecond(settings.merchantLimitPerSecond()), MAX_TRACKED_MERCHANTS);
    }

    // A charge with no priority given is treated as a customer waiting at checkout
    public Charge charge(String merchant, String key, long amountCents) throws InterruptedException {
        return charge(merchant, key, amountCents, Priority.INTERACTIVE);
    }

    public Charge charge(String merchant, String key, long amountCents, Priority priority) throws InterruptedException {
        ChargeKey id = new ChargeKey(merchant, key);

        // 1. Choose the provider first, so the claim records where the charge went and it can be looked up there later
        Provider provider = router.pick();
        Attempt sent = new Attempt(amountCents, provider, null);

        // 2. Claim the key atomically: only one request per key ever gets past this line
        Attempt existing = attempts.putIfAbsent(id, sent);
        if (existing != null) {
            return retry(id, existing, amountCents, priority);
        }

        // 3. Check the rate limits: if either is full, free the key and return THROTTLED
        if (!merchantLimits.tryAcquire(merchant) || !globalLimit.tryAcquire()) {
            attempts.remove(id, sent);
            return new Charge(ChargeOutcome.THROTTLED, null, null, Duration.ZERO, false);
        }

        // 4. We own the key: charge, spilling over if a provider refuses for capacity and retrying elsewhere if one fails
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
                attempts.put(id, sent.withResult(new ChargeResult(ChargeOutcome.UNKNOWN, null, Duration.ZERO)));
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
        } else {
            attempts.put(id, sent.withResult(result));
            if (result.outcome() == ChargeOutcome.UNKNOWN) {
                awaitReconciliation(id);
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

        // 1. How long until this merchant's bucket has a token, or zero if it isn't tracked (it would get a full bucket)
        Duration own = merchantLimits.timeUntilNextToken(merchant);

        // 2. How long until the global bucket has a token, or zero if it isn't tracked (it would get a full bucket)
        Duration global = globalLimit.timeUntilNextToken();

        return own.compareTo(global) > 0 ? own : global;
    }

    // Every 50 ms in the server (@EnableScheduling): settles what it can
    @Scheduled(fixedDelay = 50)
    public void reconcileNow() {
        int settled = reconcile(System.nanoTime());
        if (settled > 0) {
            log.info("Reconciled {} UNKNOWN charge(s); {} still open, {} dead letters", settled, openUnknowns(), deadLetterCount());
        }
    }

    // Looks up each UNKNOWN that's due at the provider that has it; returns how many were settled. `now` is a System.nanoTime() value
    public int reconcile(long now) {
        int settled = 0;
        for (Map.Entry<ChargeKey, Pending> entry : pending.entrySet()) {
            ChargeKey id = entry.getKey();
            Pending due = entry.getValue();
            if (due.nextAt() > now) {
                continue;
            }

            // Settled meanwhile, e.g. by the client's own GET or retry: nothing left to do
            Attempt attempt = attempts.get(id);
            if (attempt == null || attempt.result() == null || attempt.result().outcome() != ChargeOutcome.UNKNOWN) {
                pending.remove(id, due);
                continue;
            }

            if (resolve(id, attempt).result().outcome() != ChargeOutcome.UNKNOWN) {
                pending.remove(id, due);
                settled++;
            } else if (now - due.since() >= reconcileSettings.giveUpAfter().toNanos()) {
                // Unknown for too long: a person must check with the provider. The key stays held, so it can never be charged twice
                pending.remove(id, due);
                deadLetters.add(id);
                log.warn("Charge {} for {} still UNKNOWN at {} after {}: parked as a dead letter",
                        id.key(), id.merchant(), attempt.provider().getId(), reconcileSettings.giveUpAfter());
            } else {
                int lookups = due.lookups() + 1;
                pending.replace(id, due, new Pending(due.since(), lookups, now + reconcileSettings.interval(lookups).toNanos()));
            }
        }
        return settled;
    }

    public void pauseRetries(boolean paused) {
        this.retriesPaused = paused;
    }

    // How many UNKNOWNs are still being reconciled, and which ones were given up on
    public int openUnknowns() {
        return pending.size();
    }

    public int deadLetterCount() {
        return deadLetters.size();
    }

    private void awaitReconciliation(ChargeKey id) {
        long now = System.nanoTime();
        pending.put(id, new Pending(now, 0, now + reconcileSettings.interval(0).toNanos()));
    }

    // What we know about this merchant's key, asking the provider first if it's still unresolved; empty if never seen
    public Optional<Charge> status(String merchant, String key) {
        // 1. Look up the key in our memory, which may be unresolved (still in progress or UNKNOWN after a timeout)
        ChargeKey id = new ChargeKey(merchant, key);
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
    private Charge retry(ChargeKey id, Attempt existing, long amountCents, Priority priority) throws InterruptedException {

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
    private Attempt resolve(ChargeKey id, Attempt attempt) {
        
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
