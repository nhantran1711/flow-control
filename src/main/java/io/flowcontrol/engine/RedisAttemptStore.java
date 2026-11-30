package io.flowcontrol.engine;

import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import tools.jackson.databind.json.JsonMapper;

/** Idempotency records in Redis, shared by every instance and kept across restarts; compare-and-set via Lua, which Redis runs as one step. */
public final class RedisAttemptStore implements AttemptStore {

    // Settled keys are kept a day (Stripe does the same); in progress and UNKNOWN are kept until settled: they may have charged
    private static final Duration SETTLED_TTL = Duration.ofHours(24);

    private static final JsonMapper JSON = JsonMapper.builder().build();

    // ARGV: expected value, new value, TTL in ms (0 = none). Compare and write in one step, so nobody can slip in between
    private static final RedisScript<Long> REPLACE = RedisScript.of("""
            if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
            if ARGV[3] == '0' then redis.call('SET', KEYS[1], ARGV[2]) else redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3]) end
            return 1""", Long.class);

    // ARGV: expected value. Delete only what we expect, never a newer attempt another instance stored
    private static final RedisScript<Long> REMOVE = RedisScript.of("""
            if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
            return redis.call('DEL', KEYS[1])""", Long.class);

    // The stored form: a provider by its id (a Provider object can't be stored); outcome null while in progress
    record Stored(long amountCents, String provider, ChargeOutcome outcome, String reference, long latencyNanos) {}

    private final StringRedisTemplate redis;
    private final Map<String, Provider> providers;

    public RedisAttemptStore(StringRedisTemplate redis, List<Provider> providers) {
        this.redis = redis;
        this.providers = providers.stream().collect(Collectors.toUnmodifiableMap(Provider::getId, Function.identity()));
    }

    @Override
    public Attempt putIfAbsent(Key key, Attempt attempt) {
        while (true) {
            // SET NX: of any number of instances claiming one key at once, exactly one gets true
            if (Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(redisKey(key), write(attempt)))) {
                return null;
            }
            Attempt existing = get(key);
            if (existing != null) {
                return existing;
            }
            // freed between our SET and GET: try to claim it again
        }
    }

    @Override
    public Attempt get(Key key) {
        String value = redis.opsForValue().get(redisKey(key));
        return value == null ? null : read(value);
    }

    @Override
    public boolean replace(Key key, Attempt expected, Attempt updated) {
        
        long ttl = updated.settled() ? SETTLED_TTL.toMillis() : 0;
        
        return redis.execute(REPLACE, List.of(redisKey(key)), write(expected), write(updated), Long.toString(ttl)) == 1L;
    }

    @Override
    public boolean remove(Key key, Attempt expected) {
        return redis.execute(REMOVE, List.of(redisKey(key)), write(expected)) == 1L;
    }

    private static String redisKey(Key key) {
        return "attempt:" + key.forProvider();
    }

    // Deterministic: the same attempt always gives the same text, which is what the scripts compare
    private static String write(Attempt attempt) {
        ChargeResult result = attempt.result();
        
        return JSON.writeValueAsString(result == null
                ? new Stored(attempt.amountCents(), attempt.provider().getId(), null, null, 0)
                : new Stored(attempt.amountCents(), attempt.provider().getId(), result.outcome(), result.reference(), result.latency().toNanos()));
    }

    private Attempt read(String value) {
        Stored stored = JSON.readValue(value, Stored.class);
        Provider provider = providers.get(stored.provider());
        
        if (provider == null) {
            throw new IllegalStateException("stored attempt names unknown provider " + stored.provider()); // config changed under live keys
        }
        
        ChargeResult result = stored.outcome() == null ? null : new ChargeResult(stored.outcome(), stored.reference(), Duration.ofNanos(stored.latencyNanos()));
        
        return new Attempt(stored.amountCents(), provider, result);
    }
}
