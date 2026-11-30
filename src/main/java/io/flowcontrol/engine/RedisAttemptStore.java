package io.flowcontrol.engine;

import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import java.time.Duration;
import java.util.ArrayList;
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

    private static final String PENDING = "pending";            // sorted set: key -> due time (wall-clock ns)
    private static final String PENDING_INFO = "pending:info";  // hash: key -> "since,lookups"
    private static final String DEAD_LETTERS = "deadletters";   // set of keys given up on

    // ARGV: now, lease end, max. Read what's due and push it back to the lease end in one step, so two instances never take the same key
    @SuppressWarnings("rawtypes")
    private static final RedisScript<List> TAKE_DUE = RedisScript.of("""
            local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[3]))
            local out = {}
            for _, member in ipairs(due) do
              redis.call('ZADD', KEYS[1], ARGV[2], member)
              out[#out + 1] = member
              out[#out + 1] = redis.call('HGET', KEYS[2], member) or '0,0'
            end
            return out""", List.class);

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

    // Wall-clock time, so every instance's due times line up (System.nanoTime() only means something inside one process)
    @Override
    public long now() {
        return System.currentTimeMillis() * 1_000_000;
    }

    @Override
    public void schedule(Key key, long since, int lookups, long dueAt) {
        String member = key.forProvider();
        redis.opsForHash().put(PENDING_INFO, member, since + "," + lookups); // info first: a reader never finds a due key without it
        redis.opsForZSet().add(PENDING, member, dueAt);
    }

    @Override
    public List<Pending> takeDue(long now, Duration lease, int max) {
        List<?> flat = redis.execute(TAKE_DUE, List.of(PENDING, PENDING_INFO), Long.toString(now), Long.toString(now + lease.toNanos()), Integer.toString(max));
        List<Pending> taken = new ArrayList<>();
        for (int i = 0; i + 1 < flat.size(); i += 2) {
            String[] info = flat.get(i + 1).toString().split(",");
            taken.add(new Pending(parse(flat.get(i).toString()), Long.parseLong(info[0]), Integer.parseInt(info[1])));
        }
        return taken;
    }

    @Override
    public void unschedule(Key key) {
        redis.opsForZSet().remove(PENDING, key.forProvider());
        redis.opsForHash().delete(PENDING_INFO, key.forProvider());
    }

    @Override
    public void deadLetter(Key key) {
        redis.opsForSet().add(DEAD_LETTERS, key.forProvider());
        unschedule(key);
    }

    @Override
    public int scheduled() {
        Long size = redis.opsForZSet().zCard(PENDING);
        return size == null ? 0 : size.intValue();
    }

    @Override
    public int deadLetters() {
        Long size = redis.opsForSet().size(DEAD_LETTERS);
        return size == null ? 0 : size.intValue();
    }

    // Back from "6:shop-a:order-1": the length prefix says where the merchant ends, so ':' inside either part is fine
    private static Key parse(String forProvider) {
        int colon = forProvider.indexOf(':');
        int length = Integer.parseInt(forProvider.substring(0, colon));
        String merchant = forProvider.substring(colon + 1, colon + 1 + length);
        return new Key(merchant, forProvider.substring(colon + 2 + length));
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
