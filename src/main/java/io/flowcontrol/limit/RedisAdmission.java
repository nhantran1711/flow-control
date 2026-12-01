package io.flowcontrol.limit;

import java.time.Duration;
import java.util.List;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

/** The merchant and global token buckets in Redis, shared by every instance: one Lua script refills and spends both in one round trip. */
public final class RedisAdmission implements Admission {

    // KEYS: merchant bucket, global bucket. ARGV: merchant rate, burst, global rate, burst, spend (1 = take a token, 0 = only ask the wait), global tokens to leave (batch's reserve).
    // Returns 0 if admitted, else microseconds until both buckets would have a token. Time comes from Redis, so instances' clocks don't matter
    private static final RedisScript<Long> BUCKETS = RedisScript.of("""
            local t = redis.call('TIME')
            local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
            local function level(key, rate, burst)
              local s = redis.call('HMGET', key, 'tokens', 'at')
              if not s[1] then return burst end
              return math.min(burst, tonumber(s[1]) + (now - tonumber(s[2])) * rate / 1e6)
            end
            local function wait(tokens, rate, need)
              if tokens >= need then return 0 end
              return math.max(1, math.ceil((need - tokens) * 1e6 / rate))
            end
            local function save(key, tokens, rate, burst)
              redis.call('HSET', key, 'tokens', string.format('%.6f', tokens), 'at', string.format('%.0f', now))
              redis.call('PEXPIRE', key, math.ceil((burst - tokens) * 1000 / rate) + 1000)
            end
            local mr, mb, gr, gb, keep = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4]), tonumber(ARGV[6])
            local m, g = level(KEYS[1], mr, mb), level(KEYS[2], gr, gb)
            if ARGV[5] == '1' and m >= 1 then
              save(KEYS[1], m - 1, mr, mb)
              if g < 1 + keep then return wait(g, gr, 1 + keep) end
              save(KEYS[2], g - 1, gr, gb)
              return 0
            end
            return math.max(wait(m, mr, 1), wait(g, gr, 1 + keep))""", Long.class);

    private final StringRedisTemplate redis;
    private final List<String> args; // rates and bursts, as the script wants them
    private final int globalBurst;

    // Bursts as TokenBucket.perSecond(): 100 ms worth, at least 1
    public RedisAdmission(StringRedisTemplate redis, int globalPerSecond, int merchantPerSecond) {
        this.redis = redis;
        this.globalBurst = Math.max(1, globalPerSecond / 10);
        this.args = List.of(Integer.toString(merchantPerSecond), Integer.toString(Math.max(1, merchantPerSecond / 10)),
                Integer.toString(globalPerSecond), Integer.toString(Math.max(1, globalPerSecond / 10)));
    }

    @Override
    public boolean tryAcquire(String merchant, Priority priority) {
        return run(merchant, "1", Admission.reserveFor(priority, globalBurst)) == 0;
    }

    @Override
    public Duration retryAfter(String merchant) {
        return Duration.ofNanos(run(merchant, "0", 0) * 1000);
    }

    // A full bucket expires (the PEXPIRE above): it behaves exactly like a new one, so made-up merchants can't fill Redis
    private long run(String merchant, String spend, double keep) {
        Long micros = redis.execute(BUCKETS, List.of("limit:merchant:" + merchant, "limit:global"),
                args.get(0), args.get(1), args.get(2), args.get(3), spend, Double.toString(keep));
        
        
        return micros == null ? 0 : micros;
    }
}
