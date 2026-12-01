package io.flowcontrol.control;

import io.flowcontrol.provider.Provider;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.scheduling.annotation.Scheduled;

/** How many instances are alive, from heartbeats in Redis; this instance's share of every provider follows it (step 44). */
public class Membership {

    private static final Logger log = LoggerFactory.getLogger(Membership.class);

    static final long HEARTBEAT_MS = 250;
    static final long GONE_AFTER_MS = 1_000; // silent this long counts as dead: shorter recovers faster, but a long GC pause looks like a death

    // KEYS: the member set. ARGV: this instance, ms of silence that counts as gone. Beats on Redis's clock, drops the silent, returns how many are left
    private static final RedisScript<Long> BEAT = RedisScript.of("""
            local t = redis.call('TIME')
            local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
            redis.call('ZADD', KEYS[1], now, ARGV[1])
            redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - tonumber(ARGV[2]))
            return redis.call('ZCARD', KEYS[1])""", Long.class);
    private static final String MEMBERS = "instances";

    /** A provider and the rate all instances together may feed it. */
    public record Shared(Provider provider, int ratePerSecond) {}

    private final StringRedisTemplate redis;
    private final List<Shared> providers;
    private final String id = UUID.randomUUID().toString();
    private volatile int alive; // the configured count until the first heartbeat answers

    public Membership(StringRedisTemplate redis, List<Shared> providers, int configured) {
        this.redis = redis;
        this.providers = providers;
        this.alive = configured;
    }

    // fixedDelay, not fixedRate: with virtual threads, fixedRate starts overdue beats side by side (seen at startup); synchronized as a guard too
    @Scheduled(fixedDelay = HEARTBEAT_MS)
    public synchronized void beat() {
        long counted;
        try {
            Long n = redis.execute(BEAT, List.of(MEMBERS), id, Long.toString(GONE_AFTER_MS));
            counted = n == null ? alive : n;
        } catch (DataAccessException e) {
            return; // Redis away: keep the last count (charges fail closed meanwhile anyway)
        }
        int now = (int) Math.max(1, counted);
        if (now != alive) {
            log.info("Instances alive: {} → {}; each now feeds every provider 1/{} of its rate", alive, now, now);
            alive = now;
            for (Shared shared : providers) {
                shared.provider().rateLimit().ifPresent(bucket -> bucket.setRate(Math.max(1, shared.ratePerSecond() / (double) now)));
            }
        }
    }

    public int alive() {
        return alive;
    }

    // A clean shutdown leaves at once, so the others take over its share without waiting out GONE_AFTER_MS
    public void close() {
        try {
            redis.opsForZSet().remove(MEMBERS, id);
        } catch (DataAccessException e) {
            // Redis away: the others drop this instance after GONE_AFTER_MS instead
        }
    }
}
