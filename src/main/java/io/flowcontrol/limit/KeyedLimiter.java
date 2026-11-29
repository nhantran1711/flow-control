package io.flowcontrol.limit;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/** One token bucket per key (e.g. per merchant), so one busy key can't use up another's share; memory stays bounded. */
public class KeyedLimiter {

    private final Supplier<TokenBucket> newBucket;
    private final int maxKeys;
    private final Map<String, TokenBucket> buckets = new ConcurrentHashMap<>();

    // newBucket makes the bucket for a key seen for the first time; maxKeys caps how many are tracked at once
    public KeyedLimiter(Supplier<TokenBucket> newBucket, int maxKeys) {
        
        // Validate the arguments so the limiter is always in a good state; a bad limiter is worse than a failed charge
        if (maxKeys < 1) {
            throw new IllegalArgumentException("maxKeys must be at least 1");
        }
        this.newBucket = newBucket;
        this.maxKeys = maxKeys;
    }

    // Spends a token from this key's bucket; false if it's empty, or if too many other keys are busy to track a new one
    public boolean tryAcquire(String key) {

        // 1. A new key while the map is full: drop full buckets first, which loses nothing
        if (!buckets.containsKey(key) && buckets.size() >= maxKeys) {
            evictFullBuckets();
            if (buckets.size() >= maxKeys) {
                return false; // fail closed: a flood of new keys can't grow memory
            }
        }

        // 2. Create the bucket if needed and spend from it in one atomic step per key
        boolean[] granted = {false};
        buckets.compute(key, (k, bucket) -> {
            TokenBucket current = bucket != null ? bucket : newBucket.get();
            granted[0] = current.tryAcquire();
            return current;
        });
        
        return granted[0];
    }

    // How long until this key may try again; zero for a key we aren't tracking (it would get a full bucket)
    public Duration timeUntilNextToken(String key) {
        TokenBucket bucket = buckets.get(key);
        return bucket == null ? Duration.ZERO : bucket.timeUntilNextToken();
    }

    // How many keys have a bucket right now
    public int trackedKeys() {
        return buckets.size();
    }

    // Removes every bucket that has refilled completely; atomic per key, so a bucket in use is never dropped mid-spend
    private void evictFullBuckets() {
        for (String key : buckets.keySet()) {
            buckets.computeIfPresent(key, (k, bucket) -> bucket.isFull() ? null : bucket);
        }
    }
}
