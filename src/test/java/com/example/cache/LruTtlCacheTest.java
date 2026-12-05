package com.example.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class LruTtlCacheTest {

    /** Fake monotonic clock so TTL tests are instant and deterministic (no Thread.sleep). */
    private static final class FakeClock {
        final AtomicLong nanos = new AtomicLong();

        void advance(Duration d) {
            nanos.addAndGet(d.toNanos());
        }
    }

    private static LruTtlCache.Builder<String, Integer> cache(int capacity, FakeClock clock) {
        return LruTtlCache.<String, Integer>builder().capacity(capacity).clock(clock.nanos::get);
    }

    // ------------------------------------------------------------- basic behaviour

    @Test
    void putAndGet() {
        LruTtlCache<String, Integer> c = cache(3, new FakeClock()).build();
        c.put("a", 1);
        assertEquals(Optional.of(1), c.get("a"));
        assertEquals(Optional.empty(), c.get("missing"));
        assertEquals(1, c.size());
    }

    @Test
    void putOverwritesExistingValue() {
        LruTtlCache<String, Integer> c = cache(3, new FakeClock()).build();
        c.put("a", 1);
        c.put("a", 2);
        assertEquals(Optional.of(2), c.get("a"));
        assertEquals(1, c.size());
    }

    @Test
    void rejectsNullsAndBadArguments() {
        LruTtlCache<String, Integer> c = cache(3, new FakeClock()).build();
        assertThrows(NullPointerException.class, () -> c.put(null, 1));
        assertThrows(NullPointerException.class, () -> c.put("a", null));
        assertThrows(NullPointerException.class, () -> c.get(null));
        assertThrows(IllegalArgumentException.class, () -> c.put("a", 1, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> LruTtlCache.builder().capacity(0));
    }

    // ------------------------------------------------------------- LRU

    @Test
    void evictsLeastRecentlyUsedWhenFull() {
        LruTtlCache<String, Integer> c = cache(2, new FakeClock()).build();
        c.put("a", 1);
        c.put("b", 2);
        c.put("c", 3); // "a" is the oldest -> evicted
        assertFalse(c.containsKey("a"));
        assertTrue(c.containsKey("b"));
        assertTrue(c.containsKey("c"));
        assertEquals(1, c.stats().evictions());
    }

    @Test
    void getRefreshesRecency() {
        LruTtlCache<String, Integer> c = cache(2, new FakeClock()).build();
        c.put("a", 1);
        c.put("b", 2);
        c.get("a");    // "a" is now MRU, so "b" is the LRU
        c.put("c", 3); // evicts "b"
        assertTrue(c.containsKey("a"));
        assertFalse(c.containsKey("b"));
        assertEquals(List.of("c", "a"), c.keysByRecency());
    }

    @Test
    void peekDoesNotRefreshRecency() {
        LruTtlCache<String, Integer> c = cache(2, new FakeClock()).build();
        c.put("a", 1);
        c.put("b", 2);
        c.peek("a");   // must NOT change order
        c.put("c", 3); // so "a" is still the LRU and is evicted
        assertFalse(c.containsKey("a"));
        assertEquals(List.of("c", "b"), c.keysByRecency());
    }

    @Test
    void overwriteRefreshesRecency() {
        LruTtlCache<String, Integer> c = cache(2, new FakeClock()).build();
        c.put("a", 1);
        c.put("b", 2);
        c.put("a", 10); // "a" becomes MRU
        c.put("c", 3);  // evicts "b"
        assertEquals(List.of("c", "a"), c.keysByRecency());
        c.checkInvariants();
    }

    @Test
    void capacityOfOneWorks() {
        LruTtlCache<String, Integer> c = cache(1, new FakeClock()).build();
        c.put("a", 1);
        c.put("b", 2);
        assertEquals(List.of("b"), c.keysByRecency());
        c.checkInvariants();
    }

    // ------------------------------------------------------------- TTL

    @Test
    void entryExpiresAfterDefaultTtl() {
        FakeClock clock = new FakeClock();
        LruTtlCache<String, Integer> c = cache(5, clock).defaultTtl(Duration.ofSeconds(10)).build();
        c.put("a", 1);
        clock.advance(Duration.ofSeconds(9));
        assertEquals(Optional.of(1), c.get("a"));
        clock.advance(Duration.ofSeconds(1)); // exactly at the deadline -> expired
        assertEquals(Optional.empty(), c.get("a"));
        assertEquals(0, c.size());
        assertEquals(1, c.stats().expirations());
    }

    @Test
    void perEntryTtlOverridesDefault() {
        FakeClock clock = new FakeClock();
        LruTtlCache<String, Integer> c = cache(5, clock).defaultTtl(Duration.ofSeconds(100)).build();
        c.put("short", 1, Duration.ofSeconds(5));
        c.put("long", 2);
        clock.advance(Duration.ofSeconds(6));
        assertFalse(c.containsKey("short"));
        assertTrue(c.containsKey("long"));
    }

    @Test
    void entriesWithoutTtlNeverExpire() {
        FakeClock clock = new FakeClock();
        LruTtlCache<String, Integer> c = cache(5, clock).build();
        c.put("a", 1);
        clock.advance(Duration.ofDays(3650));
        assertEquals(Optional.of(1), c.get("a"));
    }

    @Test
    void overwriteResetsTtl() {
        FakeClock clock = new FakeClock();
        LruTtlCache<String, Integer> c = cache(5, clock).defaultTtl(Duration.ofSeconds(10)).build();
        c.put("a", 1);
        clock.advance(Duration.ofSeconds(8));
        c.put("a", 2); // fresh 10s window
        clock.advance(Duration.ofSeconds(8));
        assertEquals(Optional.of(2), c.get("a"));
    }

    @Test
    void getDoesNotExtendTtl() {
        FakeClock clock = new FakeClock();
        LruTtlCache<String, Integer> c = cache(5, clock).defaultTtl(Duration.ofSeconds(10)).build();
        c.put("a", 1);
        clock.advance(Duration.ofSeconds(8));
        c.get("a"); // TTL is "time since write", not "time since last access"
        clock.advance(Duration.ofSeconds(3));
        assertEquals(Optional.empty(), c.get("a"));
    }

    @Test
    void purgeExpiredRemovesOnlyExpiredEntries() {
        FakeClock clock = new FakeClock();
        LruTtlCache<String, Integer> c = cache(10, clock).build();
        c.put("x", 1, Duration.ofSeconds(5));
        c.put("keep", 2);
        c.put("y", 3, Duration.ofSeconds(5));
        clock.advance(Duration.ofSeconds(6));
        assertEquals(2, c.purgeExpired());
        assertEquals(List.of("keep"), c.keysByRecency());
        c.checkInvariants();
    }

    @Test
    void expiredEntryIsReplacedNotEvictedWhenFull() {
        FakeClock clock = new FakeClock();
        LruTtlCache<String, Integer> c = cache(1, clock).build();
        c.put("a", 1, Duration.ofSeconds(1));
        clock.advance(Duration.ofSeconds(2));
        c.put("b", 2); // "a" is dead: counted as an expiration, not an eviction
        assertEquals(0, c.stats().evictions());
        assertEquals(1, c.stats().expirations());
    }

    @Test
    void backgroundCleanerRemovesExpiredEntries() throws Exception {
        try (LruTtlCache<String, Integer> c = LruTtlCache.<String, Integer>builder()
                .capacity(10)
                .cleanupInterval(Duration.ofMillis(10))
                .build()) {
            c.put("a", 1, Duration.ofMillis(20));
            long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
            while (c.size() > 0 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertEquals(0, c.size(), "cleaner thread should have purged the entry");
        }
    }

    // ------------------------------------------------------------- remove / clear / stats / listener

    @Test
    void removeAndClear() {
        LruTtlCache<String, Integer> c = cache(5, new FakeClock()).build();
        c.put("a", 1);
        c.put("b", 2);
        assertTrue(c.remove("a"));
        assertFalse(c.remove("a"));
        c.clear();
        assertEquals(0, c.size());
        c.put("z", 26); // still usable after clear
        assertEquals(Optional.of(26), c.get("z"));
        c.checkInvariants();
    }

    @Test
    void statsCountHitsAndMisses() {
        LruTtlCache<String, Integer> c = cache(5, new FakeClock()).build();
        c.put("a", 1);
        c.get("a");
        c.get("a");
        c.get("nope");
        CacheStats s = c.stats();
        assertEquals(2, s.hits());
        assertEquals(1, s.misses());
        assertEquals(2.0 / 3.0, s.hitRate(), 1e-9);
    }

    @Test
    void listenerReceivesCorrectCauses() {
        FakeClock clock = new FakeClock();
        List<String> events = new CopyOnWriteArrayList<>();
        LruTtlCache<String, Integer> c = cache(2, clock)
                .removalListener((k, v, cause) -> events.add(k + ":" + cause))
                .build();
        c.put("a", 1);
        c.put("a", 2);                       // REPLACED
        c.put("b", 3);
        c.put("c", 4);                       // EVICTED (a)
        c.remove("b");                       // EXPLICIT
        c.put("d", 5, Duration.ofSeconds(1));
        clock.advance(Duration.ofSeconds(2));
        c.get("d");                          // EXPIRED
        assertEquals(List.of("a:REPLACED", "a:EVICTED", "b:EXPLICIT", "d:EXPIRED"), events);
    }

    @Test
    void listenerMayCallBackIntoCacheWithoutDeadlock() {
        List<Integer> sizesSeen = new ArrayList<>();
        AtomicReference<LruTtlCache<String, Integer>> ref = new AtomicReference<>();
        LruTtlCache<String, Integer> c = cache(1, new FakeClock())
                .removalListener((k, v, cause) -> sizesSeen.add(ref.get().size()))
                .build();
        ref.set(c);
        c.put("a", 1);
        c.put("b", 2); // triggers eviction -> listener calls size()
        assertEquals(List.of(1), sizesSeen);
    }

    @Test
    void listenerExceptionDoesNotBreakCache() {
        LruTtlCache<String, Integer> c = cache(1, new FakeClock())
                .removalListener((k, v, cause) -> {
                    throw new RuntimeException("boom");
                })
                .build();
        c.put("a", 1);
        c.put("b", 2); // listener throws, put must still succeed
        assertEquals(Optional.of(2), c.get("b"));
    }

    // ------------------------------------------------------------- concurrency

    @Test
    void survivesHeavyConcurrentUse() throws Exception {
        final int capacity = 100;
        final int threads = 8;
        final int opsPerThread = 50_000;
        LruTtlCache<Integer, Integer> c = LruTtlCache.<Integer, Integer>builder().capacity(capacity).build();

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Callable<Long>> jobs = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final long seed = t;
            jobs.add(() -> {
                Random rnd = new Random(seed);
                long gets = 0;
                for (int i = 0; i < opsPerThread; i++) {
                    int key = rnd.nextInt(500);
                    switch (rnd.nextInt(10)) {
                        case 0, 1, 2 -> c.put(key, key * 2);
                        case 3 -> c.remove(key);
                        case 4 -> c.peek(key);
                        default -> {
                            gets++;
                            Optional<Integer> v = c.get(key);
                            // Data integrity: a value must always belong to its own key.
                            if (v.isPresent() && v.get() != key * 2) {
                                throw new AssertionError("corrupt value " + v.get() + " for key " + key);
                            }
                        }
                    }
                }
                return gets;
            });
        }

        long totalGets = 0;
        for (Future<Long> f : pool.invokeAll(jobs)) {
            totalGets += f.get(); // rethrows any AssertionError from a worker
        }
        pool.shutdown();

        c.checkInvariants();
        assertTrue(c.size() <= capacity);
        assertEquals(totalGets, c.stats().requests(), "every get() must be counted exactly once");
    }
}
