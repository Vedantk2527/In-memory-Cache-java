package com.example.cache;

import java.time.Duration;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Run this to see the cache in action: LRU, TTL, listener, and a small multi-threaded benchmark. */
public class Demo {

    public static void main(String[] args) throws Exception {
        lruDemo();
        ttlDemo();
        concurrencyDemo();
    }

    private static void lruDemo() {
        System.out.println("=== LRU eviction (capacity 3) ===");
        try (LruTtlCache<String, String> cache = LruTtlCache.<String, String>builder()
                .capacity(3)
                .removalListener((k, v, cause) -> System.out.println("  removed " + k + " (" + cause + ")"))
                .build()) {
            cache.put("A", "alpha");
            cache.put("B", "beta");
            cache.put("C", "gamma");
            System.out.println("order (MRU -> LRU): " + cache.keysByRecency());
            cache.get("A");
            System.out.println("after get(A):       " + cache.keysByRecency());
            System.out.println("put(D) ->");
            cache.put("D", "delta");
            System.out.println("order (MRU -> LRU): " + cache.keysByRecency());
        }
    }

    private static void ttlDemo() throws InterruptedException {
        System.out.println("\n=== TTL expiration (real clock) ===");
        try (LruTtlCache<String, String> cache = LruTtlCache.<String, String>builder()
                .capacity(10)
                .defaultTtl(Duration.ofMillis(300))
                .cleanupInterval(Duration.ofMillis(100))
                .removalListener((k, v, cause) -> System.out.println("  removed " + k + " (" + cause + ")"))
                .build()) {
            cache.put("session", "token-123");
            System.out.println("t=0ms    get -> " + cache.get("session"));
            Thread.sleep(500);
            System.out.println("t=500ms  get -> " + cache.get("session"));
            System.out.println("stats: " + cache.stats());
        }
    }

    private static void concurrencyDemo() throws Exception {
        System.out.println("\n=== 8 threads x 200k ops, capacity 1000, keyspace 5000 ===");
        int threads = 8;
        int ops = 200_000;
        try (LruTtlCache<Integer, Integer> cache = LruTtlCache.<Integer, Integer>builder().capacity(1000).build()) {
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch go = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            for (int t = 0; t < threads; t++) {
                final long seed = t;
                pool.execute(() -> {
                    Random rnd = new Random(seed);
                    ready.countDown();
                    try {
                        go.await();
                        for (int i = 0; i < ops; i++) {
                            int key = rnd.nextInt(5000);
                            if (cache.get(key).isEmpty()) {
                                cache.put(key, key); // classic cache-aside pattern
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }
            ready.await();
            long start = System.nanoTime();
            go.countDown();
            done.await();
            long ms = (System.nanoTime() - start) / 1_000_000;
            pool.shutdown();
            CacheStats s = cache.stats();
            System.out.printf("finished in %d ms (~%,d ops/sec)%n", ms, (long) threads * ops * 1000L / Math.max(ms, 1));
            System.out.printf("hits=%,d misses=%,d hitRate=%.1f%% size=%d%n",
                    s.hits(), s.misses(), s.hitRate() * 100, cache.size());
        }
    }
}
