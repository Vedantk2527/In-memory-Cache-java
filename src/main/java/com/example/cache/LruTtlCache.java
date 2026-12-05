package com.example.cache;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongSupplier;

/**
 * A thread-safe, generic, in-memory cache with LRU eviction and TTL expiration.
 *
 * <h2>Data structure</h2>
 * A {@link HashMap} gives O(1) lookup by key. A hand-written doubly linked list (with sentinel
 * head/tail nodes) keeps entries ordered by recency: {@code head.next} is the most recently used
 * entry, {@code tail.prev} is the least recently used. Every operation is O(1) except
 * {@link #purgeExpired()}, {@link #clear()} and {@link #keysByRecency()}, which are O(n).
 *
 * <h2>Locking</h2>
 * One {@link ReentrantReadWriteLock} guards the map AND the list (they must always change together).
 * <ul>
 *   <li><b>Write lock</b>: put, remove, clear, purgeExpired, and any get() that finds the key
 *       (a hit moves the node to the front of the list, which is a mutation).</li>
 *   <li><b>Read lock</b>: peek, containsKey, size, keysByRecency, and the "plain miss" fast path of get().</li>
 * </ul>
 *
 * <h2>Expiration</h2>
 * Lazy (an expired entry is removed when touched) plus an optional background sweeper thread.
 * Time comes from {@link System#nanoTime()} (monotonic, unaffected by wall-clock changes).
 */
public final class LruTtlCache<K, V> implements Cache<K, V>, AutoCloseable {

    private static final System.Logger LOG = System.getLogger(LruTtlCache.class.getName());

    // ------------------------------------------------------------------ internal types

    private static final class Node<K, V> {
        final K key;
        V value;
        boolean expires;
        long expiresAtNanos;
        Node<K, V> prev;
        Node<K, V> next;

        Node(K key, V value) {
            this.key = key;
            this.value = value;
        }

        void setExpiry(long nowNanos, long ttlNanos) {
            this.expires = ttlNanos > 0;
            this.expiresAtNanos = expires ? nowNanos + ttlNanos : 0L;
        }

        /** Overflow-safe comparison: nanoTime() values may wrap, only differences are meaningful. */
        boolean isExpired(long nowNanos) {
            return expires && nowNanos - expiresAtNanos >= 0;
        }
    }

    private record Removal<K, V>(K key, V value, RemovalCause cause) {}

    // ------------------------------------------------------------------ state

    private final int capacity;
    private final long defaultTtlNanos; // <= 0 means "never expires"
    private final LongSupplier clock;
    private final RemovalListener<K, V> listener;

    private final Map<K, Node<K, V>> map;
    private final Node<K, V> head = new Node<>(null, null); // sentinel: head.next = MRU
    private final Node<K, V> tail = new Node<>(null, null); // sentinel: tail.prev = LRU

    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private final Lock readLock = rwLock.readLock();
    private final Lock writeLock = rwLock.writeLock();

    // LongAdder: contention-friendly counters, so recording stats never needs the cache lock.
    private final LongAdder hits = new LongAdder();
    private final LongAdder misses = new LongAdder();
    private final LongAdder evictions = new LongAdder();
    private final LongAdder expirations = new LongAdder();

    private final ScheduledExecutorService cleaner; // null when background cleanup is disabled

    private LruTtlCache(Builder<K, V> b) {
        this.capacity = b.capacity;
        this.defaultTtlNanos = b.defaultTtl == null ? 0L : b.defaultTtl.toNanos();
        this.clock = b.clock;
        this.listener = b.listener;
        this.map = new HashMap<>(Math.max(16, (int) (capacity / 0.75f) + 1));
        head.next = tail;
        tail.prev = head;
        this.cleaner = b.cleanupInterval == null ? null : Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "lru-ttl-cache-cleaner");
            t.setDaemon(true); // never keep the JVM alive just for housekeeping
            return t;
        });
    }

    // ------------------------------------------------------------------ public API

    @Override
    public Optional<V> get(K key) {
        Objects.requireNonNull(key, "key");

        // Fast path: a plain miss mutates nothing, so many threads can check concurrently.
        readLock.lock();
        try {
            if (!map.containsKey(key)) {
                misses.increment();
                return Optional.empty();
            }
        } finally {
            readLock.unlock();
        }

        // Slow path: a hit reorders the list, so it needs exclusive access.
        // We must NOT try to "upgrade" the read lock: ReentrantReadWriteLock does not support it
        // and a thread holding the read lock that requests the write lock deadlocks itself.
        // Instead we release, take the write lock, and RE-CHECK, because another thread may have
        // removed or replaced the key in the gap.
        V result = null;
        Removal<K, V> removal = null;
        writeLock.lock();
        try {
            long now = clock.getAsLong();
            Node<K, V> node = map.get(key);
            if (node == null) {
                misses.increment();
            } else if (node.isExpired(now)) {
                removeNode(node);
                expirations.increment();
                misses.increment();
                removal = new Removal<>(key, node.value, RemovalCause.EXPIRED);
            } else {
                moveToFront(node);
                hits.increment();
                result = node.value;
            }
        } finally {
            writeLock.unlock();
        }
        notifyRemoval(removal);
        return Optional.ofNullable(result);
    }

    @Override
    public void put(K key, V value) {
        putInternal(key, value, defaultTtlNanos);
    }

    @Override
    public void put(K key, V value, Duration ttl) {
        Objects.requireNonNull(ttl, "ttl");
        if (ttl.isZero() || ttl.isNegative()) {
            throw new IllegalArgumentException("ttl must be positive: " + ttl);
        }
        putInternal(key, value, ttl.toNanos());
    }

    @Override
    public boolean remove(K key) {
        Objects.requireNonNull(key, "key");
        Removal<K, V> removal = null;
        boolean removedLiveEntry = false;
        writeLock.lock();
        try {
            Node<K, V> node = map.get(key);
            if (node != null) {
                removeNode(node);
                if (node.isExpired(clock.getAsLong())) {
                    expirations.increment();
                    removal = new Removal<>(key, node.value, RemovalCause.EXPIRED);
                } else {
                    removedLiveEntry = true;
                    removal = new Removal<>(key, node.value, RemovalCause.EXPLICIT);
                }
            }
        } finally {
            writeLock.unlock();
        }
        notifyRemoval(removal);
        return removedLiveEntry;
    }

    /** Reads a value WITHOUT changing recency and without removing expired data. Read lock only. */
    public Optional<V> peek(K key) {
        Objects.requireNonNull(key, "key");
        readLock.lock();
        try {
            Node<K, V> node = map.get(key);
            if (node == null || node.isExpired(clock.getAsLong())) {
                return Optional.empty();
            }
            return Optional.of(node.value);
        } finally {
            readLock.unlock();
        }
    }

    public boolean containsKey(K key) {
        return peek(key).isPresent();
    }

    @Override
    public int size() {
        readLock.lock();
        try {
            return map.size();
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public void clear() {
        List<Removal<K, V>> removals = new ArrayList<>();
        writeLock.lock();
        try {
            if (listener != null) {
                for (Node<K, V> n = head.next; n != tail; n = n.next) {
                    removals.add(new Removal<>(n.key, n.value, RemovalCause.EXPLICIT));
                }
            }
            map.clear();
            head.next = tail;
            tail.prev = head;
        } finally {
            writeLock.unlock();
        }
        removals.forEach(this::notifyRemoval);
    }

    /**
     * Removes every expired entry. O(n) while holding the write lock, so it blocks other threads for
     * that time; see INTERVIEW_GUIDE.md for how a production cache avoids this (timing wheel / heap).
     *
     * @return the number of entries removed
     */
    public int purgeExpired() {
        List<Removal<K, V>> removals = new ArrayList<>();
        writeLock.lock();
        try {
            long now = clock.getAsLong();
            // Walk from LRU to MRU. We must scan everything: recency order says nothing about expiry order.
            Node<K, V> node = tail.prev;
            while (node != head) {
                Node<K, V> prev = node.prev; // save before unlinking
                if (node.isExpired(now)) {
                    removeNode(node);
                    expirations.increment();
                    removals.add(new Removal<>(node.key, node.value, RemovalCause.EXPIRED));
                }
                node = prev;
            }
        } finally {
            writeLock.unlock();
        }
        removals.forEach(this::notifyRemoval);
        return removals.size();
    }

    /** Snapshot of keys ordered from most- to least-recently used. Mainly useful for tests/debugging. */
    public List<K> keysByRecency() {
        readLock.lock();
        try {
            List<K> keys = new ArrayList<>(map.size());
            for (Node<K, V> n = head.next; n != tail; n = n.next) {
                keys.add(n.key);
            }
            return keys;
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public CacheStats stats() {
        return new CacheStats(hits.sum(), misses.sum(), evictions.sum(), expirations.sum());
    }

    /** Stops the background cleaner (if any). The cache itself stays usable. */
    @Override
    public void close() {
        if (cleaner != null) {
            cleaner.shutdownNow();
        }
    }

    // ------------------------------------------------------------------ internals

    private void putInternal(K key, V value, long ttlNanos) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");

        // Listener calls are collected here and fired AFTER the lock is released (see RemovalListener).
        List<Removal<K, V>> removals = new ArrayList<>(2);
        writeLock.lock();
        try {
            long now = clock.getAsLong();
            Node<K, V> existing = map.get(key);
            if (existing != null) {
                boolean wasExpired = existing.isExpired(now);
                if (wasExpired) {
                    expirations.increment();
                }
                removals.add(new Removal<>(key, existing.value,
                        wasExpired ? RemovalCause.EXPIRED : RemovalCause.REPLACED));
                existing.value = value;
                existing.setExpiry(now, ttlNanos);
                moveToFront(existing);
            } else {
                if (map.size() >= capacity) {
                    Node<K, V> lru = tail.prev;
                    removeNode(lru);
                    if (lru.isExpired(now)) {
                        expirations.increment();
                        removals.add(new Removal<>(lru.key, lru.value, RemovalCause.EXPIRED));
                    } else {
                        evictions.increment();
                        removals.add(new Removal<>(lru.key, lru.value, RemovalCause.EVICTED));
                    }
                }
                Node<K, V> node = new Node<>(key, value);
                node.setExpiry(now, ttlNanos);
                map.put(key, node);
                addToFront(node);
            }
        } finally {
            writeLock.unlock();
        }
        removals.forEach(this::notifyRemoval);
    }

    // The three list helpers below must only be called while holding the write lock.

    private void addToFront(Node<K, V> n) {
        n.prev = head;
        n.next = head.next;
        head.next.prev = n;
        head.next = n;
    }

    private void unlink(Node<K, V> n) {
        n.prev.next = n.next;
        n.next.prev = n.prev;
        n.prev = null;
        n.next = null;
    }

    private void moveToFront(Node<K, V> n) {
        if (head.next == n) {
            return; // already the most recently used
        }
        unlink(n);
        addToFront(n);
    }

    /** Removes from BOTH structures; forgetting one of them is the classic bug in this design. */
    private void removeNode(Node<K, V> n) {
        map.remove(n.key);
        unlink(n);
    }

    private void notifyRemoval(Removal<K, V> removal) {
        if (removal == null || listener == null) {
            return;
        }
        try {
            listener.onRemoval(removal.key(), removal.value(), removal.cause());
        } catch (RuntimeException e) {
            // A buggy listener must not break cache operations or leave callers with a surprise exception.
            LOG.log(System.Logger.Level.WARNING, "RemovalListener threw an exception", e);
        }
    }

    private void startCleaner(long intervalNanos) {
        // Started from build(), NOT from the constructor, so 'this' never escapes half-constructed.
        cleaner.scheduleWithFixedDelay(this::safePurge, intervalNanos, intervalNanos, TimeUnit.NANOSECONDS);
    }

    private void safePurge() {
        try {
            purgeExpired();
        } catch (Throwable t) {
            // If a scheduled task throws, ScheduledExecutorService silently cancels all future runs.
            LOG.log(System.Logger.Level.ERROR, "Cache cleanup failed", t);
        }
    }

    /** Test hook: verifies map and list agree with each other. Throws if the structure is corrupt. */
    void checkInvariants() {
        readLock.lock();
        try {
            int forward = 0;
            for (Node<K, V> n = head.next; n != tail; n = n.next) {
                forward++;
                if (map.get(n.key) != n) {
                    throw new IllegalStateException("list node not in map: " + n.key);
                }
                if (n.next.prev != n) {
                    throw new IllegalStateException("broken prev/next link at " + n.key);
                }
            }
            if (forward != map.size()) {
                throw new IllegalStateException("list size " + forward + " != map size " + map.size());
            }
            if (map.size() > capacity) {
                throw new IllegalStateException("size " + map.size() + " exceeds capacity " + capacity);
            }
        } finally {
            readLock.unlock();
        }
    }

    // ------------------------------------------------------------------ builder

    public static <K, V> Builder<K, V> builder() {
        return new Builder<>();
    }

    public static final class Builder<K, V> {
        private int capacity = 1_000;
        private Duration defaultTtl;
        private Duration cleanupInterval;
        private RemovalListener<K, V> listener;
        private LongSupplier clock = System::nanoTime;

        private Builder() {}

        public Builder<K, V> capacity(int capacity) {
            if (capacity <= 0) {
                throw new IllegalArgumentException("capacity must be > 0");
            }
            this.capacity = capacity;
            return this;
        }

        /** TTL applied to entries inserted with put(key, value). Default: entries never expire. */
        public Builder<K, V> defaultTtl(Duration ttl) {
            if (ttl != null && (ttl.isZero() || ttl.isNegative())) {
                throw new IllegalArgumentException("ttl must be positive");
            }
            this.defaultTtl = ttl;
            return this;
        }

        /** Enables a daemon thread that purges expired entries at this interval. Default: disabled. */
        public Builder<K, V> cleanupInterval(Duration interval) {
            if (interval != null && (interval.isZero() || interval.isNegative())) {
                throw new IllegalArgumentException("interval must be positive");
            }
            this.cleanupInterval = interval;
            return this;
        }

        public Builder<K, V> removalListener(RemovalListener<K, V> listener) {
            this.listener = listener;
            return this;
        }

        /** Package-private: lets tests inject a fake clock instead of sleeping. */
        Builder<K, V> clock(LongSupplier clock) {
            this.clock = Objects.requireNonNull(clock);
            return this;
        }

        public LruTtlCache<K, V> build() {
            LruTtlCache<K, V> cache = new LruTtlCache<>(this);
            if (cleanupInterval != null) {
                cache.startCleaner(cleanupInterval.toNanos());
            }
            return cache;
        }
    }
}
