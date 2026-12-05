package com.example.cache;

import java.time.Duration;
import java.util.Optional;

/**
 * Minimal contract for a generic key-value cache.
 * Null keys and null values are not permitted.
 */
public interface Cache<K, V> {

    /** Returns the value and marks the entry as most-recently-used. Empty if absent or expired. */
    Optional<V> get(K key);

    /** Inserts using the cache's default TTL. */
    void put(K key, V value);

    /** Inserts with a per-entry TTL that overrides the default. */
    void put(K key, V value, Duration ttl);

    /** Removes the entry. Returns true if a live entry was removed. */
    boolean remove(K key);

    /** Number of stored entries (may include expired entries not yet purged). */
    int size();

    void clear();

    CacheStats stats();
}
