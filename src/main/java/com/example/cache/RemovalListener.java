package com.example.cache;

/**
 * Callback invoked after an entry leaves the cache.
 * It is called on the thread that triggered the removal, AFTER the cache lock is released,
 * so it is safe for the listener to call back into the cache.
 */
@FunctionalInterface
public interface RemovalListener<K, V> {
    void onRemoval(K key, V value, RemovalCause cause);
}
