package com.example.cache;

/** Immutable snapshot of cache counters. */
public record CacheStats(long hits, long misses, long evictions, long expirations) {

    public long requests() {
        return hits + misses;
    }

    public double hitRate() {
        long total = requests();
        return total == 0 ? 0.0 : (double) hits / total;
    }
}
