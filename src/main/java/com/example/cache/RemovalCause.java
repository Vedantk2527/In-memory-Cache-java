package com.example.cache;

/** Why an entry left the cache. */
public enum RemovalCause {
    /** Removed by the caller via remove() or clear(). */
    EXPLICIT,
    /** Overwritten by a put() on the same key. */
    REPLACED,
    /** Dropped because the cache was full (least-recently-used). */
    EVICTED,
    /** Dropped because its TTL elapsed. */
    EXPIRED
}
