# Custom In-Memory Cache (Java)

A thread-safe, generic, in-memory cache with **LRU eviction** and **TTL expiration**, built from
scratch with no third-party runtime dependencies.

## Features
- Generic `Cache<K, V>` API, O(1) `get` / `put` / `remove`
- LRU eviction: `HashMap` + hand-written doubly linked list (sentinel head/tail)
- Per-entry TTL (overrides a default TTL); lazy expiry on access + background sweeper thread
- `ReentrantReadWriteLock` for thread safety (read lock for `peek`, `size`, plain misses; write lock for mutations)
- Monotonic time (`System.nanoTime()`) with overflow-safe comparison; injectable clock for deterministic tests
- `RemovalListener` with causes `EXPLICIT / REPLACED / EVICTED / EXPIRED`, fired *after* the lock is released
- Lock-free statistics via `LongAdder` (hits, misses, evictions, expirations, hit rate)
- Builder API, `AutoCloseable` (stops the cleaner thread)

## Usage
```java
try (LruTtlCache<String, User> cache = LruTtlCache.<String, User>builder()
        .capacity(10_000)
        .defaultTtl(Duration.ofMinutes(5))
        .cleanupInterval(Duration.ofSeconds(30))
        .removalListener((k, v, cause) -> log.info("{} removed: {}", k, cause))
        .build()) {

    cache.put("u1", user);                          // default TTL
    cache.put("u2", user2, Duration.ofSeconds(10)); // custom TTL
    Optional<User> hit = cache.get("u1");
    System.out.println(cache.stats().hitRate());
}
```

## Run
Requires JDK 17+ and Maven.
```bash
mvn test                                   # 22 unit + concurrency tests
mvn compile
java -cp target/classes com.example.cache.Demo
```
Without Maven: `javac -d out $(find src/main -name '*.java') && java -cp out com.example.cache.Demo`

## Architecture
```
 HashMap<K, Node>  ──►  O(1) lookup
 Doubly linked list:   head ⇄ [MRU] ⇄ ... ⇄ [LRU] ⇄ tail      (O(1) move-to-front / evict-tail)
 One ReentrantReadWriteLock guards BOTH (they must always change together)
```

| Operation | Time | Lock |
|---|---|---|
| `get` (miss) | O(1) | read |
| `get` (hit / expired) | O(1) | write (a hit reorders the list) |
| `put`, `remove` | O(1) | write |
| `peek`, `containsKey`, `size` | O(1) | read |
| `purgeExpired`, `clear`, `keysByRecency` | O(n) | write / write / read |

## Known limitations 
- `get()` hits take the write lock because they reorder the list. Under a very read-heavy workload a
  single lock becomes the bottleneck.
- `purgeExpired()` is O(n) under the write lock.
- Capacity is entry count, not memory size.
- TTL is "time since write", not "time since last access".


