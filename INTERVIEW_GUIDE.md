# Interview Guide: Custom In-Memory Cache
## Ideas to extend (pick one or two to make the project yours)
1. Striped cache: N independent shards chosen by `hash(key) % N`
2. `getOrLoad(key, loader)` that prevents cache stampedes (per-key `CompletableFuture`)
3. Time-to-idle expiration
4. A JMH benchmark comparing it with `Collections.synchronizedMap(LinkedHashMap)` and Caffeine
5. Weighted capacity (bytes) via a `Weigher`
How to use this: read each question, answer it out loud *before* reading the outline, then compare.
**"Where you can fall"** marks the spot where candidates with only basic knowledge usually slip.

---

## 0. The 8 traps that matter most

1. **"`get()` is a read, so why does it take the write lock?"** (Q7). The single most likely follow-up.
2. **Read lock → write lock "upgrade"** deadlocks in `ReentrantReadWriteLock` (Q8).
3. **Counters under a read lock.** Many threads hold the read lock *at the same time*, so a plain `long misses++` there is a data race (Q12).
4. **Check-then-act** (`if (!contains) put`) is not atomic even though each call is thread-safe (Q15).
5. **Why `nanoTime`, and why `now - deadline >= 0`** instead of `now >= deadline` (Q20).
6. **Calling the listener while holding the lock** (Q10).
7. **Over-claiming on the resume.** Don't say "high performance" or "lock-free". Say what you measured (Q38).
8. **Not being able to redraw the structure from memory.** Practice LeetCode 146 (LRU Cache) until you can write it without looking.

---

## 1. Data structure and design

**Q1. Walk me through your design.**
HashMap for O(1) key lookup, doubly linked list for O(1) recency ordering. Head side = most recently used, tail side = least. `get` moves the node to the front; `put` into a full cache removes `tail.prev`. One RW lock guards both structures.

**Q2. Why not just extend `LinkedHashMap`?**
`new LinkedHashMap<>(cap, 0.75f, true)` + overriding `removeEldestEntry` gives LRU in ~5 lines. I built it by hand to control locking granularity, add TTL per node, produce eviction causes, and learn the structure.
*Where you can fall:* saying "I didn't know about LinkedHashMap". Always say you know it, and say what it can't do (per-entry TTL, removal causes, custom locking). Also admit that in production you'd use **Caffeine**.

**Q3. Why a *doubly* linked list?** To unlink a node from the middle in O(1) you need its `prev`. With a singly linked list that is O(n).

**Q4. Why does each node store its key?** When evicting `tail.prev` you must also remove it from the HashMap, and you only have the node.
*Where you can fall:* forgetting this and ending up with a map that leaks evicted entries. `removeNode()` removes from both structures for this reason.

**Q5. Why sentinel head/tail nodes?** They remove all the null/edge-case checks (empty list, one element, removing first/last).

**Q6. Complexity of each operation?** See the table in the README. Be ready to say which are O(n) (`purgeExpired`, `clear`, `keysByRecency`) and why.

---

## 2. Concurrency

**Q7. `get()` mutates the list. Why use a *ReadWriteLock* at all?** (the big one)
A `get` hit reorders the list, so it is logically a write and must take the write lock. The read lock is used for operations that don't mutate: `peek`, `containsKey`, `size`, `keysByRecency`, and the *miss* fast path of `get`.
Honest follow-up answer: for a workload dominated by hits, an RW lock gives little benefit and has higher overhead than a plain `ReentrantLock`. It pays off when there are many non-mutating reads or misses.
How real caches solve it:
- **Caffeine:** reads go to a `ConcurrentHashMap` and record the access in a lock-free *read buffer*; the LRU reordering is replayed in batches under a lock, asynchronously.
- **Striping/sharding:** N independent caches chosen by `hash(key) % N` (Guava's approach), so threads rarely contend. LRU becomes per-shard, i.e. approximate.
- **Approximate LRU:** CLOCK algorithm or random sampling (Redis).

*Where you can fall:* claiming "ReadWriteLock makes reads concurrent so it's faster". An interviewer who knows LRU will pounce. Show you already know the limitation.

**Q8. Can you upgrade a read lock to a write lock?**
No. `ReentrantReadWriteLock` doesn't support upgrading: if two readers both try to upgrade, each waits for the other to release, so it deadlocks (even a single reader requesting the write lock blocks forever). *Downgrading* (take write, take read, release write) is supported.
In `get()` I release the read lock, take the write lock, and **re-check** the key, because another thread may have removed it in the gap.

**Q9. Fair vs non-fair lock? Writer starvation?**
Default is non-fair (higher throughput, but possible starvation). Fair mode orders by arrival (less starvation, lower throughput). Mention `StampedLock` as an alternative with optimistic reads, but it is not reentrant.

**Q10. Why do you call the `RemovalListener` *after* releasing the lock?**
Calling unknown code ("alien method", *Effective Java* item 79) while holding a lock can deadlock (listener takes another lock that someone holds while waiting for ours), stall every other thread (slow listener), or re-enter the cache. I collect removals in a local list and fire them after `unlock()`. A test proves the listener can call `cache.size()` safely.
*Where you can fall:* explaining that "ReentrantReadWriteLock is reentrant so it's fine". Reentrancy fixes self-deadlock, not slowness or cross-lock deadlock.

**Q11. Do `Node` fields need `volatile`?**
No. Every access to nodes happens while holding the lock, and `unlock()` → `lock()` creates a happens-before edge, so changes are visible to the next lock holder.

**Q12. Why `LongAdder` for stats? Why not `long` or `AtomicLong`?**
Plain `long`: the miss path increments *under the read lock*, where many threads run simultaneously, so `misses++` (read-modify-write) loses updates. `AtomicLong` is correct but all threads CAS one cell; `LongAdder` stripes the counter across cells, so it scales better under contention. Trade-off: `sum()` isn't an atomic snapshot.
*Where you can fall:* thinking "it's inside a lock so it's safe". The *read* lock is shared.

**Q13. Can your cache deadlock?** One lock, so no lock-ordering problem. The only risks: the read→write upgrade (avoided), and alien calls under the lock (avoided).

**Q14. How did you test thread safety?**
8 threads x 50k random put/get/remove/peek on a small capacity, then assert: values always match their key (no corruption), `map.size() == list length`, links consistent (`checkInvariants()`), `size <= capacity`, and hits+misses == number of `get` calls.
*Where you can fall:* saying "tests prove it's thread-safe". Tests can only find bugs, not prove their absence. Mention jcstress / running tests many times / thread sanitizers.

**Q15. Is `if (!cache.containsKey(k)) cache.put(k, load(k))` safe?**
Each call is atomic, the sequence is not (check-then-act race): two threads may both load. Fix: an atomic `computeIfAbsent`-style API. Also the **cache stampede / thundering herd**: on a popular key expiry, 1000 threads all hit the database. Fix: per-key `CompletableFuture` in a `ConcurrentHashMap` so only one thread loads, the rest wait on the same future. (Don't run the loader while holding the global lock: it blocks everything.)

**Q16. Why start the cleaner in `build()` and not the constructor?**
Starting a thread from a constructor lets `this` escape before construction finishes; the other thread may see partially initialised state. A static factory/builder starts it after the object is fully built.

**Q17. Your cleaner uses `scheduleWithFixedDelay`. Why not `scheduleAtFixedRate`? Why the try/catch?**
FixedDelay waits N after each run *finishes*, so slow sweeps never pile up. If a scheduled task throws, the executor **silently cancels all future runs**; hence `safePurge()` catches `Throwable`. The thread is a daemon so it can't keep the JVM alive; `close()` calls `shutdownNow()`.

**Q18. `purgeExpired()` holds the write lock for O(n). Problem?**
Yes: latency spike for every other thread on big caches. Improvements: sweep in bounded batches (release lock between batches); keep entries in a min-heap / `DelayQueue` ordered by expiry (O(log n) insert, O(1) peek); a hashed **timing wheel** (what Netty/Kafka/Caffeine use); or probabilistic sampling like Redis.

---

## 3. TTL

**Q19. Lazy vs active expiration?**
Lazy: check on access (cheap, but dead entries hold memory until touched). Active: background sweep (bounds memory, costs CPU/lock time). I do both, like Redis.

**Q20. Why `System.nanoTime()` and not `currentTimeMillis()`?**
`currentTimeMillis` is wall-clock: NTP corrections or a manual change can jump it backwards/forwards and expire or immortalise entries. `nanoTime` is monotonic but has an arbitrary origin and may wrap, so compare **differences**: `now - deadline >= 0`.
*Where you can fall:* writing `now >= deadline`; it breaks at wrap-around.

**Q21. TTL vs TTI (time-to-idle)?** Mine is TTL ("since write"); `get` does not extend it (there's a test for that). For TTI, reset `expiresAt` inside `get`. Say which one you chose and why.

**Q22. How do you unit-test TTL without `Thread.sleep`?**
Inject the clock (`LongSupplier`). Tests advance a fake clock, so they are instant and never flaky. Only one test uses real time (the cleaner thread).

**Q23. Can an expired entry make a live one get evicted?**
Yes, in my version: eviction always takes `tail.prev` even if an expired entry sits elsewhere. Improvement: when full, purge expired entries first. Knowing this limitation is a plus.

---

## 4. Java / generics / API design

**Q24. What requirements do you place on `K`?** Correct, consistent `equals`/`hashCode`, and **immutability** while in the cache. A mutable key whose hash changes becomes unreachable (a silent leak).

**Q25. Why forbid null keys/values?** `null` from `get` would be ambiguous ("absent" vs "cached null"). `ConcurrentHashMap` makes the same choice. `get` returns `Optional<V>` for the same reason.
*Where you can fall:* "Optional everywhere" is not the rule: don't use it for fields or parameters.

**Q26. Why a static nested `Node` class?** A non-static inner class keeps a hidden reference to the outer cache in every node (extra memory per entry, and keeps the cache alive). Static nested has neither.

**Q27. Why can't you write `new Node<K,V>[n]` / `new LruTtlCache<String,Integer>[1]`?** Type erasure: generic array creation is illegal because arrays are reified, generics aren't. (I hit this in a test and used `AtomicReference` instead.)

**Q28. Why a Builder? Why `final class`? Why a `record` for stats?**
Builder: many optional settings, validated in one place, immutable result. `final`: not designed for inheritance (*Effective Java* item 19). Record: immutable value carrier with no boilerplate (Java 16+).

**Q29. Why an interface `Cache<K,V>` plus an implementation?** Program to an interface; lets callers swap implementations (e.g. a no-op cache for tests) and shows API design thinking.

---

## 5. Bigger-picture / system design

**Q30. LRU vs LFU vs FIFO?** LRU: simple, good for recency; weak against **scan pollution** (one big scan flushes the hot set). LFU: keeps popular items but is slow to adapt. Caffeine uses **W-TinyLFU**, combining both. Ehcache/Redis offer several policies.

**Q31. How would you scale it past one lock?** Striping (Q7). Trade-off: global LRU order is lost, capacity is divided per shard (skew can evict early).

**Q32. Count-based vs memory-based capacity?** Mine is count-based. Memory-based needs a *weigher* per entry (estimating Java object size is hard; JOL, or just use value byte-size for byte[]/String).

**Q33. Cache-aside vs read-through vs write-through vs write-back?** Be able to define all four and say mine is a building block for cache-aside (the demo uses it).

**Q34. Cache invalidation / consistency?** "There are only two hard things…". TTL is a bound on staleness; explicit `remove` on writes; versioned keys; events.

**Q35. Make it distributed?** This is a *local* cache. For shared state: Redis/Memcached, consistent hashing for sharding, replication; local cache in front (two-level cache) with invalidation messages.

**Q36. GC impact?** One `Node` object per entry plus map entry: allocation and GC pressure for millions of entries. Options: primitive-keyed maps, off-heap (Chronicle Map, OHC), `SoftReference` values (unpredictable; generally discouraged).

**Q37. Why not use Caffeine / Guava?** In production you would. This project is to understand what they do internally. (Say it first, before they do.)

---

## 6. Resume honesty (important)

**Q38. "What did you measure?"**
The demo prints ops/sec, but that is a naive benchmark (no JIT warm-up, no JMH, one machine). Say that. If you want a performance claim on the resume, write a **JMH** benchmark first (compare against `Collections.synchronizedMap(LinkedHashMap)` and Caffeine) and quote those numbers.

Safe resume bullets:
- Implemented a thread-safe generic in-memory cache in Java (HashMap + custom doubly linked list) with O(1) get/put, LRU eviction and per-entry TTL expiry.
- Guarded shared state with `ReentrantReadWriteLock`; handled the read→write upgrade problem with a release-and-recheck pattern; kept stats contention-free with `LongAdder`.
- Added lazy + background (daemon `ScheduledExecutorService`) expiration, monotonic-clock TTL, and removal listeners invoked outside the lock to avoid deadlocks.
- Wrote 20+ JUnit 5 tests including an 8-thread stress test that asserts structural invariants; injected a fake clock for deterministic TTL tests.

---

## 7. Live-coding warm-ups they might ask

1. Implement LRU Cache (LeetCode 146) with `get`/`put` in O(1). Do it with and without `LinkedHashMap`.
2. Make it thread-safe. Which lock, and why is `synchronizedMap` not enough?
3. Add TTL to it. Where do you store the expiry? When do you check it?
4. Find the bug: a `get` that takes the read lock and calls `moveToFront`.
5. What happens if two threads call `put` with the same new key at the same time? (Both are serialized by the write lock; the second sees the first's node and takes the "replace" path. That's why the existence check must be *inside* the lock.)
