package com.webhook.engine.resilience;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class SieveCacheTest {

    @Test
    void evictsUnvisitedOneHitWonderAndRetainsVisitedEntry() {
        SieveCache<String, String> cache = new SieveCache<>(3);
        cache.put("a", "1");
        cache.put("b", "2");
        cache.put("c", "3");
        // Mark "a" as visited (tail -> protected for one sweep)
        assertEquals("1", cache.get("a"));
        // Insert "d": hand sweeps "a" (clears visited), evicts "b" (unvisited)
        cache.put("d", "4");
        assertEquals(3, cache.size());
        assertEquals("1", cache.get("a"));
        assertNull(cache.get("b"));
        assertEquals("3", cache.get("c"));
        assertEquals("4", cache.get("d"));
    }

    @Test
    void supportsInvalidateAndGetOrCreate() {
        SieveCache<String, String> cache = new SieveCache<>(2);
        assertEquals("v1", cache.getOrCreate("k1", () -> "v1"));
        assertEquals("v1", cache.getOrCreate("k1", () -> "v2"));
        cache.invalidate("k1");
        assertNull(cache.get("k1"));
        assertEquals(0, cache.size());
        assertEquals("v3", cache.getOrCreate("k1", () -> "v3"));
    }

    @Test
    void respectsEvictablePredicateAndFallsBackWhenAllPinned() {
        AtomicBoolean pinA = new AtomicBoolean(true);
        AtomicBoolean pinB = new AtomicBoolean(false);
        SieveCache<String, AtomicBoolean> cache = new SieveCache<>(2, v -> !v.get());
        cache.put("a", pinA);
        cache.put("b", pinB);
        // Should evict "b" (evictable) instead of pinned "a"
        cache.put("c", new AtomicBoolean(true));
        assertNotNull(cache.get("a"));
        assertNull(cache.get("b"));
        assertNotNull(cache.get("c"));

        // Now all entries are non-evictable -> fallback evicts without looping
        cache.put("d", new AtomicBoolean(true));
        assertEquals(2, cache.size());
    }

    @Test
    void handlesConcurrentAccessAcrossVirtualThreads() throws Exception {
        SieveCache<Integer, Integer> cache = new SieveCache<>(64);
        List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < 16; t++) {
            final int id = t;
            threads.add(Thread.ofVirtual().start(() -> {
                for (int i = 0; i < 200; i++) {
                    int key = (id * 17 + i) % 128;
                    cache.getOrCreate(key, () -> key);
                    cache.get(key % 32);
                    if (i % 50 == 0) {
                        cache.invalidate(key);
                    }
                }
            }));
        }
        for (Thread t : threads) {
            t.join(5_000L);
        }
        assertEquals(true, cache.size() <= 64);
    }
}
