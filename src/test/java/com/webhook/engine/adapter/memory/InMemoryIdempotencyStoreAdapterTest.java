package com.webhook.engine.adapter.memory;

import com.webhook.engine.support.MutableClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InMemoryIdempotencyStoreAdapterTest {

    @Test
    void rejectsDuplicatesWithinTtlAndAllowsAfterExpiry() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        InMemoryIdempotencyStoreAdapter store = new InMemoryIdempotencyStoreAdapter(clock);

        assertTrue(store.tryAcquire("key-1", Duration.ofMinutes(5)));
        assertFalse(store.tryAcquire("key-1", Duration.ofMinutes(5)));

        clock.advance(Duration.ofMinutes(5));
        assertTrue(store.tryAcquire("key-1", Duration.ofMinutes(5)));
    }

    @Test
    void evictsExpiredEntriesWhenCapacityReached() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-03T12:00:00Z"));
        InMemoryIdempotencyStoreAdapter bounded = new InMemoryIdempotencyStoreAdapter(clock, 2);

        assertTrue(bounded.tryAcquire("k1", Duration.ofMinutes(1)));
        assertTrue(bounded.tryAcquire("k2", Duration.ofMinutes(1)));
        clock.advance(Duration.ofMinutes(2));

        assertTrue(bounded.tryAcquire("k3", Duration.ofMinutes(1)));
        assertEquals(1, bounded.size());
    }
}
