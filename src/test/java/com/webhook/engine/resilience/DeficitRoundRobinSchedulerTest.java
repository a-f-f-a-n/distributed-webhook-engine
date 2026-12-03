package com.webhook.engine.resilience;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DeficitRoundRobinSchedulerTest {

    @Test
    void preventsNoisyNeighborStarvationAcrossTenants() {
        DeficitRoundRobinScheduler<String> scheduler = new DeficitRoundRobinScheduler<>(1);

        // Tenant A floods 5 items before Tenant B enqueues 2 items
        for (int i = 1; i <= 5; i++) {
            scheduler.enqueue("tenant-A", "A" + i);
        }
        scheduler.enqueue("tenant-B", "B1");
        scheduler.enqueue("tenant-B", "B2");

        // Fair interleaving: A1, B1, A2, B2, A3
        List<String> firstBatch = scheduler.pollBatch(5);
        assertEquals(List.of("A1", "B1", "A2", "B2", "A3"), firstBatch);

        List<String> remaining = scheduler.pollBatch(5);
        assertEquals(List.of("A4", "A5"), remaining);
        assertEquals(0, scheduler.pendingCount());
    }

    @Test
    void respectsWeightedTenantQuanta() {
        DeficitRoundRobinScheduler<String> scheduler = new DeficitRoundRobinScheduler<>(1);
        scheduler.setTenantQuantum("enterprise", 2);

        scheduler.enqueue("enterprise", "E1");
        scheduler.enqueue("enterprise", "E2");
        scheduler.enqueue("enterprise", "E3");
        scheduler.enqueue("standard", "S1");
        scheduler.enqueue("standard", "S2");

        List<String> batch = scheduler.pollBatch(5);
        assertEquals(List.of("E1", "E2", "S1", "E3", "S2"), batch);
    }
}
