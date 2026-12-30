package com.webhook.engine.resilience;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Thread-safe Deficit Round Robin (DRR) scheduler for fair multi-tenant dispatch,
 * preventing head-of-line blocking / noisy-neighbor starvation.
 */
public class DeficitRoundRobinScheduler<T> {

    private final int defaultQuantum;
    private final Map<String, Integer> tenantQuanta = new HashMap<>();
    private final Map<String, Deque<T>> queues = new HashMap<>();
    private final Map<String, Integer> deficits = new HashMap<>();
    private final Deque<String> activeTenants = new ArrayDeque<>();

    public DeficitRoundRobinScheduler() {
        this(1);
    }

    public DeficitRoundRobinScheduler(int defaultQuantum) {
        if (defaultQuantum <= 0) {
            throw new IllegalArgumentException("defaultQuantum must be > 0");
        }
        this.defaultQuantum = defaultQuantum;
    }

    public synchronized void setTenantQuantum(String tenantId, int quantum) {
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        if (quantum <= 0) {
            throw new IllegalArgumentException("quantum must be > 0");
        }
        tenantQuanta.put(tenantId, quantum);
    }

    public synchronized void enqueue(String tenantId, T item) {
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(item, "item must not be null");
        Deque<T> existing = queues.get(tenantId);
        if (existing == null) {
            existing = new ArrayDeque<>();
            queues.put(tenantId, existing);
            activeTenants.addLast(tenantId);
            deficits.putIfAbsent(tenantId, 0);
        }
        existing.addLast(item);
    }

    public synchronized List<T> pollBatch(int maxItems) {
        if (maxItems <= 0) {
            return List.of();
        }
        List<T> batch = new ArrayList<>(maxItems);
        while (batch.size() < maxItems && !activeTenants.isEmpty()) {
            String tenantId = activeTenants.pollFirst();
            Deque<T> tenantQueue = queues.get(tenantId);

            int quantum = tenantQuanta.getOrDefault(tenantId, defaultQuantum);
            int deficit = Math.min(deficits.getOrDefault(tenantId, 0), quantum) + quantum;

            while (!tenantQueue.isEmpty() && deficit > 0 && batch.size() < maxItems) {
                batch.add(tenantQueue.pollFirst());
                deficit--;
            }

            if (tenantQueue.isEmpty()) {
                queues.remove(tenantId);
                deficits.remove(tenantId);
            } else {
                deficits.put(tenantId, Math.min(deficit, quantum));
                activeTenants.addLast(tenantId);
            }
        }
        return batch;
    }

    public synchronized int pendingCount() {
        int total = 0;
        for (Deque<T> q : queues.values()) {
            total += q.size();
        }
        return total;
    }
}
