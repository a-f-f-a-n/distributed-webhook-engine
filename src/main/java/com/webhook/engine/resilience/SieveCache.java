package com.webhook.engine.resilience;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Bounded cache implementing the SIEVE eviction algorithm (Zhang, Yang et al., USENIX NSDI 2024).
 * Cache hits are completely lock-free (setting a single visited flag), while misses and
 * evictions run in amortized O(1) time under an eviction lock.
 */
public final class SieveCache<K, V> {

    private final int capacity;
    private final Predicate<V> evictable;
    private final ConcurrentHashMap<K, Node<K, V>> map = new ConcurrentHashMap<>();
    private final ReentrantLock evictionLock = new ReentrantLock();

    private Node<K, V> head;
    private Node<K, V> tail;
    private Node<K, V> hand;

    public SieveCache(int capacity) {
        this(capacity, v -> true);
    }

    public SieveCache(int capacity, Predicate<V> evictable) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }
        this.capacity = capacity;
        this.evictable = Objects.requireNonNull(evictable, "evictable must not be null");
    }

    public V get(K key) {
        Objects.requireNonNull(key, "key must not be null");
        Node<K, V> node = map.get(key);
        if (node == null) {
            return null;
        }
        if (!node.visited) {
            node.visited = true;
        }
        return node.value;
    }

    public V getOrCreate(K key, Supplier<V> factory) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(factory, "factory must not be null");
        V existing = get(key);
        if (existing != null) {
            return existing;
        }
        evictionLock.lock();
        try {
            Node<K, V> current = map.get(key);
            if (current != null) {
                if (!current.visited) {
                    current.visited = true;
                }
                return current.value;
            }
            if (map.size() >= capacity) {
                evictOne();
            }
            V value = Objects.requireNonNull(factory.get(), "factory returned null");
            Node<K, V> node = new Node<>(key, value);
            addToHead(node);
            map.put(key, node);
            return value;
        } finally {
            evictionLock.unlock();
        }
    }

    public void put(K key, V value) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(value, "value must not be null");
        evictionLock.lock();
        try {
            Node<K, V> existing = map.get(key);
            if (existing != null) {
                existing.value = value;
                existing.visited = true;
                return;
            }
            if (map.size() >= capacity) {
                evictOne();
            }
            Node<K, V> node = new Node<>(key, value);
            addToHead(node);
            map.put(key, node);
        } finally {
            evictionLock.unlock();
        }
    }

    public void invalidate(K key) {
        Objects.requireNonNull(key, "key must not be null");
        evictionLock.lock();
        try {
            Node<K, V> node = map.remove(key);
            if (node != null) {
                unlink(node);
            }
        } finally {
            evictionLock.unlock();
        }
    }

    public int size() {
        return map.size();
    }

    public void forEachValue(Consumer<V> action) {
        Objects.requireNonNull(action, "action must not be null");
        for (Node<K, V> node : map.values()) {
            action.accept(node.value);
        }
    }

    private void evictOne() {
        int maxSteps = Math.max(2, map.size() * 2 + 2);
        Node<K, V> candidate = hand != null ? hand : tail;
        for (int i = 0; i < maxSteps && candidate != null; i++) {
            if (!evictable.test(candidate.value)) {
                candidate = candidate.prev != null ? candidate.prev : tail;
                continue;
            }
            if (candidate.visited) {
                candidate.visited = false;
                candidate = candidate.prev != null ? candidate.prev : tail;
                continue;
            }
            hand = candidate.prev != null ? candidate.prev : tail;
            if (hand == candidate) {
                hand = null;
            }
            map.remove(candidate.key);
            unlink(candidate);
            return;
        }
        Node<K, V> fallback = candidate != null ? candidate : tail;
        if (fallback != null) {
            hand = fallback.prev != null ? fallback.prev : tail;
            if (hand == fallback) {
                hand = null;
            }
            map.remove(fallback.key);
            unlink(fallback);
        }
    }

    private void addToHead(Node<K, V> node) {
        node.prev = null;
        node.next = head;
        if (head != null) {
            head.prev = node;
        } else {
            tail = node;
        }
        head = node;
    }

    private void unlink(Node<K, V> node) {
        if (hand == node) {
            hand = node.prev != null ? node.prev : tail;
            if (hand == node) {
                hand = null;
            }
        }
        if (node.prev != null) {
            node.prev.next = node.next;
        } else {
            head = node.next;
        }
        if (node.next != null) {
            node.next.prev = node.prev;
        } else {
            tail = node.prev;
        }
        node.prev = null;
        node.next = null;
    }

    private static final class Node<K, V> {
        final K key;
        volatile V value;
        volatile boolean visited;
        Node<K, V> prev;
        Node<K, V> next;

        Node(K key, V value) {
            this.key = key;
            this.value = value;
        }
    }
}
