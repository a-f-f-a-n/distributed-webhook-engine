package com.webhook.engine.resilience;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

/**
 * Single-threaded Hashed Timing Wheel (Varghese &amp; Lauck, SOSP 1987) providing
 * lock-free O(1) schedule and O(1) cancel for high-concurrency HTTP deadlines.
 */
public final class HashedTimingWheel implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(HashedTimingWheel.class);

    private static final int STATE_PENDING = 0;
    private static final int STATE_CANCELLED = 1;
    private static final int STATE_EXPIRED = 2;

    private static final Timeout NOOP_TIMEOUT = () -> false;

    public interface Timeout {
        boolean cancel();
    }

    private final long tickNanos;
    private final int wheelSize;
    private final int mask;
    private final Bucket[] wheel;
    private final ConcurrentLinkedQueue<TimerTask> pendingAdds = new ConcurrentLinkedQueue<>();
    private final long startTimeNanos;
    private final Thread workerThread;
    private volatile boolean stopped;

    public HashedTimingWheel(long tickMs, int wheelSize, String threadName) {
        if (tickMs <= 0) {
            throw new IllegalArgumentException("tickMs must be > 0");
        }
        if (wheelSize < 2 || (wheelSize & (wheelSize - 1)) != 0) {
            throw new IllegalArgumentException("wheelSize must be a power of 2 and >= 2");
        }
        Objects.requireNonNull(threadName, "threadName must not be null");
        this.tickNanos = TimeUnit.MILLISECONDS.toNanos(tickMs);
        this.wheelSize = wheelSize;
        this.mask = wheelSize - 1;
        this.wheel = new Bucket[wheelSize];
        for (int i = 0; i < wheelSize; i++) {
            this.wheel[i] = new Bucket();
        }
        this.startTimeNanos = System.nanoTime();
        this.workerThread = new Thread(this::runLoop, threadName);
        this.workerThread.setDaemon(true);
        this.workerThread.start();
    }

    public Timeout schedule(Runnable task, long delayMs) {
        Objects.requireNonNull(task, "task must not be null");
        if (stopped) {
            return NOOP_TIMEOUT;
        }
        long safeDelayMs = Math.max(0L, delayMs);
        long elapsedNanos = Math.max(0L, System.nanoTime() - startTimeNanos);
        long delayNanos = TimeUnit.MILLISECONDS.toNanos(safeDelayMs);
        long targetNanos = (Long.MAX_VALUE - elapsedNanos < delayNanos)
                ? Long.MAX_VALUE
                : elapsedNanos + delayNanos;
        long deadlineTick = (targetNanos == Long.MAX_VALUE)
                ? Long.MAX_VALUE / 2
                : (targetNanos + tickNanos - 1L) / tickNanos;
        TimerTask timerTask = new TimerTask(task, deadlineTick);
        pendingAdds.add(timerTask);
        if (stopped && timerTask.cancel()) {
            return NOOP_TIMEOUT;
        }
        return timerTask;
    }

    @Override
    public void close() {
        stopped = true;
        LockSupport.unpark(workerThread);
        try {
            workerThread.join(1_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void runLoop() {
        long tick = 0L;
        while (!stopped) {
            long tickDeadline = startTimeNanos + (tick + 1L) * tickNanos;
            while (!stopped) {
                long remaining = tickDeadline - System.nanoTime();
                if (remaining <= 0L) {
                    break;
                }
                LockSupport.parkNanos(remaining);
            }
            if (stopped) {
                break;
            }
            transferPendingTasks(tick);
            wheel[(int) (tick & mask)].expire();
            tick++;
        }
        pendingAdds.clear();
    }

    private void transferPendingTasks(long currentTick) {
        TimerTask task;
        while ((task = pendingAdds.poll()) != null) {
            if (task.state.get() != STATE_PENDING) {
                continue;
            }
            long targetTick = task.deadlineTick > 0L ? task.deadlineTick - 1L : 0L;
            long calculated = Math.max(currentTick, targetTick);
            long ticksAhead = calculated - currentTick;
            task.remainingRounds = ticksAhead / wheelSize;
            int bucketIndex = (int) (calculated & mask);
            wheel[bucketIndex].add(task);
        }
    }

    private static final class TimerTask implements Timeout {
        final Runnable task;
        final long deadlineTick;
        final AtomicInteger state = new AtomicInteger(STATE_PENDING);
        long remainingRounds;
        TimerTask prev;
        TimerTask next;

        TimerTask(Runnable task, long deadlineTick) {
            this.task = task;
            this.deadlineTick = deadlineTick;
        }

        @Override
        public boolean cancel() {
            return state.compareAndSet(STATE_PENDING, STATE_CANCELLED);
        }

        boolean expireIfPending() {
            return state.compareAndSet(STATE_PENDING, STATE_EXPIRED);
        }
    }

    private static final class Bucket {
        private TimerTask head;
        private TimerTask tail;

        void add(TimerTask task) {
            task.prev = tail;
            task.next = null;
            if (tail == null) {
                head = task;
            } else {
                tail.next = task;
            }
            tail = task;
        }

        private TimerTask remove(TimerTask task) {
            TimerTask next = task.next;
            if (task.prev != null) {
                task.prev.next = next;
            } else {
                head = next;
            }
            if (next != null) {
                next.prev = task.prev;
            } else {
                tail = task.prev;
            }
            task.prev = null;
            task.next = null;
            return next;
        }

        void expire() {
            TimerTask current = head;
            while (current != null) {
                if (current.state.get() == STATE_CANCELLED) {
                    current = remove(current);
                    continue;
                }
                if (current.remainingRounds > 0L) {
                    current.remainingRounds--;
                    current = current.next;
                    continue;
                }
                TimerTask next = remove(current);
                if (current.expireIfPending()) {
                    try {
                        current.task.run();
                    } catch (RuntimeException ex) {
                        log.warn("Timer wheel task threw unexpected exception", ex);
                    }
                }
                current = next;
            }
        }
    }
}
