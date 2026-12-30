package com.webhook.engine.resilience;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AdaptiveEndpointControllerTest {

    @Test
    void enforcesInitialCapAndReleasesSlots() {
        AdaptiveEndpointController controller = new AdaptiveEndpointController(8, 2, 16);
        assertEquals(8, controller.currentConcurrencyLimit("ep-1"));
        for (int i = 0; i < 8; i++) {
            assertTrue(controller.tryAcquireSlot("ep-1"));
        }
        assertFalse(controller.tryAcquireSlot("ep-1"));
        controller.releaseSlot("ep-1");
        assertTrue(controller.tryAcquireSlot("ep-1"));
    }

    @Test
    void rampsUpOnLowRttAndBacksOffOnQueueingDelayOrTimeout() {
        AdaptiveEndpointController controller = new AdaptiveEndpointController(8, 2, 16);
        for (int i = 0; i < 8; i++) {
            assertTrue(controller.tryAcquireSlot("ep-fast"));
        }
        // Baseline fast RTT -> low queue size while actively utilized ramps limit upward
        for (int i = 0; i < 12; i++) {
            controller.recordLatency("ep-fast", 10_000_000L, false);
        }
        assertEquals(16, controller.currentConcurrencyLimit("ep-fast"));

        // High queueing delay (> beta) decreases limit
        for (int i = 0; i < 6; i++) {
            controller.recordLatency("ep-fast", 100_000_000L, false);
        }
        assertEquals(10, controller.currentConcurrencyLimit("ep-fast"));

        // Dropped/timeout decrements down to minLimit floor
        for (int i = 0; i < 20; i++) {
            controller.recordLatency("ep-fast", 10_000_000L, true);
        }
        assertEquals(2, controller.currentConcurrencyLimit("ep-fast"));
    }

    @Test
    void appliesMultiplicativeDecreaseOn429AndAdditiveRecoveryOn2xx() {
        AdaptiveEndpointController controller = new AdaptiveEndpointController(8, 2, 16);
        assertEquals(10.0, controller.effectiveRate("ep-rl", 10.0), 1e-6);

        controller.recordReceiver429("ep-rl");
        assertEquals(5.0, controller.effectiveRate("ep-rl", 10.0), 1e-6);

        controller.recordReceiver429("ep-rl");
        assertEquals(2.5, controller.effectiveRate("ep-rl", 10.0), 1e-6);

        // Floor at 0.1 * configuredRate
        for (int i = 0; i < 10; i++) {
            controller.recordReceiver429("ep-rl");
        }
        assertEquals(1.0, controller.effectiveRate("ep-rl", 10.0), 1e-6);

        // Additive recovery on 2xx back up to 1.0x
        controller.recordReceiverSuccess("ep-rl");
        assertEquals(2.0, controller.effectiveRate("ep-rl", 10.0), 1e-6);
        for (int i = 0; i < 20; i++) {
            controller.recordReceiverSuccess("ep-rl");
        }
        assertEquals(10.0, controller.effectiveRate("ep-rl", 10.0), 1e-6);
    }

    @Test
    void recordsSlotRejectionAndVegasConcurrencyMetrics() {
        var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        AdaptiveEndpointController controller = new AdaptiveEndpointController(8, 2, 16, registry);

        assertEquals(8.0, controller.minObservedConcurrencyLimit(), 1e-6);
        assertEquals(8.0, controller.avgObservedConcurrencyLimit(), 1e-6);

        for (int i = 0; i < 8; i++) {
            assertTrue(controller.tryAcquireSlot("ep-m"));
        }
        assertFalse(controller.tryAcquireSlot("ep-m"));
        assertEquals(1.0, registry.counter("webhook.delivery.endpoint_slot.rejected").count(), 1e-6);

        controller.recordLatency("ep-m", 10_000_000L, false);
        controller.recordLatency("ep-m", 10_000_000L, false);
        assertEquals(2.0, registry.counter("webhook.delivery.vegas.increase").count(), 1e-6);

        controller.recordLatency("ep-m", 100_000_000L, false);
        assertEquals(1.0, registry.counter("webhook.delivery.vegas.decrease.latency").count(), 1e-6);

        controller.recordLatency("ep-m", 10_000_000L, true);
        assertEquals(1.0, registry.counter("webhook.delivery.vegas.decrease.failure").count(), 1e-6);
        assertEquals(8.0, controller.minObservedConcurrencyLimit(), 1e-6);
        assertEquals(8.0, controller.avgObservedConcurrencyLimit(), 1e-6);
    }

    @Test
    void smoothsSingleTransientRttSpikeWithEwmaAndHonorsFixedConcurrencyMode() {
        var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        AdaptiveEndpointController ewma = new AdaptiveEndpointController(8, 2, 16, true, 0.2, registry);
        ewma.recordLatency("ep-ewma", 10_000_000L, false);
        // Single transient 30ms spike -> smoothed = 0.2*30 + 0.8*10 = 14ms -> q = 8*(1-10/14) = 2.29 <= 4.0
        ewma.recordLatency("ep-ewma", 30_000_000L, false);
        assertEquals(8, ewma.currentConcurrencyLimit("ep-ewma"));
        assertEquals(0.0, registry.counter("webhook.delivery.vegas.decrease.latency").count(), 1e-6);

        // Sustained high latency eventually crosses BETA and backs off
        for (int i = 0; i < 6; i++) {
            ewma.recordLatency("ep-ewma", 100_000_000L, false);
        }
        assertTrue(ewma.currentConcurrencyLimit("ep-ewma") < 8);
        assertTrue(registry.counter("webhook.delivery.vegas.decrease.latency").count() >= 1.0);

        // Fixed concurrency mode ignores latency and timeout feedback
        var fixedRegistry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        AdaptiveEndpointController fixed = new AdaptiveEndpointController(8, 2, 16, false, 0.2, fixedRegistry);
        for (int i = 0; i < 10; i++) {
            fixed.recordLatency("ep-fixed", 100_000_000L, false);
            fixed.recordLatency("ep-fixed", 100_000_000L, true);
        }
        assertEquals(8, fixed.currentConcurrencyLimit("ep-fixed"));
        assertEquals(0.0, fixedRegistry.counter("webhook.delivery.vegas.increase").count(), 1e-6);
        assertEquals(0.0, fixedRegistry.counter("webhook.delivery.vegas.decrease.latency").count(), 1e-6);
        assertEquals(0.0, fixedRegistry.counter("webhook.delivery.vegas.decrease.failure").count(), 1e-6);
    }
}
