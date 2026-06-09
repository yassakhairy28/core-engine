import { describe, it, expect, vi } from 'vitest';
import { EventEngine, type Event } from './engine.js';

// Helper to create deterministic sleep
const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

describe('EventEngine', () => {
    it('R1: Concurrency cap (instrument inFlight)', async () => {
        let maxInFlightObserved = 0;
        let currentInFlight = 0;
        
        const processEvent = async (event: Event) => {
            currentInFlight++;
            if (currentInFlight > maxInFlightObserved) maxInFlightObserved = currentInFlight;
            await sleep(10);
            currentInFlight--;
        };

        const engine = new EventEngine(2, 10, processEvent);
        
        // Submit 5 events with different keys
        const promises = Array.from({ length: 5 }).map((_, i) => 
            engine.submit({ id: `e${i}`, partitionKey: `k${i}`, payload: null })
        );

        await Promise.all(promises);
        await engine.shutdown();
        
        expect(maxInFlightObserved).toBeLessThanOrEqual(2);
        expect(engine.metrics().processed).toBe(5);
    });

    it('R2: Per-key FIFO ordering (interleaved hostile handlers)', async () => {
        const completions: string[] = [];
        
        const processEvent = async (event: Event) => {
            // First event for k1 is slow, second is fast
            if (event.id === 'k1-1') await sleep(50);
            else if (event.id === 'k1-2') await sleep(10);
            else await sleep(20);
            
            completions.push(event.id);
        };

        const engine = new EventEngine(5, 10, processEvent);
        
        // k1 events
        const p1 = engine.submit({ id: 'k1-1', partitionKey: 'k1', payload: null });
        const p2 = engine.submit({ id: 'k1-2', partitionKey: 'k1', payload: null });
        
        // k2 event (should finish before k1-1 because of concurrency)
        const p3 = engine.submit({ id: 'k2-1', partitionKey: 'k2', payload: null });
        
        await Promise.all([p1, p2, p3]);
        await engine.shutdown();

        // k1-1 must finish before k1-2
        const k1_1_index = completions.indexOf('k1-1');
        const k1_2_index = completions.indexOf('k1-2');
        expect(k1_1_index).toBeLessThan(k1_2_index);
        
        // Total processed
        expect(engine.metrics().processed).toBe(3);
    });

    it('R3: Backpressure bounded buffer', async () => {
        let active = 0;
        const processEvent = async () => {
            active++;
            await sleep(30);
            active--;
        };

        const engine = new EventEngine(1, 2, processEvent); // maxQueueDepth = 2
        
        // 1 will run immediately (inFlight)
        engine.submit({ id: '1', partitionKey: 'k1', payload: null });
        
        // 2 and 3 will fill the buffer
        engine.submit({ id: '2', partitionKey: 'k2', payload: null });
        engine.submit({ id: '3', partitionKey: 'k3', payload: null });
        
        // 4 will block on backpressure
        let blockedSubmitResolved = false;
        const p4 = engine.submit({ id: '4', partitionKey: 'k4', payload: null }).then(() => {
            blockedSubmitResolved = true;
        });

        // Wait a tiny bit to ensure p4 hasn't resolved yet
        await sleep(5);
        expect(blockedSubmitResolved).toBe(false);
        expect(engine.metrics().queueDepth).toBeLessThanOrEqual(2);

        await p4;
        expect(blockedSubmitResolved).toBe(true);

        await engine.shutdown();
        expect(engine.metrics().processed).toBe(4);
    });

    it('R4: Graceful shutdown (submit N, zero drops, exact order)', async () => {
        const completions: string[] = [];
        const processEvent = async (event: Event) => {
            await sleep(10);
            completions.push(event.id);
        };

        const engine = new EventEngine(2, 10, processEvent);
        
        for (let i = 0; i < 5; i++) {
            engine.submit({ id: `k1-${i}`, partitionKey: 'k1', payload: null });
        }
        
        const report = await engine.shutdown();
        expect(report.remainingEvents.length).toBe(0);
        expect(completions).toEqual(['k1-0', 'k1-1', 'k1-2', 'k1-3', 'k1-4']);
        expect(engine.metrics().processed).toBe(5);

        // Reject after shutdown
        await expect(engine.submit({ id: 'new', partitionKey: 'k1', payload: null }))
            .rejects.toThrow('Engine is shutting down');
    });

    it('R5: Poison-event isolation (dead-letter, slot release)', async () => {
        const completions: string[] = [];
        let retries = 0;
        
        const processEvent = async (event: Event) => {
            if (event.id === 'poison') {
                retries++;
                throw new Error('Poison');
            }
            completions.push(event.id);
            await sleep(10);
        };

        const engine = new EventEngine(2, 10, processEvent);
        
        // Submit poison
        engine.submit({ id: 'poison', partitionKey: 'k1', payload: null });
        // Submit valid event for same key
        engine.submit({ id: 'valid', partitionKey: 'k1', payload: null });
        // Submit valid event for different key
        engine.submit({ id: 'other', partitionKey: 'k2', payload: null });
        
        await engine.shutdown();
        
        expect(retries).toBe(3); // 1 initial + 2 retries (MAX_RETRIES = 2)
        expect(completions).toContain('valid');
        expect(completions).toContain('other');
        
        const metrics = engine.metrics();
        expect(metrics.failed).toBe(1);
        expect(metrics.deadLettered).toBe(1);
        expect(metrics.processed).toBe(2);
    });

    it('R6: Runtime reconfiguration (Stretch/bonus) - setMaxConcurrency', async () => {
        let currentInFlight = 0;
        let maxInFlightObserved = 0;

        const processEvent = async (event: Event) => {
            currentInFlight++;
            if (currentInFlight > maxInFlightObserved) maxInFlightObserved = currentInFlight;
            await sleep(20);
            currentInFlight--;
        };

        const engine = new EventEngine(1, 10, processEvent);
        
        // Submit 3 events. Since concurrency is 1, they should run sequentially
        const p1 = engine.submit({ id: '1', partitionKey: 'k1', payload: null });
        const p2 = engine.submit({ id: '2', partitionKey: 'k2', payload: null });
        const p3 = engine.submit({ id: '3', partitionKey: 'k3', payload: null });

        // Let the first one start
        await sleep(5);
        expect(engine.metrics().inFlight).toBe(1);
        
        // Increase concurrency to 3
        engine.setMaxConcurrency(3);
        
        // Wait for the others to be dispatched
        await sleep(5);
        expect(engine.metrics().inFlight).toBe(3); // Now all 3 should be running concurrently
        
        await Promise.all([p1, p2, p3]);
        await engine.shutdown();
        
        expect(maxInFlightObserved).toBe(3);
    });
});
