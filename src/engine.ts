// src/engine.ts

export type Event = {
    id: string;
    partitionKey: string;
    payload: unknown;
};

export type Metrics = {
    inFlight: number;
    queueDepth: number;
    processed: number;
    failed: number;
    deadLettered: number;
};

export type ShutdownReport = {
    remainingEvents: Event[];
};

export type ProcessEvent = (event: Event) => Promise<void>;

export interface Engine {
    submit(event: Event): Promise<void>;
    shutdown(opts?: { timeoutMs?: number }): Promise<ShutdownReport>;
    metrics(): Metrics;
    setMaxConcurrency(n: number): void;
}

export class EventEngine implements Engine {
    // 1. Queueing Layer
    private readonly keyQueues: Map<string, Event[]> = new Map();
    
    // 2. Scheduler Layer
    private readonly readyKeys: string[] = [];
    private readonly activeKeys: Set<string> = new Set();
    
    // 3. Backpressure Layer
    private readonly waiters: Array<{ resolve: () => void; reject: (err: Error) => void }> = [];
    
    // 4. State & Metrics
    private activeSlots: number = 0;
    private processedCount: number = 0;
    private failedCount: number = 0;
    private deadLetteredCount: number = 0;
    
    private isShuttingDown: boolean = false;
    private shutdownResolve: ((report: ShutdownReport) => void) | null = null;
    private isForceStopped: boolean = false;

    private readonly MAX_RETRIES = 2;

    constructor(
        private maxConcurrency: number,
        private readonly maxQueueDepth: number,
        private readonly processHandler: ProcessEvent
    ) {}

    public setMaxConcurrency(n: number): void {
        if (n < 1) throw new Error("Concurrency must be at least 1");
        this.maxConcurrency = n;
        this.pump();
    }

    public async submit(event: Event): Promise<void> {
        if (this.isShuttingDown) {
            throw new Error("Engine is shutting down");
        }
        
        // R3: Backpressure (Await-for-room)
        if (this.getTotalQueueDepth() >= this.maxQueueDepth) {
            await new Promise<void>((resolve, reject) => {
                this.waiters.push({ resolve, reject });
            });
        }
        
        // Ensure state is valid after suspension
        if (this.isShuttingDown) {
            throw new Error("Engine is shutting down");
        }

        // Add to Queue
        let queue = this.keyQueues.get(event.partitionKey);
        if (!queue) {
            queue = [];
            this.keyQueues.set(event.partitionKey, queue);
        }
        queue.push(event);

        // Add to Ready Queue if the key is idle
        if (!this.activeKeys.has(event.partitionKey) && !this.readyKeys.includes(event.partitionKey)) {
            this.readyKeys.push(event.partitionKey);
        }

        // Trigger the scheduler
        this.pump();
    }

    private pump(): void {
        if (this.isForceStopped) return;

        // R1: Bounded Global Concurrency & Dispatch Loop
        while (this.activeSlots < this.maxConcurrency && this.readyKeys.length > 0) {
            // FIFO Ready Queue for Round-Robin fairness
            const key = this.readyKeys.shift()!;
            
            // Extra safety guard (should theoretically not hit due to our management)
            if (this.activeKeys.has(key)) continue;

            const queue = this.keyQueues.get(key);
            if (!queue || queue.length === 0) continue;

            // R2: Per-Key FIFO Ordering
            const event = queue.shift()!;
            
            this.activeSlots++;
            this.activeKeys.add(key);
            
            // Release backpressure
            if (this.waiters.length > 0) {
                const waiter = this.waiters.shift()!;
                waiter.resolve();
            }

            // Execute asynchronously
            this.executeEvent(event, key);
        }
    }

    private async executeEvent(event: Event, key: string): Promise<void> {
        try {
            await this.processWithRetry(event, 0);
            this.processedCount++;
        } catch (error) {
            // R5: Poison-event isolation (Dead-letter after max retries)
            console.error(`[EventEngine] Event ${event.id} (Key: ${event.partitionKey}) failed after ${this.MAX_RETRIES} retries. Error:`, error);
            this.failedCount++;
            this.deadLetteredCount++;
        } finally {
            // R5 & General Resource Release
            this.activeSlots--;
            this.activeKeys.delete(key);

            // Reschedule or Cleanup
            const queue = this.keyQueues.get(key);
            if (queue && queue.length > 0) {
                // Fair Round-Robin: push to the END of ready queue
                this.readyKeys.push(key);
            } else if (queue && queue.length === 0) {
                this.keyQueues.delete(key);
            }

            // Check Shutdown State (R4)
            if (this.isShuttingDown && this.activeSlots === 0 && this.getTotalQueueDepth() === 0 && this.shutdownResolve) {
                this.shutdownResolve({ remainingEvents: [] });
                this.shutdownResolve = null;
            } else if (!this.isForceStopped) {
                // Pump the scheduler again
                this.pump();
            }
        }
    }

    // Isolated recursive retry mechanism
    private async processWithRetry(event: Event, attempt: number): Promise<void> {
        try {
            await this.processHandler(event);
        } catch (error) {
            if (attempt < this.MAX_RETRIES) {
                await this.processWithRetry(event, attempt + 1);
            } else {
                // Propagate to executeEvent to be marked as dead-lettered
                throw error;
            }
        }
    }

    public async shutdown(opts?: { timeoutMs?: number }): Promise<ShutdownReport> {
        this.isShuttingDown = true;

        // Immediately reject stalled producers
        for (const waiter of this.waiters) {
            waiter.reject(new Error("Engine is shutting down"));
        }
        this.waiters.length = 0;

        if (this.activeSlots === 0 && this.getTotalQueueDepth() === 0) {
            return { remainingEvents: [] };
        }

        const shutdownPromise = new Promise<ShutdownReport>((resolve) => {
            this.shutdownResolve = resolve;
        });

        if (opts?.timeoutMs !== undefined) {
            const timeoutPromise = new Promise<ShutdownReport>((resolve) => {
                setTimeout(() => {
                    this.isForceStopped = true;
                    const remaining: Event[] = [];
                    // Collect remaining unexecuted events
                    for (const queue of this.keyQueues.values()) {
                        remaining.push(...queue);
                    }
                    this.keyQueues.clear();
                    this.readyKeys.length = 0;
                    
                    if (this.shutdownResolve) {
                        this.shutdownResolve({ remainingEvents: remaining });
                        this.shutdownResolve = null;
                    }
                    resolve({ remainingEvents: remaining });
                }, opts.timeoutMs);
            });
            return Promise.race([shutdownPromise, timeoutPromise]);
        }

        return shutdownPromise;
    }

    public metrics(): Metrics {
        return {
            inFlight: this.activeSlots,
            queueDepth: this.getTotalQueueDepth(),
            processed: this.processedCount,
            failed: this.failedCount,
            deadLettered: this.deadLetteredCount
        };
    }

    private getTotalQueueDepth(): number {
        let total = 0;
        for (const queue of this.keyQueues.values()) {
            total += queue.length;
        }
        return total;
    }
}