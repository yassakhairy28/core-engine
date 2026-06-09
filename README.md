# Core Event Engine — Senior Backend Assessment

An enterprise-grade, in-memory event dispatcher and scheduler built with Node.js and TypeScript. This engine robustly handles asynchronous event processing under high concurrency while strictly adhering to complex constraints such as Per-Key FIFO Ordering, Backpressure, Graceful Shutdown, Poison-Event Isolation, and Fair Round-Robin Scheduling.

---

## 🏗️ Architecture & Core Design Decisions

Building a robust runtime engine requires a deep understanding of the Node.js Event Loop and concurrency management. The requirements introduce a deliberate conflict between **Global Concurrency (R1)** and **Per-Key Ordering (R2)**. A naive approach (like `Promise.all` or a generic `Semaphore`) either destroys throughput via head-of-line blocking or violates the strict ordering guarantees. Furthermore, a naive map iteration causes Key Starvation.

To resolve this, the engine is built as a **True Fair Round-Robin Scheduler**:

1. **Queueing Layer (`keyQueues: Map<string, Event[]>`)**: Groups incoming events by `partitionKey`. This guarantees that we never lose the sequential nature of events belonging to the same entity (e.g., `userId` or `conversationId`).
2. **Scheduler Layer (`readyKeys: string[]`)**: A FIFO queue of `partitionKey`s that have pending work. This guarantees Round-Robin Fairness so no single heavily-loaded key can starve other keys.
3. **Execution State (`activeKeys: Set<string>`)**: Tracks which `partitionKey` currently has an in-flight execution, ensuring absolute R2 order.
4. **Backpressure Layer (`waiters: Array`)**: A queue of Promise resolver functions to gracefully halt the producer when the engine hits its bounded memory limit.

---

## 📝 Answers to Technical Assessment Questions

### 1. Reconciling R1 (Global Concurrency) and R2 (Per-Key Ordering)
**Q: How did you reconcile R1 and R2? Describe the exact data structure and why a plain semaphore fails in R2.**

**Answer:**
We reconciled R1 and R2 by building a True Scheduler utilizing three states:
- `activeSlots: number` to track and cap global concurrency (R1).
- `keyQueues: Map<string, Event[]>` coupled with an `activeKeys: Set<string>` to ensure no two events of the same key run concurrently (R2).
- `readyKeys: string[]` to fairly pick the next idle key without starvation.

During the `pump()` cycle, we shift a key from `readyKeys`. If `activeSlots < maxConcurrency`, we lock the key (add to `activeKeys`), increment slots, and execute. When execution finishes, if the key still has pending events, it is pushed to the **back** of `readyKeys`. 

**Why a Plain Semaphore Fails:**
If you place a global semaphore in front of a single unified queue, you might dequeue an event (e.g., `k1-B`) while `k1-A` is still running. At this point, to maintain R2, you must wait for `k1-A` to finish before processing `k1-B`. But since you've already acquired a concurrency slot from the semaphore, you are holding a slot hostage doing nothing (head-of-line blocking). By using a Fair Scheduler algorithm, we skip blocked keys and dynamically route concurrency slots to ready keys.

### 2. Concurrency Slot Release
**Q: On error, where exactly does the concurrency slot return, and how did you guarantee it returns on every path (success / throw / timeout)? Show the exact line.**

**Answer:**
The slot is returned using a `.finally()` block attached to the asynchronous execution logic in `executeEvent`. Since `.finally()` is guaranteed to execute whether the inner Promise resolves successfully, hits `MAX_RETRIES`, or throws, it is the safest, most deterministic place to release resources.

**The exact code:**
```typescript
try {
    await this.processWithRetry(event, 0);
    // ...
} catch (error) {
    // Poison-event isolated
} finally {
    this.activeSlots--;
    this.activeKeys.delete(key);
    // Re-schedule key if it has more events, then pump()
}
```

### 3. Backpressure Implementation
**Q: How does `submit` apply backpressure — reject or await-for-room — and what did you choose and why? What is the failure mode if you get it wrong?**

**Answer:**
I implemented **`await-for-room`** (Promise suspension). When `submit()` detects that `getTotalQueueDepth() >= maxQueueDepth`, it creates a new Promise, pushes its `resolve` function into a `waiters` array, and `await`s it. When a running event finishes and vacates a slot in the buffer, the engine shifts a waiter and resolves it, unblocking the stalled `submit()` call.

**Why this choice?**
`await-for-room` is the industry standard for stream backpressure. It propagates backpressure upstream gracefully, forcing the producer to slow down without crashing the application with unhandled rejections.

**Failure Mode:**
If backpressure is implemented incorrectly (e.g., unbounded buffering), the application will suffer from unbounded memory growth under continuous overload, eventually leading to a catastrophic `Out Of Memory (OOM)` crash. 

### 4. Graceful Shutdown & State Integrity
**Q: During `shutdown`, how do you guarantee all buffered + in-flight finish in order, and how does the force-timeout path avoid state corruption?**

**Answer:**
When `shutdown()` is invoked:
1. `isShuttingDown` is set to `true`, and any suspended `waiters` (blocked submits) are immediately rejected.
2. It returns a `Promise` that only resolves inside the `.finally()` block when `activeSlots === 0` and `getTotalQueueDepth() === 0`. Because the dispatching loop (`pump`) uses `keyQueues` and `readyKeys`, buffered events naturally finish in strict R2 order.

**Force-Timeout Path:**
If `timeoutMs` triggers, we set a `isForceStopped = true` flag. This flag acts as a circuit breaker inside `pump()`. While in-flight events are allowed to finish and gracefully decrement `activeSlots`, the engine is strictly prohibited from dequeuing any new events from the `readyKeys`. The remaining events are synchronously extracted from the queues, and the queues are cleared. This guarantees zero state corruption because no new overlapping processes can start.

### 5. Distributed Execution (R1-R5 on Load Balancer + Shared Queue)
**Q: If the engine runs on 3 instances behind a load balancer pulling from a shared queue — which R1-R5 remain guaranteed locally, and which become impossible without external coordination?**

**Answer:**
- **R1 (Global Concurrency):** Guaranteed **Locally**. Each instance enforces its own limit, but the global limit becomes `3 * maxConcurrency`.
- **R2 (Per-Key Ordering):** **Impossible**. If two events for the same `partitionKey` are routed to two different instances, both instances will execute them concurrently, violating strict FIFO ordering. You would need external coordination like a Redis Lock or Kafka Partition Keys routing to sticky instances.
- **R3 (Backpressure):** Guaranteed **Locally**. Each instance protects its own memory.
- **R4 (Graceful Shutdown):** Guaranteed **Locally**. An instance can drain its local buffer and stop.
- **R5 (Poison-Event Isolation):** Guaranteed **Locally**. Application crashes are isolated.

---

## 🧪 Testing Strategy

The test suite is written using `Vitest` and heavily utilizes deterministic mock handlers (simulating sleep delays without flaky `Math.random` factors) to aggressively test concurrency limits and race conditions.

```bash
npm install
npm run build
npm run test
```

*Designed and implemented with strictly typed TypeScript following SOLID principles, Node.js Event Loop management, and advanced Scheduling Algorithms.*