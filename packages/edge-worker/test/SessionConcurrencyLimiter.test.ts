import { describe, expect, it } from "vitest";
import {
	SessionConcurrencyLimiter,
	SessionLimitExceededError,
} from "../src/SessionConcurrencyLimiter";

describe("SessionConcurrencyLimiter", () => {
	describe("construction", () => {
		it("rejects non-positive maxConcurrent", () => {
			expect(
				() =>
					new SessionConcurrencyLimiter({ maxConcurrent: 0, maxQueueSize: 10 }),
			).toThrow(RangeError);
			expect(
				() =>
					new SessionConcurrencyLimiter({
						maxConcurrent: -1,
						maxQueueSize: 10,
					}),
			).toThrow(RangeError);
		});

		it("rejects negative maxQueueSize", () => {
			expect(
				() =>
					new SessionConcurrencyLimiter({ maxConcurrent: 5, maxQueueSize: -1 }),
			).toThrow(RangeError);
		});

		it("accepts maxQueueSize=0 (no queuing)", () => {
			const lim = new SessionConcurrencyLimiter({
				maxConcurrent: 1,
				maxQueueSize: 0,
			});
			expect(lim.status()).toEqual({
				active: 0,
				queued: 0,
				maxConcurrent: 1,
				maxQueueSize: 0,
			});
		});
	});

	describe("acquire/release", () => {
		it("acquires immediately when under maxConcurrent", async () => {
			const lim = new SessionConcurrencyLimiter({
				maxConcurrent: 3,
				maxQueueSize: 10,
			});
			await lim.acquire("s1");
			await lim.acquire("s2");
			expect(lim.status()).toMatchObject({ active: 2, queued: 0 });
		});

		it("queues when at maxConcurrent and resolves on release", async () => {
			const lim = new SessionConcurrencyLimiter({
				maxConcurrent: 1,
				maxQueueSize: 10,
			});
			await lim.acquire("s1");
			expect(lim.status()).toMatchObject({ active: 1, queued: 0 });

			let s2Acquired = false;
			const s2 = lim.acquire("s2").then(() => {
				s2Acquired = true;
			});
			// Should still be queued — give the microtask queue a tick to settle
			await new Promise((r) => setImmediate(r));
			expect(s2Acquired).toBe(false);
			expect(lim.status()).toMatchObject({ active: 1, queued: 1 });

			lim.release("s1");
			await s2;
			expect(s2Acquired).toBe(true);
			expect(lim.status()).toMatchObject({ active: 1, queued: 0 });
		});

		it("preserves FIFO order when multiple sessions are queued", async () => {
			const lim = new SessionConcurrencyLimiter({
				maxConcurrent: 1,
				maxQueueSize: 10,
			});
			await lim.acquire("first");

			const order: string[] = [];
			const p2 = lim.acquire("s2").then(() => order.push("s2"));
			const p3 = lim.acquire("s3").then(() => order.push("s3"));
			const p4 = lim.acquire("s4").then(() => order.push("s4"));

			lim.release("first");
			await p2;
			expect(order).toEqual(["s2"]);
			lim.release("s2");
			await p3;
			expect(order).toEqual(["s2", "s3"]);
			lim.release("s3");
			await p4;
			expect(order).toEqual(["s2", "s3", "s4"]);
		});

		it("throws SessionLimitExceededError when queue is full", async () => {
			const lim = new SessionConcurrencyLimiter({
				maxConcurrent: 1,
				maxQueueSize: 2,
			});
			await lim.acquire("active");
			void lim.acquire("q1");
			void lim.acquire("q2");
			await expect(lim.acquire("q3")).rejects.toThrow(
				SessionLimitExceededError,
			);
			await expect(lim.acquire("q3")).rejects.toMatchObject({
				maxConcurrent: 1,
				maxQueueSize: 2,
			});
		});

		it("is idempotent for an already-active session (re-entry)", async () => {
			const lim = new SessionConcurrencyLimiter({
				maxConcurrent: 2,
				maxQueueSize: 10,
			});
			await lim.acquire("s1");
			await lim.acquire("s1"); // re-entry
			await lim.acquire("s1");
			expect(lim.status()).toMatchObject({ active: 1, queued: 0 });
		});

		it("release of unknown session is a safe no-op", () => {
			const lim = new SessionConcurrencyLimiter({
				maxConcurrent: 1,
				maxQueueSize: 10,
			});
			expect(() => lim.release("unknown")).not.toThrow();
			expect(lim.status()).toMatchObject({ active: 0, queued: 0 });
		});

		it("releasing twice is a safe no-op (does not over-decrement)", async () => {
			const lim = new SessionConcurrencyLimiter({
				maxConcurrent: 1,
				maxQueueSize: 10,
			});
			await lim.acquire("s1");
			lim.release("s1");
			lim.release("s1");
			expect(lim.status()).toMatchObject({ active: 0, queued: 0 });
		});

		it("removes session from queue on release if never promoted", async () => {
			const lim = new SessionConcurrencyLimiter({
				maxConcurrent: 1,
				maxQueueSize: 10,
			});
			await lim.acquire("active");
			const p = lim.acquire("queued");
			expect(lim.status()).toMatchObject({ active: 1, queued: 1 });

			// Caller decides to abort while still queued
			lim.release("queued");
			expect(lim.status()).toMatchObject({ active: 1, queued: 0 });

			// The pending promise will hang forever in this case, but the queue is clean.
			// In real usage the caller would never await `p` after releasing.
			void p;
		});

		it("isActive reports whether a session holds a slot", async () => {
			const lim = new SessionConcurrencyLimiter({
				maxConcurrent: 1,
				maxQueueSize: 10,
			});
			expect(lim.isActive("s1")).toBe(false);
			await lim.acquire("s1");
			expect(lim.isActive("s1")).toBe(true);
			lim.release("s1");
			expect(lim.isActive("s1")).toBe(false);
		});
	});

	describe("integration scenario: burst of 10 with concurrent=3", () => {
		it("processes all 10 in FIFO order with at most 3 active at once", async () => {
			const lim = new SessionConcurrencyLimiter({
				maxConcurrent: 3,
				maxQueueSize: 20,
			});
			const ids = Array.from({ length: 10 }, (_, i) => `s${i}`);

			// Track when each id acquires
			const acquireOrder: string[] = [];
			const acquisitions = ids.map((id) =>
				lim.acquire(id).then(() => {
					acquireOrder.push(id);
				}),
			);

			// Let synchronous acquires settle
			await new Promise((r) => setImmediate(r));
			expect(lim.status()).toMatchObject({ active: 3, queued: 7 });
			expect(acquireOrder).toEqual(["s0", "s1", "s2"]);

			// Complete them one at a time; each release should promote the next FIFO entry
			for (let i = 0; i < 10; i++) {
				const next = `s${i}`;
				lim.release(next);
				// give the promotion microtask a tick
				await new Promise((r) => setImmediate(r));
			}

			await Promise.all(acquisitions);
			expect(acquireOrder).toEqual(ids); // strict FIFO across all 10
			expect(lim.status()).toMatchObject({ active: 0, queued: 0 });
		});
	});
});
