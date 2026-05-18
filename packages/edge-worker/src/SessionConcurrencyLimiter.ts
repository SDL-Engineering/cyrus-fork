/**
 * SessionConcurrencyLimiter
 *
 * Bounds the number of concurrently active agent sessions and queues excess
 * requests in a bounded in-memory FIFO. Designed to be wired into the
 * EdgeWorker session-dispatch path so a burst of Linear webhooks cannot
 * spawn arbitrarily many parallel Claude SDK subprocesses.
 *
 * Three states:
 *   - active:   currently holding a slot (one entry per running session)
 *   - queued:   waiting for a slot; resolves the acquire() promise on promotion
 *   - rejected: queue is full → acquire() throws SessionLimitExceededError
 *
 * Idempotency: acquire() is a no-op for a sessionId that is already active.
 * This matters because a single Linear issue can produce multiple
 * `agentSessionPrompted` webhooks for the same session (e.g., mid-flight
 * user follow-ups), and we don't want to double-count the slot.
 *
 * Configuration is per-process via env vars (read by EdgeWorker, passed in):
 *   - MAX_CONCURRENT_SESSIONS  (default: unlimited / disabled)
 *   - MAX_QUEUE_SIZE           (default: 25)
 *
 * If MAX_CONCURRENT_SESSIONS is unset or <= 0, the limiter is bypassed
 * (preserves existing unbounded behavior).
 */

export interface SessionConcurrencyLimiterOptions {
	maxConcurrent: number;
	maxQueueSize: number;
	/** Optional logger; if omitted, falls back to console.info for operational visibility. */
	logger?: {
		info?: (msg: string) => void;
		warn?: (msg: string) => void;
		debug?: (msg: string) => void;
	};
}

export class SessionLimitExceededError extends Error {
	constructor(
		public readonly maxConcurrent: number,
		public readonly maxQueueSize: number,
	) {
		super(
			`Cyrus is at capacity: ${maxConcurrent} sessions active and the queue (${maxQueueSize}) is full. ` +
				`Please reassign or re-mention in a few minutes.`,
		);
		this.name = "SessionLimitExceededError";
	}
}

interface QueueEntry {
	sessionId: string;
	resolve: () => void;
	queuedAt: number;
}

/**
 * Snapshot of limiter state, useful for logging and tests.
 */
export interface LimiterStatus {
	active: number;
	queued: number;
	maxConcurrent: number;
	maxQueueSize: number;
}

export class SessionConcurrencyLimiter {
	private readonly active = new Set<string>();
	private readonly queue: QueueEntry[] = [];
	private readonly maxConcurrent: number;
	private readonly maxQueueSize: number;
	private readonly logger?: SessionConcurrencyLimiterOptions["logger"];

	constructor(opts: SessionConcurrencyLimiterOptions) {
		if (!Number.isInteger(opts.maxConcurrent) || opts.maxConcurrent <= 0) {
			throw new RangeError(
				`maxConcurrent must be a positive integer (got ${opts.maxConcurrent})`,
			);
		}
		if (!Number.isInteger(opts.maxQueueSize) || opts.maxQueueSize < 0) {
			throw new RangeError(
				`maxQueueSize must be a non-negative integer (got ${opts.maxQueueSize})`,
			);
		}
		this.maxConcurrent = opts.maxConcurrent;
		this.maxQueueSize = opts.maxQueueSize;
		this.logger = opts.logger;
	}

	/**
	 * Acquire a slot for the given session.
	 * - Resolves immediately if a slot is available.
	 * - Otherwise enqueues; the returned promise resolves when promoted.
	 * - Throws SessionLimitExceededError if the queue is also at capacity.
	 * - Idempotent: if sessionId already holds a slot, returns immediately.
	 */
	async acquire(sessionId: string): Promise<void> {
		if (this.active.has(sessionId)) {
			return; // idempotent re-entry
		}

		if (this.active.size < this.maxConcurrent) {
			this.active.add(sessionId);
			this.logInfo(
				`acquired slot for ${sessionId} (${this.active.size}/${this.maxConcurrent} active, ${this.queue.length} queued)`,
			);
			return;
		}

		if (this.queue.length >= this.maxQueueSize) {
			throw new SessionLimitExceededError(
				this.maxConcurrent,
				this.maxQueueSize,
			);
		}

		return new Promise<void>((resolve) => {
			this.queue.push({ sessionId, resolve, queuedAt: Date.now() });
			this.logInfo(
				`queued ${sessionId} at position ${this.queue.length} (${this.active.size}/${this.maxConcurrent} active, queue ${this.queue.length}/${this.maxQueueSize})`,
			);
		});
	}

	/**
	 * Release a slot held by the given session and promote the next queued one (if any).
	 * Safe to call multiple times; only the first call has effect.
	 * If sessionId is in the queue (never promoted), it is removed from the queue.
	 */
	release(sessionId: string): void {
		const wasActive = this.active.delete(sessionId);

		if (!wasActive) {
			// Maybe the session was queued but never promoted (e.g., aborted before its turn).
			const idx = this.queue.findIndex((q) => q.sessionId === sessionId);
			if (idx >= 0) {
				this.queue.splice(idx, 1);
				this.logDebug(
					`removed queued ${sessionId} (not yet promoted, queue now ${this.queue.length})`,
				);
			}
			return;
		}

		// Promote the next queued entry, if any.
		const next = this.queue.shift();
		if (next) {
			this.active.add(next.sessionId);
			const waitMs = Date.now() - next.queuedAt;
			this.logInfo(
				`promoted ${next.sessionId} after ${waitMs}ms wait (${this.active.size}/${this.maxConcurrent} active, ${this.queue.length} queued)`,
			);
			next.resolve();
		} else {
			this.logDebug(
				`released ${sessionId} (${this.active.size}/${this.maxConcurrent} active, ${this.queue.length} queued)`,
			);
		}
	}

	/** Read-only status snapshot. */
	status(): LimiterStatus {
		return {
			active: this.active.size,
			queued: this.queue.length,
			maxConcurrent: this.maxConcurrent,
			maxQueueSize: this.maxQueueSize,
		};
	}

	/** True if the given session currently holds a slot. */
	isActive(sessionId: string): boolean {
		return this.active.has(sessionId);
	}

	private logInfo(msg: string): void {
		this.logger?.info?.(`[ConcurrencyLimit] ${msg}`);
	}

	private logDebug(msg: string): void {
		this.logger?.debug?.(`[ConcurrencyLimit] ${msg}`);
	}
}
