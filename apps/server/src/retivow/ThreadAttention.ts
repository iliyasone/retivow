/**
 * Per-thread attention state (retivow): threads stay in Active unless explicitly
 * moved into Background by their agent (`retivow_background`) or the user.
 * Backgrounded threads return to Active automatically when a run finishes or
 * waits on a blocking user request.
 */
import {
  IsoDateTime,
  type OrchestrationV2DomainEvent,
  RetivowAttentionError,
  type RetivowThreadAttentionActor,
  type RetivowThreadAttentionEntry,
  type RetivowThreadAttentionSnapshot,
  type RetivowThreadAttentionState,
  ThreadId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";

const TERMINAL_RUN_STATUSES = new Set(["completed", "failed", "interrupted", "cancelled"]);

export function autoForegroundReason(event: OrchestrationV2DomainEvent): string | null {
  if (event.type === "run.updated" && TERMINAL_RUN_STATUSES.has(event.payload.status)) {
    return `run:${event.payload.status}`;
  }
  if (
    event.type === "runtime-request.updated" &&
    event.payload.status === "pending" &&
    event.payload.kind !== "dynamic_tool_call" &&
    event.payload.kind !== "auth_refresh" &&
    event.payload.responseCapability.type !== "message"
  ) {
    return `request:${event.payload.kind}`;
  }
  if (event.type === "turn-item.updated") {
    if (event.payload.type === "secret_request" && event.payload.secretStatus === "pending") {
      return "request:secret";
    }
    if (event.payload.type === "link_request" && event.payload.linkStatus === "pending") {
      return "request:link";
    }
    if (event.payload.type === "handoff_request" && event.payload.handoffStatus === "pending") {
      return "request:handoff";
    }
  }
  return null;
}

interface AttentionRow {
  readonly thread_id: string;
  readonly state: string;
  readonly updated_by: string;
  readonly reason: string | null;
  readonly updated_at: string;
}

export class ThreadAttention extends Context.Service<
  ThreadAttention,
  {
    readonly getSnapshot: Effect.Effect<RetivowThreadAttentionSnapshot>;
    readonly getEntry: (threadId: ThreadId) => Effect.Effect<RetivowThreadAttentionEntry | null>;
    readonly setAttention: (input: {
      readonly threadId: ThreadId;
      readonly state: RetivowThreadAttentionState;
      readonly updatedBy: RetivowThreadAttentionActor;
      readonly reason?: string | undefined;
    }) => Effect.Effect<RetivowThreadAttentionEntry, RetivowAttentionError>;
    readonly subscribe: Stream.Stream<RetivowThreadAttentionSnapshot>;
  }
>()("t3/retivow/ThreadAttention") {}

const toError = (message: string) => (cause: unknown) =>
  new RetivowAttentionError({ message, cause });

const parseRow = (row: AttentionRow): RetivowThreadAttentionEntry | null => {
  if (row.state !== "background" && row.state !== "foreground") return null;
  const updatedBy: RetivowThreadAttentionActor = row.updated_by === "user" ? "user" : "agent";
  return {
    threadId: ThreadId.make(row.thread_id),
    state: row.state,
    updatedBy,
    reason: row.reason ?? null,
    updatedAt: IsoDateTime.make(row.updated_at),
  };
};

export const layer = Layer.effect(
  ThreadAttention,
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const pubsub = yield* PubSub.unbounded<{
      readonly seq: number;
      readonly snapshot: RetivowThreadAttentionSnapshot;
    }>();
    const entries = new Map<ThreadId, RetivowThreadAttentionEntry>();
    let seq = 0;

    yield* sql`
      CREATE TABLE IF NOT EXISTS retivow_thread_attention (
        thread_id TEXT PRIMARY KEY,
        state TEXT NOT NULL,
        updated_by TEXT NOT NULL,
        reason TEXT,
        updated_at TEXT NOT NULL
      )
    `.pipe(Effect.mapError(toError("Could not initialize retivow_thread_attention table")));

    const rows = yield* sql<AttentionRow>`
      SELECT thread_id, state, updated_by, reason, updated_at
      FROM retivow_thread_attention
      WHERE state = 'background'
    `.pipe(Effect.mapError(toError("Could not load retivow_thread_attention rows")));

    for (const row of rows) {
      const parsed = parseRow(row);
      if (parsed !== null && parsed.state === "background") {
        entries.set(parsed.threadId, parsed);
      }
    }

    const buildSnapshot = (): RetivowThreadAttentionSnapshot => ({
      entries: Array.from(entries.values()),
    });

    const getSnapshot = Effect.sync(buildSnapshot);

    const getEntry = (threadId: ThreadId) => Effect.sync(() => entries.get(threadId) ?? null);

    const setAttention = Effect.fn("ThreadAttention.setAttention")(function* (input: {
      readonly threadId: ThreadId;
      readonly state: RetivowThreadAttentionState;
      readonly updatedBy: RetivowThreadAttentionActor;
      readonly reason?: string | undefined;
    }) {
      const updatedAt = IsoDateTime.make(DateTime.formatIso(yield* DateTime.now));
      const trimmedReason = input.reason?.trim();
      const reason = trimmedReason && trimmedReason.length > 0 ? trimmedReason : null;
      const entry: RetivowThreadAttentionEntry = {
        threadId: input.threadId,
        state: input.state,
        updatedBy: input.updatedBy,
        reason,
        updatedAt,
      };

      if (input.state === "background") {
        yield* sql`
          INSERT INTO retivow_thread_attention (thread_id, state, updated_by, reason, updated_at)
          VALUES (${input.threadId}, ${entry.state}, ${entry.updatedBy}, ${entry.reason}, ${entry.updatedAt})
          ON CONFLICT(thread_id) DO UPDATE SET
            state = excluded.state,
            updated_by = excluded.updated_by,
            reason = excluded.reason,
            updated_at = excluded.updated_at
        `.pipe(Effect.mapError(toError("Could not store background attention state")));
        entries.set(input.threadId, entry);
      } else {
        yield* sql`
          DELETE FROM retivow_thread_attention
          WHERE thread_id = ${input.threadId}
        `.pipe(Effect.mapError(toError("Could not clear background attention state")));
        entries.delete(input.threadId);
      }

      seq += 1;
      yield* PubSub.publish(pubsub, { seq, snapshot: buildSnapshot() });
      return entry;
    });

    const subscribe: Stream.Stream<RetivowThreadAttentionSnapshot> = Stream.unwrap(
      Effect.gen(function* () {
        // Subscribe before snapshotting so writes during startup are never lost.
        const subscription = yield* PubSub.subscribe(pubsub);
        const initialSeq = seq;
        const initialSnapshot = buildSnapshot();
        return Stream.concat(
          Stream.make(initialSnapshot),
          Stream.fromSubscription(subscription).pipe(
            Stream.filter((update) => update.seq > initialSeq),
            Stream.map((update) => update.snapshot),
          ),
        );
      }),
    );

    return ThreadAttention.of({
      getSnapshot,
      getEntry,
      setAttention,
      subscribe,
    });
  }),
);

export const layerAutoForeground = Layer.effectDiscard(
  Effect.gen(function* () {
    const attention = yield* ThreadAttention;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const onEvent = Effect.fn("ThreadAttention.onEvent")(
      function* (event: OrchestrationV2DomainEvent) {
        const reason = autoForegroundReason(event);
        if (reason === null) return;
        const current = yield* attention.getEntry(event.threadId);
        if (current === null || current.state !== "background") return;
        if (event.type === "run.updated") {
          const shell = yield* threads
            .getThreadShell(event.threadId)
            .pipe(Effect.orElseSucceed(() => null));
          if (
            shell !== null &&
            shell.activeRunId !== null &&
            shell.activeRunId !== event.payload.id
          ) {
            return;
          }
        }
        yield* attention.setAttention({
          threadId: event.threadId,
          state: "foreground",
          updatedBy: "agent",
          reason,
        });
      },
      Effect.catchCause((cause) =>
        Effect.logWarning("retivow thread attention auto-foreground failed", { cause }),
      ),
    );
    yield* Stream.runForEach(threads.streamDomainEvents, onEvent).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("retivow thread attention event stream ended", { cause }),
      ),
      Effect.forkScoped,
    );
  }),
);
