import { it } from "@effect/vitest";
import {
  EventId,
  NodeId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ThreadShell,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import { expect } from "vite-plus/test";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ThreadAttention from "./ThreadAttention.ts";

const layer = ThreadAttention.layer.pipe(Layer.provideMerge(SqlitePersistence.layerMemory));

it.effect("persists background threads in SQLite and streams live attention updates", () =>
  Effect.gen(function* () {
    const attention = yield* ThreadAttention.ThreadAttention;
    const threadId = ThreadId.make("thread-retivow-attention-1");

    const initial = yield* attention.getSnapshot;
    expect(initial.entries).toEqual([]);

    const collector = yield* attention.subscribe.pipe(
      Stream.take(3),
      Stream.runCollect,
      Effect.forkScoped,
    );
    yield* Effect.yieldNow;

    const bg = yield* attention.setAttention({
      threadId,
      state: "background",
      updatedBy: "agent",
      reason: "Running long check",
    });
    expect(bg.state).toBe("background");
    expect(bg.updatedBy).toBe("agent");
    expect(bg.reason).toBe("Running long check");

    const afterBg = yield* attention.getSnapshot;
    expect(afterBg.entries.map((entry) => entry.threadId)).toEqual([threadId]);

    const fg = yield* attention.setAttention({
      threadId,
      state: "foreground",
      updatedBy: "agent",
      reason: "Ready for review",
    });
    expect(fg.state).toBe("foreground");

    const afterFg = yield* attention.getSnapshot;
    expect(afterFg.entries).toEqual([]);

    const snapshots = yield* Fiber.join(collector);
    expect(snapshots.map((snapshot) => snapshot.entries.length)).toEqual([0, 1, 0]);
  }).pipe(Effect.scoped, Effect.provide(layer)),
);

it.effect("does not lose a write occurring right after initial snapshot delivery", () =>
  Effect.gen(function* () {
    const attention = yield* ThreadAttention.ThreadAttention;
    const threadId = ThreadId.make("thread-retivow-attention-race");
    const gotInitial = yield* Deferred.make<void>();
    const allowContinue = yield* Deferred.make<void>();

    const collector = yield* attention.subscribe.pipe(
      Stream.mapEffect((snapshot) =>
        Effect.gen(function* () {
          if (snapshot.entries.length === 0) {
            yield* Deferred.succeed(gotInitial, undefined);
            yield* Deferred.await(allowContinue);
          }
          return snapshot;
        }),
      ),
      Stream.take(2),
      Stream.runCollect,
      Effect.forkScoped,
    );

    yield* Deferred.await(gotInitial);
    // Write while the subscriber is still handling the initial snapshot (before pulling live events).
    yield* attention.setAttention({
      threadId,
      state: "background",
      updatedBy: "agent",
    });
    yield* Deferred.succeed(allowContinue, undefined);

    const snapshots = yield* Fiber.join(collector);
    expect(snapshots.map((snapshot) => snapshot.entries.map((entry) => entry.threadId))).toEqual([
      [],
      [threadId],
    ]);
  }).pipe(Effect.scoped, Effect.provide(layer)),
);

it.effect("auto-foregrounds backgrounded threads on run completion and blocking requests", () =>
  Effect.gen(function* () {
    const eventsPubSub = yield* PubSub.unbounded<OrchestrationV2DomainEvent>();
    let activeRunId: RunId | null = null;
    const threadsLayer = Layer.succeed(ThreadManagementService.ThreadManagementService, {
      streamDomainEvents: Stream.fromPubSub(eventsPubSub),
      getThreadShell: (threadId: ThreadId) =>
        Effect.succeed({
          id: threadId,
          activeRunId,
        } as unknown as OrchestrationV2ThreadShell),
    } as unknown as ThreadManagementService.ThreadManagementService["Service"]);

    const testLayer = Layer.mergeAll(
      layer,
      ThreadAttention.layerAutoForeground.pipe(Layer.provide(Layer.mergeAll(layer, threadsLayer))),
    );

    yield* Effect.gen(function* () {
      const attention = yield* ThreadAttention.ThreadAttention;
      const threadId = ThreadId.make("thread-auto-fg-1");
      const now = yield* DateTime.now;
      const run1 = RunId.make("run-1");
      const run2 = RunId.make("run-2");

      yield* attention.setAttention({
        threadId,
        state: "background",
        updatedBy: "agent",
      });
      // Give the forked domain-event listener a turn to subscribe.
      yield* Effect.yieldNow;

      // Cancelling a queued run while another run is still active must keep the thread in Background.
      activeRunId = run1;
      yield* PubSub.publish(eventsPubSub, {
        id: EventId.make("evt-cancel-queued"),
        type: "run.updated",
        threadId,
        occurredAt: now,
        payload: { id: run2, status: "cancelled" },
      } as unknown as OrchestrationV2DomainEvent);
      yield* Effect.yieldNow;
      yield* Effect.yieldNow;
      expect((yield* attention.getEntry(threadId))?.state).toBe("background");

      // Internal dynamic_tool_call and nonblocking message-response requests must not pop out of Background.
      yield* PubSub.publish(eventsPubSub, {
        id: EventId.make("evt-dynamic-tool"),
        type: "runtime-request.updated",
        threadId,
        occurredAt: now,
        payload: {
          id: RuntimeRequestId.make("req-dyn"),
          nodeId: NodeId.make("node-1"),
          kind: "dynamic_tool_call",
          status: "pending",
          responseCapability: { type: "live" },
        },
      } as unknown as OrchestrationV2DomainEvent);
      yield* PubSub.publish(eventsPubSub, {
        id: EventId.make("evt-nonblocking-input"),
        type: "runtime-request.updated",
        threadId,
        occurredAt: now,
        payload: {
          id: RuntimeRequestId.make("req-msg"),
          nodeId: NodeId.make("node-1"),
          kind: "user_input",
          status: "pending",
          responseCapability: { type: "message" },
        },
      } as unknown as OrchestrationV2DomainEvent);
      yield* Effect.yieldNow;
      yield* Effect.yieldNow;
      expect((yield* attention.getEntry(threadId))?.state).toBe("background");

      // A blocking user_input question pops the thread back into Active.
      const waitForUserInputFg = yield* attention.subscribe.pipe(
        Stream.filter((snapshot) => snapshot.entries.length === 0),
        Stream.take(1),
        Stream.runCollect,
        Effect.forkScoped,
      );
      yield* Effect.yieldNow;
      yield* PubSub.publish(eventsPubSub, {
        id: EventId.make("evt-user-input"),
        type: "runtime-request.updated",
        threadId,
        occurredAt: now,
        payload: {
          id: RuntimeRequestId.make("req-ask"),
          nodeId: NodeId.make("node-1"),
          kind: "user_input",
          status: "pending",
          responseCapability: { type: "live" },
        },
      } as unknown as OrchestrationV2DomainEvent);
      yield* Fiber.join(waitForUserInputFg);
      expect(yield* attention.getEntry(threadId)).toBeNull();

      // Re-background, then complete the active run -> pops back into Active.
      yield* attention.setAttention({
        threadId,
        state: "background",
        updatedBy: "user",
      });
      activeRunId = null;
      const waitForRunCompleteFg = yield* attention.subscribe.pipe(
        Stream.filter((snapshot) => snapshot.entries.length === 0),
        Stream.take(1),
        Stream.runCollect,
        Effect.forkScoped,
      );
      yield* Effect.yieldNow;
      yield* PubSub.publish(eventsPubSub, {
        id: EventId.make("evt-run-complete"),
        type: "run.updated",
        threadId,
        occurredAt: now,
        payload: { id: run1, status: "completed" },
      } as unknown as OrchestrationV2DomainEvent);
      yield* Fiber.join(waitForRunCompleteFg);
      expect(yield* attention.getEntry(threadId)).toBeNull();

      // Re-background, then open a pending secret_request -> pops back into Active.
      yield* attention.setAttention({
        threadId,
        state: "background",
        updatedBy: "agent",
      });
      const waitForSecretFg = yield* attention.subscribe.pipe(
        Stream.filter((snapshot) => snapshot.entries.length === 0),
        Stream.take(1),
        Stream.runCollect,
        Effect.forkScoped,
      );
      yield* Effect.yieldNow;
      yield* PubSub.publish(eventsPubSub, {
        id: EventId.make("evt-secret-req"),
        type: "turn-item.updated",
        threadId,
        occurredAt: now,
        payload: {
          id: TurnItemId.make("item-secret"),
          type: "secret_request",
          secretStatus: "pending",
        },
      } as unknown as OrchestrationV2DomainEvent);
      yield* Fiber.join(waitForSecretFg);
      expect(yield* attention.getEntry(threadId)).toBeNull();
    }).pipe(Effect.provide(testLayer));
  }).pipe(Effect.scoped),
);
