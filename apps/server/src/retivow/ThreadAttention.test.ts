import { it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { expect } from "vite-plus/test";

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
