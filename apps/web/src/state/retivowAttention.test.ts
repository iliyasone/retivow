import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  EnvironmentId,
  IsoDateTime,
  type RetivowThreadAttentionSnapshot,
  ThreadId,
} from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import { applyOptimisticAttention, type OptimisticAttentionEntry } from "./retivowAttention";

const envId = EnvironmentId.make("env-1");
const threadA = ThreadId.make("thread-a");
const threadB = ThreadId.make("thread-b");
const keyA = scopedThreadKey(scopeThreadRef(envId, threadA));
const keyB = scopedThreadKey(scopeThreadRef(envId, threadB));

function snapshotOf(
  entries: ReadonlyArray<{ readonly threadId: ThreadId; readonly updatedAt: string }>,
): RetivowThreadAttentionSnapshot {
  return {
    entries: entries.map((entry) => ({
      threadId: entry.threadId,
      state: "background",
      updatedBy: "agent",
      reason: null,
      updatedAt: IsoDateTime.make(entry.updatedAt),
    })),
  };
}

function keysFrom(
  snapshot: RetivowThreadAttentionSnapshot,
  optimistic: ReadonlyMap<string, OptimisticAttentionEntry>,
  acknowledged: WeakSet<OptimisticAttentionEntry>,
): string[] {
  const keys = new Set<string>(
    snapshot.entries.map((entry) => scopedThreadKey(scopeThreadRef(envId, entry.threadId))),
  );
  applyOptimisticAttention(keys, new Map([[envId, snapshot]]), optimistic, acknowledged);
  return [...keys].sort();
}

describe("applyOptimisticAttention", () => {
  it("keeps optimistic background across unrelated snapshots until the thread is acknowledged, then respects later foregrounding", () => {
    const acknowledged = new WeakSet<OptimisticAttentionEntry>();
    const pendingA: OptimisticAttentionEntry = {
      environmentId: envId,
      threadId: threadA,
      state: "background",
      confirmedUpdatedAt: null,
      settled: false,
    };
    const pendingMap = new Map([[keyA, pendingA]]);

    // 1. A moves optimistically while snapshot is still empty -> [A]
    expect(keysFrom(snapshotOf([]), pendingMap, acknowledged)).toEqual([keyA]);

    // 2. Unrelated snapshot for B arrives while A's RPC is in flight -> [A, B]
    const snapB = snapshotOf([{ threadId: threadB, updatedAt: "2026-12-09T15:00:01.000Z" }]);
    expect(keysFrom(snapB, pendingMap, acknowledged)).toEqual([keyA, keyB]);

    // 3. A's RPC resolves before A's own snapshot arrives -> still [A, B], no flicker back to Active
    const settledA: OptimisticAttentionEntry = {
      ...pendingA,
      confirmedUpdatedAt: "2026-12-09T15:00:02.000Z",
      settled: true,
    };
    const settledMap = new Map([[keyA, settledA]]);
    expect(keysFrom(snapB, settledMap, acknowledged)).toEqual([keyA, keyB]);

    // 4. Snapshot acknowledging A arrives -> [A, B] and marks settledA acknowledged
    const snapBA = snapshotOf([
      { threadId: threadB, updatedAt: "2026-12-09T15:00:01.000Z" },
      { threadId: threadA, updatedAt: "2026-12-09T15:00:02.000Z" },
    ]);
    expect(keysFrom(snapBA, settledMap, acknowledged)).toEqual([keyA, keyB]);

    // 5. Server later auto-foregrounds A -> A returns to Active ([B]), not pinned by stale settledA
    expect(keysFrom(snapB, settledMap, acknowledged)).toEqual([keyB]);
  });

  it("keeps optimistic foreground across unrelated snapshots and allows a newer background write", () => {
    const acknowledged = new WeakSet<OptimisticAttentionEntry>();
    const settledFg: OptimisticAttentionEntry = {
      environmentId: envId,
      threadId: threadA,
      state: "foreground",
      confirmedUpdatedAt: "2026-12-09T15:00:02.000Z",
      settled: true,
    };
    const optimisticMap = new Map([[keyA, settledFg]]);

    // Unrelated snapshot still carries the older A background entry -> A stays foreground
    const snapOldA = snapshotOf([
      { threadId: threadA, updatedAt: "2026-12-09T15:00:01.000Z" },
      { threadId: threadB, updatedAt: "2026-12-09T15:00:01.500Z" },
    ]);
    expect(keysFrom(snapOldA, optimisticMap, acknowledged)).toEqual([keyB]);

    // Snapshot acknowledging foreground (A removed) -> marks acknowledged
    const snapAck = snapshotOf([{ threadId: threadB, updatedAt: "2026-12-09T15:00:01.500Z" }]);
    expect(keysFrom(snapAck, optimisticMap, acknowledged)).toEqual([keyB]);

    // Later agent backgrounds A again -> A shows in Background
    const snapReBg = snapshotOf([
      { threadId: threadB, updatedAt: "2026-12-09T15:00:01.500Z" },
      { threadId: threadA, updatedAt: "2026-12-09T15:00:03.000Z" },
    ]);
    expect(keysFrom(snapReBg, optimisticMap, acknowledged)).toEqual([keyA, keyB]);
  });
});
