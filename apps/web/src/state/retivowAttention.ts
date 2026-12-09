import { useAtomValue } from "@effect/atom-react";
import {
  createEnvironmentRpcCommand,
  createEnvironmentRpcSubscriptionAtomFamily,
  runAtomCommand,
} from "@t3tools/client-runtime/state/runtime";
import {
  type EnvironmentId,
  type RetivowThreadAttentionSnapshot,
  type RetivowThreadAttentionState,
  type ScopedThreadRef,
  type ThreadId,
  WS_METHODS,
} from "@t3tools/contracts";
import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import { AsyncResult, Atom } from "effect/reactivity";

import { connectionAtomRuntime } from "../connection/runtime";
import { appAtomRegistry } from "../rpc/atomRegistry";

const retivowAttentionSubscription = createEnvironmentRpcSubscriptionAtomFamily(
  connectionAtomRuntime,
  {
    label: "retivow:attention:subscribe",
    tag: WS_METHODS.retivowAttentionSubscribe,
    idleTtlMs: 30_000,
  },
);

export interface OptimisticAttentionEntry {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly state: RetivowThreadAttentionState;
  readonly confirmedUpdatedAt: string | null;
  readonly settled: boolean;
}

const optimisticAttentionAtom = Atom.make<ReadonlyMap<string, OptimisticAttentionEntry>>(new Map());
const acknowledgedOptimisticEntries = new WeakSet<OptimisticAttentionEntry>();

export function snapshotAcknowledgesOptimisticEntry(
  snapshot: RetivowThreadAttentionSnapshot | null,
  entry: Pick<OptimisticAttentionEntry, "threadId" | "state" | "confirmedUpdatedAt">,
): boolean {
  if (snapshot === null) return false;
  const match = snapshot.entries.find(
    (item) => item.threadId === entry.threadId && item.state === "background",
  );
  if (entry.state === "background") {
    return match !== undefined;
  }
  if (match === undefined) return true;
  return (
    entry.confirmedUpdatedAt !== null &&
    Date.parse(match.updatedAt) > Date.parse(entry.confirmedUpdatedAt)
  );
}

export function applyOptimisticAttention(
  keys: Set<string>,
  liveSnapshots: ReadonlyMap<EnvironmentId, RetivowThreadAttentionSnapshot>,
  optimistic: ReadonlyMap<string, OptimisticAttentionEntry>,
  acknowledged: WeakSet<OptimisticAttentionEntry> = acknowledgedOptimisticEntries,
): void {
  for (const [key, entry] of optimistic) {
    if (entry.settled) {
      if (acknowledged.has(entry)) continue;
      if (
        snapshotAcknowledgesOptimisticEntry(liveSnapshots.get(entry.environmentId) ?? null, entry)
      ) {
        acknowledged.add(entry);
        continue;
      }
    }
    if (entry.state === "background") keys.add(key);
    else keys.delete(key);
  }
}

const readLiveSnapshot = (
  registry: typeof appAtomRegistry,
  environmentId: EnvironmentId,
): RetivowThreadAttentionSnapshot | null =>
  AsyncResult.getOrElse(
    registry.get(retivowAttentionSubscription({ environmentId, input: {} })),
    () => null,
  );

const retivowAttentionSetCommand = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "retivow:attention:set",
  tag: WS_METHODS.retivowAttentionSet,
  onStart: ({ environmentId, input }, registry) => {
    const key = scopedThreadKey(scopeThreadRef(environmentId, input.threadId));
    const next = new Map<string, OptimisticAttentionEntry>();
    for (const [existingKey, existing] of registry.get(optimisticAttentionAtom)) {
      if (existing.settled && acknowledgedOptimisticEntries.has(existing)) {
        continue;
      }
      next.set(existingKey, existing);
    }
    const started: OptimisticAttentionEntry = {
      environmentId,
      threadId: input.threadId,
      state: input.state,
      confirmedUpdatedAt: null,
      settled: false,
    };
    next.set(key, started);
    registry.set(optimisticAttentionAtom, next);
    return started;
  },
  onSuccess: ({ environmentId, input }, registry, result, started) =>
    Effect.sync(() => {
      const key = scopedThreadKey(scopeThreadRef(environmentId, input.threadId));
      const current = registry.get(optimisticAttentionAtom);
      if (started === undefined || current.get(key) !== started) return;
      const settledEntry: OptimisticAttentionEntry = {
        ...started,
        confirmedUpdatedAt: result.updatedAt,
        settled: true,
      };
      const next = new Map(current);
      if (
        snapshotAcknowledgesOptimisticEntry(readLiveSnapshot(registry, environmentId), settledEntry)
      ) {
        next.delete(key);
      } else {
        next.set(key, settledEntry);
      }
      registry.set(optimisticAttentionAtom, next);
    }),
  onSettled: ({ environmentId, input }, registry, exit) =>
    Effect.sync(() => {
      if (!Exit.isFailure(exit)) return;
      const key = scopedThreadKey(scopeThreadRef(environmentId, input.threadId));
      const current = registry.get(optimisticAttentionAtom);
      const entry = current.get(key);
      if (entry !== undefined && !entry.settled && entry.state === input.state) {
        const next = new Map(current);
        next.delete(key);
        registry.set(optimisticAttentionAtom, next);
      }
    }),
});

// Keeps last known background thread keys per environment across brief reconnects.
const lastBackgroundKeysByEnvironment = new Map<EnvironmentId, readonly string[]>();

const backgroundThreadKeysAtom = Atom.family((environmentIdsPairKey: string) =>
  Atom.make((get) => {
    const [connectedRaw = "", retainedRaw = ""] = environmentIdsPairKey.split("\x01");
    const connectedIds =
      connectedRaw.length === 0
        ? ([] as EnvironmentId[])
        : (connectedRaw.split("\0") as EnvironmentId[]);
    const retainedIds =
      retainedRaw.length === 0
        ? ([] as EnvironmentId[])
        : (retainedRaw.split("\0") as EnvironmentId[]);
    const retainedSet = new Set<EnvironmentId>(retainedIds);
    for (const cachedEnvId of lastBackgroundKeysByEnvironment.keys()) {
      if (!retainedSet.has(cachedEnvId)) {
        lastBackgroundKeysByEnvironment.delete(cachedEnvId);
      }
    }

    const keys = new Set<string>();
    const liveSnapshots = new Map<EnvironmentId, RetivowThreadAttentionSnapshot>();
    for (const environmentId of connectedIds) {
      const result = get(retivowAttentionSubscription({ environmentId, input: {} }));
      const snapshot = AsyncResult.getOrElse(result, () => null);
      if (snapshot === null) continue;
      liveSnapshots.set(environmentId, snapshot);
      const envKeys: string[] = [];
      for (const entry of snapshot.entries) {
        if (entry.state === "background") {
          const threadKey = scopedThreadKey(scopeThreadRef(environmentId, entry.threadId));
          envKeys.push(threadKey);
          keys.add(threadKey);
        }
      }
      lastBackgroundKeysByEnvironment.set(environmentId, envKeys);
    }

    for (const environmentId of retainedIds) {
      if (liveSnapshots.has(environmentId)) continue;
      const cached = lastBackgroundKeysByEnvironment.get(environmentId);
      if (cached === undefined) continue;
      for (const threadKey of cached) {
        keys.add(threadKey);
      }
    }

    applyOptimisticAttention(keys, liveSnapshots, get(optimisticAttentionAtom));
    return keys as ReadonlySet<string>;
  }),
);

export function useRetivowBackgroundThreadKeys(
  connectedEnvironmentIds: readonly EnvironmentId[],
  retainedEnvironmentIds: readonly EnvironmentId[] = connectedEnvironmentIds,
): ReadonlySet<string> {
  const key = `${connectedEnvironmentIds.join("\0")}\x01${retainedEnvironmentIds.join("\0")}`;
  return useAtomValue(backgroundThreadKeysAtom(key));
}

export function useCanSetRetivowThreadAttention(environmentId: EnvironmentId): boolean {
  return useAtomValue(retivowAttentionSetCommand.permissionAtom(environmentId));
}

export async function setRetivowThreadAttention(
  threadRef: ScopedThreadRef,
  state: RetivowThreadAttentionState,
  reason?: string,
) {
  return await runAtomCommand(appAtomRegistry, retivowAttentionSetCommand, {
    environmentId: threadRef.environmentId,
    input: {
      threadId: threadRef.threadId,
      state,
      ...(reason === undefined ? {} : { reason }),
    },
  });
}
