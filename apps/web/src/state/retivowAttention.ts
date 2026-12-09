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
  WS_METHODS,
} from "@t3tools/contracts";
import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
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

interface OptimisticAttentionEntry {
  readonly environmentId: EnvironmentId;
  readonly state: RetivowThreadAttentionState;
  readonly baselineSnapshot: RetivowThreadAttentionSnapshot | null;
  readonly settled: boolean;
}

const optimisticAttentionAtom = Atom.make<ReadonlyMap<string, OptimisticAttentionEntry>>(new Map());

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
    const baselineSnapshot = readLiveSnapshot(registry, environmentId);
    const next = new Map<string, OptimisticAttentionEntry>();
    for (const [existingKey, existing] of registry.get(optimisticAttentionAtom)) {
      if (
        existing.settled &&
        readLiveSnapshot(registry, existing.environmentId) !== existing.baselineSnapshot
      ) {
        continue;
      }
      next.set(existingKey, existing);
    }
    next.set(key, {
      environmentId,
      state: input.state,
      baselineSnapshot,
      settled: false,
    });
    registry.set(optimisticAttentionAtom, next);
    return baselineSnapshot;
  },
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

    const optimistic = get(optimisticAttentionAtom);
    for (const [key, entry] of optimistic) {
      if (
        entry.settled &&
        (liveSnapshots.get(entry.environmentId) ?? null) !== entry.baselineSnapshot
      ) {
        continue;
      }
      if (entry.state === "background") keys.add(key);
      else keys.delete(key);
    }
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
  const key = scopedThreadKey(threadRef);
  const result = await runAtomCommand(appAtomRegistry, retivowAttentionSetCommand, {
    environmentId: threadRef.environmentId,
    input: {
      threadId: threadRef.threadId,
      state,
      ...(reason === undefined ? {} : { reason }),
    },
  });
  const current = appAtomRegistry.get(optimisticAttentionAtom);
  const entry = current.get(key);
  if (entry !== undefined && entry.state === state && !entry.settled) {
    const next = new Map(current);
    const liveSnapshot = readLiveSnapshot(appAtomRegistry, threadRef.environmentId);
    if (result._tag === "Success" && liveSnapshot === entry.baselineSnapshot) {
      next.set(key, { ...entry, settled: true });
    } else {
      next.delete(key);
    }
    appAtomRegistry.set(optimisticAttentionAtom, next);
  }
  return result;
}
