import { useAtomValue } from "@effect/atom-react";
import {
  createEnvironmentRpcCommand,
  createEnvironmentRpcSubscriptionAtomFamily,
  runAtomCommand,
} from "@t3tools/client-runtime/state/runtime";
import {
  type EnvironmentId,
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

const retivowAttentionSetCommand = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "retivow:attention:set",
  tag: WS_METHODS.retivowAttentionSet,
  onStart: ({ environmentId, input }, registry) => {
    const key = scopedThreadKey(scopeThreadRef(environmentId, input.threadId));
    const next = new Map(registry.get(optimisticAttentionAtom));
    next.set(key, input.state);
    registry.set(optimisticAttentionAtom, next);
  },
});

const optimisticAttentionAtom = Atom.make<ReadonlyMap<string, RetivowThreadAttentionState>>(
  new Map(),
);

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
    const liveEnvironments = new Set<EnvironmentId>();
    for (const environmentId of connectedIds) {
      const result = get(retivowAttentionSubscription({ environmentId, input: {} }));
      const snapshot = AsyncResult.getOrElse(result, () => null);
      if (snapshot === null) continue;
      liveEnvironments.add(environmentId);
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
      if (liveEnvironments.has(environmentId)) continue;
      const cached = lastBackgroundKeysByEnvironment.get(environmentId);
      if (cached === undefined) continue;
      for (const threadKey of cached) {
        keys.add(threadKey);
      }
    }

    const optimistic = get(optimisticAttentionAtom);
    for (const [key, state] of optimistic) {
      if (state === "background") keys.add(key);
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
  try {
    return await runAtomCommand(appAtomRegistry, retivowAttentionSetCommand, {
      environmentId: threadRef.environmentId,
      input: {
        threadId: threadRef.threadId,
        state,
        ...(reason === undefined ? {} : { reason }),
      },
    });
  } finally {
    const current = appAtomRegistry.get(optimisticAttentionAtom);
    if (current.get(key) === state) {
      const cleaned = new Map(current);
      cleaned.delete(key);
      appAtomRegistry.set(optimisticAttentionAtom, cleaned);
    }
  }
}
