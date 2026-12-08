import { useAtomValue } from "@effect/atom-react";
import { connectLinkedEnvironment } from "@t3tools/client-runtime/linked-thread";
import type { EnvironmentId } from "@t3tools/contracts";
import { useEffect, useRef } from "react";

import { connectPairing, reachesEnvironment } from "../connection/onboarding";
import { useEnvironments } from "../state/environments";
import { peerLinkEnvironment, usePeerLinkHosts } from "../state/peerLinks";
import { useEnvironmentQuery } from "../state/query";
import { useAtomCommand } from "../state/use-atom-command";

const ATTEMPTED_STORAGE_KEY = "retivow:auto-paired-links:v1";

function readAttempted(): Set<string> {
  try {
    const raw = window.localStorage.getItem(ATTEMPTED_STORAGE_KEY);
    if (!raw) return new Set();
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed) ? new Set(parsed.filter((v): v is string => typeof v === "string")) : new Set();
  } catch {
    return new Set();
  }
}

function writeAttempted(ids: ReadonlySet<string>): void {
  try {
    window.localStorage.setItem(ATTEMPTED_STORAGE_KEY, JSON.stringify([...ids]));
  } catch {
    // Ignore storage quota or private-browsing errors.
  }
}

/**
 * Automatically pairs reachable full-access linked environments from the primary connected host
 * into this browser once per linked machine, so a freshly paired web client immediately sees all
 * linked machines without manual pairing codes.
 */
export function useAutoPairLinkedEnvironments(): void {
  const { environments } = useEnvironments();
  const peerHosts = usePeerLinkHosts();
  const primaryHost = peerHosts[0] ?? null;
  const hostId = primaryHost?.environmentId ?? null;
  const mayPair = useAtomValue(
    peerLinkEnvironment.pairClient.permissionAtom(hostId ?? ("" as EnvironmentId)),
  );
  const linksQuery = useEnvironmentQuery(
    hostId !== null && mayPair ? peerLinkEnvironment.list({ environmentId: hostId, input: {} }) : null,
  );
  const quiet = { reportFailure: false, reportDefect: false } as const;
  const requestPairing = useAtomCommand(peerLinkEnvironment.pairClient, quiet);
  const reaches = useAtomCommand(reachesEnvironment, quiet);
  const pair = useAtomCommand(connectPairing, quiet);

  const inFlightRef = useRef<Set<string>>(new Set());
  const latestCommandsRef = useRef({ requestPairing, reaches, pair });
  latestCommandsRef.current = { requestPairing, reaches, pair };

  const links = linksQuery.data?.links;
  const connectedIdsKey = environments.map((env) => env.environmentId).sort().join(",");

  useEffect(() => {
    if (hostId === null || !mayPair || !links || links.length === 0) return;
    const knownIds = new Set(connectedIdsKey.split(",").filter(Boolean));
    const attempted = readAttempted();
    const pending = links.filter(
      (link) =>
        link.access === "full-access" &&
        link.status === "reachable" &&
        !knownIds.has(link.environmentId) &&
        !attempted.has(link.environmentId) &&
        !inFlightRef.current.has(link.environmentId),
    );
    if (pending.length === 0) return;

    let cancelled = false;
    void (async () => {
      for (const link of pending) {
        if (cancelled) break;
        inFlightRef.current.add(link.environmentId);
        attempted.add(link.environmentId);
        writeAttempted(attempted);
        try {
          await connectLinkedEnvironment({
            label: link.label,
            requestPairing: async () => {
              const result = await latestCommandsRef.current.requestPairing({
                environmentId: hostId,
                input: { environmentId: link.environmentId },
              });
              return result._tag === "Success" ? result.value : null;
            },
            reaches: async (host) => {
              const result = await latestCommandsRef.current.reaches({
                host,
                environmentId: link.environmentId,
              });
              return result._tag === "Success" && result.value;
            },
            pair: async ({ host, pairingCode }) => {
              const result = await latestCommandsRef.current.pair({
                host,
                pairingCode,
                expectedEnvironmentId: link.environmentId,
              });
              return result._tag === "Success";
            },
          });
        } catch {
          // Best-effort auto-pairing; manual "+ Add environment" remains available.
        } finally {
          inFlightRef.current.delete(link.environmentId);
        }
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [hostId, mayPair, links, connectedIdsKey]);
}
