/**
 * Which threads are retivow's hidden orchestrator, and the pure rules the wire paths use to keep it
 * off clients while it is hidden. Kept free of service imports: MCP tool listing reads it too.
 */
import type {
  OrchestrationV2ShellStreamItem,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";

/** Orchestrator thread id → whether it is surfaced. */
export type OrchestratorVisibility = ReadonlyMap<string, boolean>;

type VisibilityShell = Pick<OrchestrationV2ThreadShell, "id" | "settledOverride">;

/** A surfaced orchestrator the user settles is hidden at once, before the reactor records it. */
export function isHiddenOrchestratorShell(
  shell: VisibilityShell,
  visibility: OrchestratorVisibility,
): boolean {
  const visible = visibility.get(shell.id);
  return visible !== undefined && (!visible || shell.settledOverride === "settled");
}

export function withoutHiddenOrchestrator<T extends VisibilityShell>(
  threads: ReadonlyArray<T>,
  visibility: OrchestratorVisibility,
): ReadonlyArray<T> {
  if (visibility.size === 0) return threads;
  const kept = threads.filter((thread) => !isHiddenOrchestratorShell(thread, visibility));
  return kept.length === threads.length ? threads : kept;
}

/** A shell delta for a hidden orchestrator goes out as its removal, so clients drop the row. */
export function hideOrchestratorShellItem<I extends OrchestrationV2ShellStreamItem>(
  item: I,
  visibility: OrchestratorVisibility,
): I | Extract<OrchestrationV2ShellStreamItem, { readonly kind: "thread.removed" }> {
  if (item.kind !== "thread.updated" || !isHiddenOrchestratorShell(item.thread, visibility))
    return item;
  return {
    kind: "thread.removed",
    sequence: item.sequence,
    location: item.location,
    threadId: item.thread.id,
  };
}

// `McpSchema.EnabledWhen` runs synchronously, so the orchestrator tools read this server's map here.
let current: OrchestratorVisibility = new Map();

export function setCurrentOrchestratorVisibility(visibility: OrchestratorVisibility): void {
  current = visibility;
}

export const isOrchestratorThreadId = (threadId: string): boolean => current.has(threadId);
