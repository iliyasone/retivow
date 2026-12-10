import {
  type OrchestrationV2AppThread,
  type ServerSettings,
  type ThreadPullRequestLink,
} from "@t3tools/contracts";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import * as DateTime from "effect/DateTime";

import {
  threadPullRequestKeysEqual,
  threadPullRequestsOf,
} from "../sourceControl/threadPullRequests.ts";

const INDEFINITE_SNOOZE_UNTIL_MS = Date.parse("9999-12-31T23:59:59Z");

export interface ThreadVisibilityAppContextEntry {
  readonly key: "thread_visibility";
  readonly text: string;
  readonly updatedAt?: string;
}

type ThreadVisibilitySubject = {
  readonly projectId: OrchestrationV2AppThread["projectId"];
  readonly archivedAt?: OrchestrationV2AppThread["archivedAt"] | undefined;
  readonly pinnedAt?: OrchestrationV2AppThread["pinnedAt"] | undefined;
  readonly settledOverride?: OrchestrationV2AppThread["settledOverride"] | undefined;
  readonly settledAt?: OrchestrationV2AppThread["settledAt"] | undefined;
  readonly snoozedUntil?: OrchestrationV2AppThread["snoozedUntil"] | undefined;
  readonly snoozedAt?: OrchestrationV2AppThread["snoozedAt"] | undefined;
  readonly autoSettleDisabledAt?: OrchestrationV2AppThread["autoSettleDisabledAt"] | undefined;
  readonly pullRequests?: OrchestrationV2AppThread["pullRequests"] | undefined;
  readonly lineage: OrchestrationV2AppThread["lineage"];
};

function snoozeUntilIso(
  thread: Pick<ThreadVisibilitySubject, "snoozedUntil">,
  nowMs: number,
): string | null {
  if (thread.snoozedUntil == null) return null;
  const untilMs = DateTime.toEpochMillis(thread.snoozedUntil);
  if (untilMs <= nowMs) return null;
  return DateTime.formatIso(thread.snoozedUntil);
}

function isIndefiniteSnoozeIso(iso: string): boolean {
  return Date.parse(iso) >= INDEFINITE_SNOOZE_UNTIL_MS;
}

/**
 * Returns an `appContext` notice when a turn starts on a snoozed or settled thread,
 * so the agent knows its thread is hidden from Active. Returns `undefined` for active threads.
 */
export function retivowThreadVisibilityContext(
  thread: Pick<
    ThreadVisibilitySubject,
    "archivedAt" | "settledOverride" | "settledAt" | "snoozedUntil" | "snoozedAt" | "lineage"
  >,
  nowMs: number,
): ThreadVisibilityAppContextEntry | undefined {
  if (thread.archivedAt != null || thread.lineage.relationshipToParent === "subagent") {
    return undefined;
  }
  const snoozedUntil = snoozeUntilIso(thread, nowMs);
  if (snoozedUntil !== null) {
    const updatedAt = thread.snoozedAt != null ? DateTime.formatIso(thread.snoozedAt) : undefined;
    const text = isIndefiniteSnoozeIso(snoozedUntil)
      ? 'This thread is currently snoozed indefinitely (hidden from Active). Finishing this turn will not wake it. Call t3_thread_organize with action "unsnooze" if the user needs to see your reply.'
      : `This thread is currently snoozed until ${snoozedUntil} (hidden from Active). Finishing this turn will not wake it early. Call t3_thread_organize with action "unsnooze" if the user needs to see your reply now.`;
    return {
      key: "thread_visibility",
      text,
      ...(updatedAt === undefined ? {} : { updatedAt }),
    };
  }
  if (thread.settledOverride === "settled") {
    const updatedAt = thread.settledAt != null ? DateTime.formatIso(thread.settledAt) : undefined;
    return {
      key: "thread_visibility",
      text: 'This thread is currently settled (hidden from Active). Call t3_thread_organize with action "unsettle" if the user needs to see your reply.',
      ...(updatedAt === undefined ? {} : { updatedAt }),
    };
  }
  return undefined;
}

function hasOtherOpenLinkedPullRequest(
  links: ReadonlyArray<ThreadPullRequestLink>,
  mergedPullRequest: {
    readonly host: string;
    readonly repository: string;
    readonly number: number;
  },
): boolean {
  return links.some((link) => {
    if (link.snapshot?.state !== "open") return false;
    return !threadPullRequestKeysEqual(link, mergedPullRequest);
  });
}

/**
 * Computes the post-merge visibility notice for both directions of auto-settle on merge:
 * whether the thread will automatically settle (hide from Active) or stay in Active / Snoozed.
 */
export function retivowPostMergeVisibilityNext(input: {
  readonly thread: ThreadVisibilitySubject;
  readonly settings: ServerSettings;
  readonly nowMs: number;
  readonly mergedPullRequest: {
    readonly host: string;
    readonly repository: string;
    readonly number: number;
  };
}): string | undefined {
  const { thread, settings, nowMs, mergedPullRequest } = input;
  if (thread.archivedAt != null || thread.lineage.relationshipToParent === "subagent") {
    return undefined;
  }
  const effectiveAutoSettleOnMerge = resolveProjectSettings(settings, thread.projectId).settings
    .sidebarAutoSettleOnMerge;
  const snoozedUntil = snoozeUntilIso(thread, nowMs);
  const otherOpenPr = hasOtherOpenLinkedPullRequest(
    threadPullRequestsOf(thread),
    mergedPullRequest,
  );
  const willAutoSettle =
    effectiveAutoSettleOnMerge &&
    thread.pinnedAt == null &&
    thread.autoSettleDisabledAt == null &&
    thread.settledOverride == null &&
    !otherOpenPr;

  if (willAutoSettle) {
    return snoozedUntil !== null
      ? 'Auto-settle on merge is enabled for this thread, so it will be automatically settled (hidden from Active) once your turn ends. Call t3_thread_organize with action "unsettle" and "unsnooze" if the user needs to see your reply.'
      : 'Auto-settle on merge is enabled for this thread, so it will be automatically settled (hidden from Active) once your turn ends. Call t3_thread_organize with action "unsettle" if the user needs to see your reply.';
  }

  const reason = !effectiveAutoSettleOnMerge
    ? "Auto-settle on merge is disabled for this thread"
    : otherOpenPr
      ? "Another linked pull request is still open, so auto-settle will not hide this thread yet"
      : thread.pinnedAt != null
        ? "This thread is pinned, so auto-settle will not hide it"
        : "Auto-settle is disabled for this thread";

  if (snoozedUntil !== null) {
    const snoozeDesc = isIndefiniteSnoozeIso(snoozedUntil)
      ? "snoozed indefinitely"
      : `snoozed until ${snoozedUntil}`;
    return `${reason}; it stays ${snoozeDesc} (hidden from Active). Call t3_thread_organize with action "unsnooze" to bring it to Active, or "settle" if no further action is needed from the user.`;
  }

  return `${reason}; it will appear in Active once your turn ends. Call t3_thread_organize with action "settle" if no further action is needed from the user.`;
}
