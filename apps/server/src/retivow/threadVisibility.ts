import type {
  OrchestrationV2AppThread,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import type { ServerSettings } from "@t3tools/contracts/settings";
import type { ThreadPullRequestLink } from "@t3tools/contracts/threadPullRequest";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import * as DateTime from "effect/DateTime";

import {
  threadPullRequestKeysEqual,
  threadPullRequestsOf,
  visibleThreadPullRequests,
} from "../sourceControl/threadPullRequests.ts";

const INDEFINITE_SNOOZE_UNTIL_MS = Date.parse("9999-12-31T23:59:59Z");

export interface ThreadVisibilityAppContextEntry {
  readonly key: "thread_visibility";
  readonly text: string;
  readonly updatedAt?: string;
}

type SnoozeStateSubject = {
  readonly snoozedUntil?: OrchestrationV2AppThread["snoozedUntil"] | undefined;
  readonly snoozedAt?: OrchestrationV2AppThread["snoozedAt"] | undefined;
  readonly latestRunCompletedAt?: OrchestrationV2ThreadShell["latestRunCompletedAt"] | undefined;
  readonly status?: OrchestrationV2ThreadShell["status"] | undefined;
  readonly pendingRuntimeRequest?: OrchestrationV2ThreadShell["pendingRuntimeRequest"] | undefined;
  readonly pendingGuestMessageCount?:
    | OrchestrationV2ThreadShell["pendingGuestMessageCount"]
    | undefined;
};

type ThreadVisibilitySubject = SnoozeStateSubject & {
  readonly projectId: OrchestrationV2AppThread["projectId"];
  readonly createdAt?: OrchestrationV2AppThread["createdAt"] | undefined;
  readonly latestUserAuthoredMessageAt?:
    | OrchestrationV2ThreadShell["latestUserAuthoredMessageAt"]
    | undefined;
  readonly archivedAt?: OrchestrationV2AppThread["archivedAt"] | undefined;
  readonly pinnedAt?: OrchestrationV2AppThread["pinnedAt"] | undefined;
  readonly settledOverride?: OrchestrationV2AppThread["settledOverride"] | undefined;
  readonly settledAt?: OrchestrationV2AppThread["settledAt"] | undefined;
  readonly autoSettleDisabledAt?: OrchestrationV2AppThread["autoSettleDisabledAt"] | undefined;
  readonly pullRequests?: OrchestrationV2AppThread["pullRequests"] | undefined;
  readonly lineage: OrchestrationV2AppThread["lineage"];
};

function toMillis(value: DateTime.Utc | string | null | undefined): number | null {
  if (value == null) return null;
  if (typeof value === "string") {
    const ms = Date.parse(value);
    return Number.isNaN(ms) ? null : ms;
  }
  return DateTime.toEpochMillis(value);
}

/**
 * Matches ThreadSettlementService.isSnoozed and client effectiveSnoozed:
 * returns the active snooze ISO timestamp only while the thread is still effectively snoozed.
 */
export function effectiveSnoozeUntilIso(thread: SnoozeStateSubject, nowMs: number): string | null {
  if (thread.snoozedUntil == null) return null;
  const untilMs = DateTime.toEpochMillis(thread.snoozedUntil);
  if (untilMs <= nowMs) return null;
  if ((thread.pendingGuestMessageCount ?? 0) > 0) return null;
  const snoozedAtMs = toMillis(thread.snoozedAt);
  const request = thread.pendingRuntimeRequest ?? null;
  if (
    request !== null &&
    (request.kind !== "user_input" ||
      snoozedAtMs === null ||
      DateTime.toEpochMillis(request.createdAt) > snoozedAtMs)
  ) {
    return null;
  }
  const completedAtMs = toMillis(thread.latestRunCompletedAt);
  const wokeOnError =
    thread.status === "failed" &&
    (snoozedAtMs === null || (completedAtMs !== null && completedAtMs > snoozedAtMs));
  if (wokeOnError) return null;
  return DateTime.formatIso(thread.snoozedUntil);
}

function isIndefiniteSnoozeIso(iso: string): boolean {
  return Date.parse(iso) >= INDEFINITE_SNOOZE_UNTIL_MS;
}

/**
 * Returns an `appContext` notice when a turn starts on a snoozed or settled thread,
 * so the agent knows its thread is hidden from Active. Returns `undefined` for active threads.
 * Includes the snooze/settle timestamp in the text so repeated snooze cycles are not deduplicated.
 */
export function retivowThreadVisibilityContext(
  thread: SnoozeStateSubject &
    Pick<ThreadVisibilitySubject, "archivedAt" | "settledOverride" | "settledAt" | "lineage">,
  nowMs: number,
): ThreadVisibilityAppContextEntry | undefined {
  if (thread.archivedAt != null || thread.lineage.relationshipToParent === "subagent") {
    return undefined;
  }
  const snoozedUntil = effectiveSnoozeUntilIso(thread, nowMs);
  if (snoozedUntil !== null) {
    const updatedAt = thread.snoozedAt != null ? DateTime.formatIso(thread.snoozedAt) : undefined;
    const sinceSuffix = updatedAt === undefined ? "" : ` since ${updatedAt}`;
    const text = isIndefiniteSnoozeIso(snoozedUntil)
      ? `This thread is currently snoozed indefinitely${sinceSuffix} (hidden from Active). Finishing this turn will not wake it. Call t3_thread_organize with action "unsnooze" if the user needs to see your reply.`
      : `This thread is currently snoozed until ${snoozedUntil}${sinceSuffix} (hidden from Active). Finishing this turn will not wake it early. Call t3_thread_organize with action "unsnooze" if the user needs to see your reply now.`;
    return {
      key: "thread_visibility",
      text,
      ...(updatedAt === undefined ? {} : { updatedAt }),
    };
  }
  if (thread.settledOverride === "settled") {
    const updatedAt = thread.settledAt != null ? DateTime.formatIso(thread.settledAt) : undefined;
    const sinceSuffix = updatedAt === undefined ? "" : ` since ${updatedAt}`;
    return {
      key: "thread_visibility",
      text: `This thread is currently settled${sinceSuffix} (hidden from Active). Call t3_thread_organize with action "unsettle" if the user needs to see your reply.`,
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
  return visibleThreadPullRequests(links).some((link) => {
    if (link.snapshot?.state !== "open") return false;
    return !threadPullRequestKeysEqual(link, mergedPullRequest);
  });
}

function isMergeOlderThanResumingMessage(
  thread: Pick<ThreadVisibilitySubject, "createdAt" | "latestUserAuthoredMessageAt">,
  mergedAt: string | null | undefined,
): boolean {
  const mergedAtMs = toMillis(mergedAt);
  if (mergedAtMs === null) return false;
  const createdAtMs = toMillis(thread.createdAt);
  const resumingAtMs = toMillis(thread.latestUserAuthoredMessageAt);
  const anchorMs =
    createdAtMs !== null && resumingAtMs !== null
      ? Math.max(createdAtMs, resumingAtMs)
      : (resumingAtMs ?? createdAtMs);
  if (anchorMs === null) return false;
  return mergedAtMs < anchorMs;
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
  readonly mergedAt?: string | null | undefined;
  /** PR watch merge wakes dispatch a message that clears prior `settledOverride` before the turn runs. */
  readonly watchWakeClearsSettledOverride?: boolean | undefined;
}): string | undefined {
  const { thread, settings, nowMs, mergedPullRequest } = input;
  if (thread.archivedAt != null || thread.lineage.relationshipToParent === "subagent") {
    return undefined;
  }
  const effectiveAutoSettleOnMerge = resolveProjectSettings(settings, thread.projectId).settings
    .sidebarAutoSettleOnMerge;
  const snoozedUntil = effectiveSnoozeUntilIso(thread, nowMs);
  const otherOpenPr = hasOtherOpenLinkedPullRequest(
    threadPullRequestsOf(thread),
    mergedPullRequest,
  );
  const mergeSupersededByUserMessage = isMergeOlderThanResumingMessage(thread, input.mergedAt);
  const effectiveSettledOverride =
    input.watchWakeClearsSettledOverride === true ? null : (thread.settledOverride ?? null);
  const willAutoSettle =
    effectiveAutoSettleOnMerge &&
    thread.pinnedAt == null &&
    thread.autoSettleDisabledAt == null &&
    effectiveSettledOverride === null &&
    !otherOpenPr &&
    !mergeSupersededByUserMessage;

  if (willAutoSettle) {
    return snoozedUntil !== null
      ? 'Auto-settle on merge is enabled for this thread, so it will be automatically settled (hidden from Active) once your turn ends. Call t3_thread_organize with action "unsettle" and "unsnooze" if the user needs to see your reply.'
      : 'Auto-settle on merge is enabled for this thread, so it will be automatically settled (hidden from Active) once your turn ends. Call t3_thread_organize with action "unsettle" if the user needs to see your reply.';
  }

  const reason = !effectiveAutoSettleOnMerge
    ? "Auto-settle on merge is disabled for this thread"
    : otherOpenPr
      ? "Another linked pull request is still open, so auto-settle will not hide this thread yet"
      : mergeSupersededByUserMessage
        ? "Newer user messages arrived after this pull request merged, so auto-settle will not hide this thread"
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
