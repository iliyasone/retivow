import { ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { DEFAULT_SERVER_SETTINGS, type ServerSettings } from "@t3tools/contracts/settings";
import type { ThreadPullRequestLink } from "@t3tools/contracts/threadPullRequest";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";

import {
  effectiveSnoozeUntilIso,
  retivowPostMergeVisibilityNext,
  retivowThreadVisibilityContext,
} from "./threadVisibility.ts";

const NOW_ISO = "2026-12-10T12:00:00.000Z";
const NOW_MS = Date.parse(NOW_ISO);
const PROJECT_ID = ProjectId.make("project-1");
const THREAD_ID = ThreadId.make("thread-1");
const MERGED_PR = { host: "github.com", repository: "acme/app", number: 42 };

function makeThread(
  overrides: Partial<
    Pick<
      OrchestrationV2AppThread,
      | "projectId"
      | "createdAt"
      | "archivedAt"
      | "pinnedAt"
      | "settledOverride"
      | "settledAt"
      | "snoozedUntil"
      | "snoozedAt"
      | "autoSettleDisabledAt"
      | "pullRequests"
      | "lineage"
    > &
      Pick<
        OrchestrationV2ThreadShell,
        | "latestUserAuthoredMessageAt"
        | "latestRunCompletedAt"
        | "status"
        | "pendingRuntimeRequest"
        | "pendingGuestMessageCount"
      >
  > = {},
) {
  return {
    projectId: PROJECT_ID,
    createdAt: DateTime.makeUnsafe("2026-12-10T10:00:00.000Z"),
    latestUserAuthoredMessageAt: null,
    latestRunCompletedAt: null,
    status: "idle" as const,
    pendingRuntimeRequest: null,
    pendingGuestMessageCount: 0,
    archivedAt: null,
    pinnedAt: null,
    settledOverride: null,
    settledAt: null,
    snoozedUntil: null,
    snoozedAt: null,
    autoSettleDisabledAt: null,
    pullRequests: undefined,
    lineage: {
      rootThreadId: THREAD_ID,
      parentThreadId: null,
      relationshipToParent: null,
    },
    ...overrides,
  };
}

function makeSettings(overrides: Partial<ServerSettings> = {}): ServerSettings {
  return {
    ...DEFAULT_SERVER_SETTINGS,
    ...overrides,
  };
}

function makePrLink(
  number: number,
  state: "open" | "merged",
  source: ThreadPullRequestLink["source"] = "manual",
): ThreadPullRequestLink {
  return {
    host: "github.com",
    repository: "acme/app",
    number,
    url: `https://github.com/acme/app/pull/${number}`,
    source,
    linkedAt: NOW_ISO,
    snapshot: {
      state,
      title: `PR #${number}`,
      headBranch: `feat-${number}`,
      baseBranch: "main",
      isDraft: false,
      updatedAt: NOW_ISO,
    },
  } as unknown as ThreadPullRequestLink;
}

describe("effectiveSnoozeUntilIso", () => {
  it("treats guest-woke, error-woke, and approval-woke threads as not effectively snoozed", () => {
    const snoozed = {
      snoozedUntil: DateTime.makeUnsafe("9999-12-31T23:59:59.000Z"),
      snoozedAt: DateTime.makeUnsafe("2026-12-10T11:00:00.000Z"),
    };
    expect(effectiveSnoozeUntilIso(makeThread(snoozed), NOW_MS)).toBe("9999-12-31T23:59:59.000Z");
    expect(
      effectiveSnoozeUntilIso(makeThread({ ...snoozed, pendingGuestMessageCount: 1 }), NOW_MS),
    ).toBeNull();
    expect(
      effectiveSnoozeUntilIso(
        makeThread({
          ...snoozed,
          status: "failed",
          latestRunCompletedAt: DateTime.makeUnsafe("2026-12-10T11:30:00.000Z"),
        }),
        NOW_MS,
      ),
    ).toBeNull();
  });
});

describe("retivowThreadVisibilityContext", () => {
  it("returns undefined for active threads and subagents", () => {
    expect(retivowThreadVisibilityContext(makeThread(), NOW_MS)).toBeUndefined();
    expect(
      retivowThreadVisibilityContext(
        makeThread({
          snoozedUntil: DateTime.makeUnsafe("2026-12-10T11:00:00.000Z"),
        }),
        NOW_MS,
      ),
    ).toBeUndefined();
    expect(
      retivowThreadVisibilityContext(
        makeThread({
          snoozedUntil: DateTime.makeUnsafe("9999-12-31T23:59:59.000Z"),
          lineage: {
            rootThreadId: THREAD_ID,
            parentThreadId: THREAD_ID,
            relationshipToParent: "subagent",
          },
        }),
        NOW_MS,
      ),
    ).toBeUndefined();
  });

  it("reports distinct text for repeated indefinite snoozes and timed snooze", () => {
    const first = retivowThreadVisibilityContext(
      makeThread({
        snoozedUntil: DateTime.makeUnsafe("9999-12-31T23:59:59.000Z"),
        snoozedAt: DateTime.makeUnsafe("2026-12-10T11:00:00.000Z"),
      }),
      NOW_MS,
    );
    const second = retivowThreadVisibilityContext(
      makeThread({
        snoozedUntil: DateTime.makeUnsafe("9999-12-31T23:59:59.000Z"),
        snoozedAt: DateTime.makeUnsafe(NOW_ISO),
      }),
      NOW_MS,
    );
    expect(first?.text).toContain("snoozed indefinitely");
    expect(first?.text).toContain("unsnooze");
    expect(second?.text).not.toBe(first?.text);

    const timed = retivowThreadVisibilityContext(
      makeThread({
        snoozedUntil: DateTime.makeUnsafe("2026-12-10T18:00:00.000Z"),
      }),
      NOW_MS,
    );
    expect(timed?.text).toContain("snoozed until 2026-12-10T18:00:00.000Z");
  });

  it("reports settled threads", () => {
    const settled = retivowThreadVisibilityContext(
      makeThread({
        settledOverride: "settled",
        settledAt: DateTime.makeUnsafe(NOW_ISO),
      }),
      NOW_MS,
    );
    expect(settled).toEqual({
      key: "thread_visibility",
      updatedAt: NOW_ISO,
      text: expect.stringContaining("currently settled"),
    });
    expect(settled?.text).toContain("unsettle");
  });
});

describe("retivowPostMergeVisibilityNext", () => {
  it("reports automatic settlement when auto-settle on merge is enabled", () => {
    const text = retivowPostMergeVisibilityNext({
      thread: makeThread(),
      settings: makeSettings({ sidebarAutoSettleOnMerge: true }),
      nowMs: NOW_MS,
      mergedPullRequest: MERGED_PR,
    });
    expect(text).toContain("Auto-settle on merge is enabled");
    expect(text).toContain("automatically settled");
    expect(text).toContain("unsettle");
  });

  it("reports Active visibility when auto-settle on merge is disabled", () => {
    const text = retivowPostMergeVisibilityNext({
      thread: makeThread(),
      settings: makeSettings({ sidebarAutoSettleOnMerge: false }),
      nowMs: NOW_MS,
      mergedPullRequest: MERGED_PR,
    });
    expect(text).toContain("Auto-settle on merge is disabled");
    expect(text).toContain("appear in Active");
    expect(text).toContain("settle");
  });

  it("respects per-project auto-settle override", () => {
    const text = retivowPostMergeVisibilityNext({
      thread: makeThread(),
      settings: makeSettings({
        sidebarAutoSettleOnMerge: true,
        projectSettingsOverrides: {
          [PROJECT_ID]: { sidebarAutoSettleOnMerge: false },
        },
      }),
      nowMs: NOW_MS,
      mergedPullRequest: MERGED_PR,
    });
    expect(text).toContain("Auto-settle on merge is disabled");
    expect(text).toContain("appear in Active");
  });

  it("reports snoozed state when auto-settle is disabled on a snoozed thread", () => {
    const text = retivowPostMergeVisibilityNext({
      thread: makeThread({
        snoozedUntil: DateTime.makeUnsafe("9999-12-31T23:59:59.000Z"),
      }),
      settings: makeSettings({ sidebarAutoSettleOnMerge: false }),
      nowMs: NOW_MS,
      mergedPullRequest: MERGED_PR,
    });
    expect(text).toContain("Auto-settle on merge is disabled");
    expect(text).toContain("snoozed indefinitely");
    expect(text).toContain("unsnooze");
  });

  it("ignores stack-dismissed tombstones but blocks on other visible open PRs", () => {
    const withDismissed = retivowPostMergeVisibilityNext({
      thread: makeThread({
        pullRequests: [makePrLink(42, "open"), makePrLink(43, "open", "stack-dismissed")],
      }),
      settings: makeSettings({ sidebarAutoSettleOnMerge: true }),
      nowMs: NOW_MS,
      mergedPullRequest: MERGED_PR,
    });
    expect(withDismissed).toContain("automatically settled");

    const withOpen = retivowPostMergeVisibilityNext({
      thread: makeThread({
        pullRequests: [makePrLink(42, "open"), makePrLink(43, "open", "manual")],
      }),
      settings: makeSettings({ sidebarAutoSettleOnMerge: true }),
      nowMs: NOW_MS,
      mergedPullRequest: MERGED_PR,
    });
    expect(withOpen).toContain("Another linked pull request is still open");
    expect(withOpen).toContain("appear in Active");
  });

  it("accounts for watch wakes clearing settledOverride and user messages newer than mergedAt", () => {
    const watchWake = retivowPostMergeVisibilityNext({
      thread: makeThread({ settledOverride: "active" }),
      settings: makeSettings({ sidebarAutoSettleOnMerge: true }),
      nowMs: NOW_MS,
      mergedPullRequest: MERGED_PR,
      watchWakeClearsSettledOverride: true,
    });
    expect(watchWake).toContain("automatically settled");

    const superseded = retivowPostMergeVisibilityNext({
      thread: makeThread({
        latestUserAuthoredMessageAt: DateTime.makeUnsafe("2026-12-10T11:57:00.000Z"),
      }),
      settings: makeSettings({ sidebarAutoSettleOnMerge: true }),
      nowMs: NOW_MS,
      mergedPullRequest: MERGED_PR,
      mergedAt: "2026-12-10T11:55:00.000Z",
    });
    expect(superseded).toContain("Newer user messages arrived");
    expect(superseded).toContain("appear in Active");
  });
});
