import {
  MessageId,
  OrchestratorMcpFailure,
  RetivowThreadAttentionState,
  ThreadId,
} from "@t3tools/contracts";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as HiddenOrchestrator from "../../../retivow/HiddenOrchestrator.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const shared = {
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
  ],
};

const attentionShared = {
  ...shared,
  dependencies: [...shared.dependencies, SecureRandom.SecureRandom],
  success: Schema.Struct({
    threadId: ThreadId,
    state: RetivowThreadAttentionState,
    title: Schema.String,
  }),
};

export const RetivowOrchestratorToolkit = Toolkit.make(
  Tool.make("retivow_background", {
    ...attentionShared,
    description:
      "Move this thread into the Background section (release the user's attention). Call on turn 1 with a short 2-word `title` when the task can run in the background, or anytime later when you do not need the user's attention.",
    parameters: Schema.Struct({
      title: Schema.optionalKey(
        Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(200)).annotate({
          description: "Short 2-word thread title in the user's language.",
        }),
      ),
      reason: Schema.optionalKey(
        Schema.String.check(Schema.isMaxLength(500)).annotate({
          description: "Optional brief note on why this thread moves to Background.",
        }),
      ),
    }),
  })
    .annotate(Tool.Title, "Move thread to background")
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Meta, { "anthropic/alwaysLoad": true }),
  Tool.make("retivow_attention", {
    ...attentionShared,
    description:
      "Claim the user's attention: keep or move this thread into Active so the user sees it now. Call on turn 1 with a short 2-word `title` for interactive work, or anytime later when you need the user's input, review, or decision.",
    parameters: Schema.Struct({
      title: Schema.optionalKey(
        Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(200)).annotate({
          description: "Short 2-word thread title in the user's language.",
        }),
      ),
      reason: Schema.optionalKey(
        Schema.String.check(Schema.isMaxLength(500)).annotate({
          description: "Optional brief note on why you need the user's attention.",
        }),
      ),
    }),
  })
    .annotate(Tool.Title, "Claim user attention")
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Meta, { "anthropic/alwaysLoad": true }),
  Tool.make("retivow_orchestrator_speak", {
    ...shared,
    description:
      "Surface the hidden orchestrator with one short message for the user, at the top of their thread list. Only for what needs the user: a conflict between threads, a missed requirement, something a thread is not saying. Never for routine status.",
    parameters: Schema.Struct({
      message: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(10_000)).annotate({
        description: "The message, in the user's language. One concise paragraph.",
      }),
      title: Schema.optionalKey(
        Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(200)).annotate({
          description: "Thread title while surfaced; keeps the current one when omitted.",
        }),
      ),
    }),
    success: Schema.Struct({ threadId: ThreadId, messageId: MessageId }),
  })
    .annotate(Tool.Destructive, false)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.onlyForHiddenOrchestrator),
  Tool.make("retivow_orchestrator_hide", {
    ...shared,
    description:
      "Hide the orchestrator thread from the user's thread list again. Call when nothing is left to report.",
    parameters: Schema.Struct({
      reason: Schema.optionalKey(
        Schema.String.check(Schema.isMaxLength(500)).annotate({
          description: "Why it hides now, for the server log.",
        }),
      ),
    }),
    success: Schema.Struct({ threadId: Schema.NullOr(ThreadId) }),
  })
    .annotate(Tool.Destructive, false)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.onlyForHiddenOrchestrator),
  Tool.make("retivow_orchestrator_status", {
    ...shared,
    description: "The hidden orchestrator's thread and whether the user currently sees it.",
    parameters: Schema.Struct({
      threadId: Schema.optionalKey(ThreadId).annotate({
        description: "Check this thread: the answer names it only when it is the orchestrator.",
      }),
    }),
    success: HiddenOrchestrator.HiddenOrchestratorStatus,
  })
    .annotate(Tool.Readonly, true)
    .annotate(Tool.Destructive, false)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.onlyForHiddenOrchestrator),
);
