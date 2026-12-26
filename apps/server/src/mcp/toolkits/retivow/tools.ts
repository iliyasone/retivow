import { MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";
import * as Schema from "effect/Schema";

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

export const RetivowOrchestratorToolkit = Toolkit.make(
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
