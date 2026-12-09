import { OrchestratorMcpFailure, type RetivowThreadAttentionState } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as HiddenOrchestrator from "../../../retivow/HiddenOrchestrator.ts";
import * as ThreadAttention from "../../../retivow/ThreadAttention.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { firstLineTitle } from "../../firstLineTitle.ts";
import { dispatchFailure, newCommandId, readThread } from "../../threadAccess.ts";
import { RetivowOrchestratorToolkit } from "./tools.ts";

const failure = (error: HiddenOrchestrator.HiddenOrchestratorError) =>
  new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message });

const setThreadAttention = Effect.fn("retivow.mcp.setThreadAttention")(function* (
  attentionService: Option.Option<ThreadAttention.ThreadAttention["Service"]>,
  state: RetivowThreadAttentionState,
  input: { readonly title?: string | undefined; readonly reason?: string | undefined },
) {
  const { threads, projection } = yield* readThread(undefined);
  const threadId = projection.thread.id;
  let title = projection.thread.title;

  const cleanedTitle = firstLineTitle(input.title);
  if (cleanedTitle !== undefined && cleanedTitle !== title) {
    yield* threads
      .dispatch({
        type: "thread.metadata.update",
        commandId: yield* newCommandId(),
        threadId,
        title: cleanedTitle,
      })
      .pipe(Effect.mapError(dispatchFailure));
    title = cleanedTitle;
  }

  if (Option.isSome(attentionService)) {
    yield* attentionService.value
      .setAttention({
        threadId,
        state,
        updatedBy: "agent",
        reason: input.reason,
      })
      .pipe(
        Effect.mapError(
          (error) =>
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: error.message,
            }),
        ),
      );
  }

  if (state === "foreground") {
    if (projection.thread.settledOverride === "settled") {
      yield* threads
        .dispatch({
          type: "thread.unsettle",
          commandId: yield* newCommandId(),
          threadId,
          reason: "user",
        })
        .pipe(Effect.mapError(dispatchFailure));
    }
    if (projection.thread.snoozedAt !== null || projection.thread.snoozedUntil !== null) {
      yield* threads
        .dispatch({
          type: "thread.unsnooze",
          commandId: yield* newCommandId(),
          threadId,
          reason: "user",
        })
        .pipe(Effect.mapError(dispatchFailure));
    }
  }

  return { threadId, state, title };
});

// Optional, so a tool set built without retivow services (tests, budgets) still builds.
export const layer = McpToolAccess.toLayer(
  RetivowOrchestratorToolkit,
  Effect.gen(function* () {
    const foundOrchestrator = yield* Effect.serviceOption(HiddenOrchestrator.HiddenOrchestrator);
    const foundAttention = yield* Effect.serviceOption(ThreadAttention.ThreadAttention);
    const orchestrator: Effect.Effect<
      HiddenOrchestrator.HiddenOrchestrator["Service"],
      OrchestratorMcpFailure
    > = Effect.fromOption(foundOrchestrator).pipe(
      Effect.mapError(
        () =>
          new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "The hidden orchestrator is not running on this server.",
          }),
      ),
    );
    return {
      retivow_background: McpToolAccess.writesThreads(
        () => [undefined],
        (input: { readonly title?: string; readonly reason?: string }) =>
          setThreadAttention(foundAttention, "background", input),
      ),
      retivow_attention: McpToolAccess.writesThreads(
        () => [undefined],
        (input: { readonly title?: string; readonly reason?: string }) =>
          setThreadAttention(foundAttention, "foreground", input),
      ),
      retivow_orchestrator_speak: McpToolAccess.writes(
        (input: { readonly message: string; readonly title?: string }) =>
          orchestrator.pipe(
            Effect.flatMap((service) => service.speak(input).pipe(Effect.mapError(failure))),
          ),
      ),
      retivow_orchestrator_hide: McpToolAccess.writes((input: { readonly reason?: string }) =>
        orchestrator.pipe(
          Effect.tap(() =>
            input.reason
              ? Effect.logInfo("retivow orchestrator hides", { reason: input.reason })
              : Effect.void,
          ),
          Effect.flatMap((service) => service.hide.pipe(Effect.mapError(failure))),
        ),
      ),
      retivow_orchestrator_status: McpToolAccess.reads((input: { readonly threadId?: string }) =>
        orchestrator.pipe(
          Effect.flatMap((service) => service.status),
          Effect.map((status) =>
            input.threadId === undefined || input.threadId === status.threadId
              ? status
              : { threadId: null, visible: false },
          ),
        ),
      ),
    };
  }),
);
