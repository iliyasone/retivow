import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as HiddenOrchestrator from "../../../retivow/HiddenOrchestrator.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { RetivowOrchestratorToolkit } from "./tools.ts";

const failure = (error: HiddenOrchestrator.HiddenOrchestratorError) =>
  new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message });

// Optional, so a tool set built without the orchestrator (tests, budgets) still builds.
export const layer = McpToolAccess.toLayer(
  RetivowOrchestratorToolkit,
  Effect.gen(function* () {
    const found = yield* Effect.serviceOption(HiddenOrchestrator.HiddenOrchestrator);
    const orchestrator: Effect.Effect<
      HiddenOrchestrator.HiddenOrchestrator["Service"],
      OrchestratorMcpFailure
    > = Effect.fromOption(found).pipe(
      Effect.mapError(
        () =>
          new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "The hidden orchestrator is not running on this server.",
          }),
      ),
    );
    return {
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
