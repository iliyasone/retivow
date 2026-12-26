/**
 * `t3 orchestrator` (retivow): surface, hide and inspect the hidden orchestrator of the running
 * server. It calls the same MCP tools the orchestrator's own agent has.
 */
import { MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Argument from "effect/cli/Argument";
import * as Command from "effect/cli/Command";
import * as Flag from "effect/cli/Flag";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { HiddenOrchestratorStatus } from "../retivow/HiddenOrchestrator.ts";
import { projectLocationFlags } from "./config.ts";
import {
  jsonFlag,
  printJson,
  readMessageArgument,
  reportThreadErrors,
  withThreadTools,
} from "./thread.ts";

const CLIENT_LABEL = "t3 orchestrator cli";

const SpeakResult = Schema.Struct({ threadId: ThreadId, messageId: MessageId });
const HideResult = Schema.Struct({ threadId: Schema.NullOr(ThreadId) });

const speakCommand = Command.make("speak", {
  ...projectLocationFlags,
  message: Argument.String("message").pipe(
    Argument.withDescription("What the orchestrator tells the user, or - to read it from stdin."),
  ),
  title: Flag.String("title").pipe(
    Flag.withDescription("Thread title while it is surfaced."),
    Flag.optional,
  ),
  json: jsonFlag,
}).pipe(
  Command.withDescription(
    "Surface the hidden orchestrator with one message, at the top of every client's thread list.",
  ),
  Command.withHandler((flags) =>
    Effect.gen(function* () {
      const message = yield* readMessageArgument(flags.message);
      yield* withThreadTools(
        { ...flags, clientLabel: CLIENT_LABEL },
        Effect.fn("cli.orchestrator.speak")(function* (tools) {
          const result = yield* tools.call(
            "retivow_orchestrator_speak",
            {
              message,
              ...Option.match(flags.title, { onNone: () => ({}), onSome: (title) => ({ title }) }),
            },
            SpeakResult,
          );
          yield* flags.json ? printJson(result) : Console.log(`Surfaced ${result.threadId}.`);
        }),
      );
    }).pipe(reportThreadErrors),
  ),
);

const hideCommand = Command.make("hide", { ...projectLocationFlags, json: jsonFlag }).pipe(
  Command.withDescription("Hide the orchestrator from every client again."),
  Command.withHandler((flags) =>
    withThreadTools(
      { ...flags, clientLabel: CLIENT_LABEL },
      Effect.fn("cli.orchestrator.hide")(function* (tools) {
        const result = yield* tools.call("retivow_orchestrator_hide", {}, HideResult);
        yield* flags.json
          ? printJson(result)
          : Console.log(result.threadId === null ? "No orchestrator yet." : "Hidden.");
      }),
    ).pipe(reportThreadErrors),
  ),
);

const statusCommand = Command.make("status", { ...projectLocationFlags, json: jsonFlag }).pipe(
  Command.withDescription("Show the orchestrator's thread and whether clients see it."),
  Command.withHandler((flags) =>
    withThreadTools(
      { ...flags, clientLabel: CLIENT_LABEL },
      Effect.fn("cli.orchestrator.status")(function* (tools) {
        const status = yield* tools.call(
          "retivow_orchestrator_status",
          {},
          HiddenOrchestratorStatus,
        );
        yield* flags.json
          ? printJson(status)
          : Console.log(
              status.threadId === null
                ? "No orchestrator yet."
                : `${status.threadId}  ${status.visible ? "visible" : "hidden"}`,
            );
      }),
    ).pipe(reportThreadErrors),
  ),
);

export const orchestratorCommand = Command.make("orchestrator").pipe(
  Command.withDescription("Surface or hide the hidden orchestrator on the running server."),
  Command.withSubcommands([speakCommand, hideCommand, statusCommand]),
);
