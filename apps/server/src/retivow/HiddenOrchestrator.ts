/**
 * The hidden orchestrator (retivow).
 *
 * One persistent thread that watches the others from the background. Clients never see it while it
 * is hidden: the shell stream and snapshots leave it out, so an unmodified T3 Code client has no row
 * for it. When it has something to tell the user it surfaces: it appends one message, becomes an
 * Active thread anchored now (the top of the Active list), and the shell stream sends it as a normal
 * thread update. Settling it, or `hide`, makes it disappear again.
 *
 * Hidden is server state (`retivow_hidden_orchestrator`), not a thread field: a run on the thread
 * clears the thread's settled override, so that override alone cannot keep it out of view.
 */
// @effect-diagnostics-next-line nodeBuiltinImport:off - ids for server-authored events.
import * as NodeCrypto from "node:crypto";

import {
  CommandId,
  DEFAULT_MODEL,
  EventId,
  MessageId,
  type ModelSelection,
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  isHiddenOrchestratorShell,
  type OrchestratorVisibility,
  setCurrentOrchestratorVisibility,
} from "./orchestratorVisibility.ts";

export const ORCHESTRATOR_DEFAULT_TITLE = "Orchestrator";
const EVENT_PREFIX = "retivow:orchestrator";
const TERMINAL_RUN_STATUSES = new Set(["completed", "failed", "interrupted", "cancelled"]);

export class HiddenOrchestratorError extends Schema.TaggedError<HiddenOrchestratorError>()(
  "HiddenOrchestratorError",
  { reason: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    const detail =
      this.cause instanceof Error || (typeof this.cause === "object" && this.cause !== null)
        ? (this.cause as { message?: unknown }).message
        : undefined;
    return `Hidden orchestrator: ${this.reason}${typeof detail === "string" && detail ? ` (${detail})` : ""}`;
  }
}

export const HiddenOrchestratorStatus = Schema.Struct({
  threadId: Schema.NullOr(ThreadId),
  visible: Schema.Boolean,
});
export type HiddenOrchestratorStatus = typeof HiddenOrchestratorStatus.Type;

export {
  hideOrchestratorShellItem,
  isHiddenOrchestratorShell,
  isOrchestratorThreadId,
  type OrchestratorVisibility,
  withoutHiddenOrchestrator,
} from "./orchestratorVisibility.ts";

// ---------------------------------------------------------------------------------------------
// Service

export class HiddenOrchestrator extends Context.Service<
  HiddenOrchestrator,
  {
    readonly visibility: OrchestratorVisibility;
    readonly status: Effect.Effect<HiddenOrchestratorStatus>;
    /** Creates the orchestrator thread, hidden, unless it exists. */
    readonly ensure: (input?: {
      readonly title?: string;
      readonly projectId?: ProjectId;
    }) => Effect.Effect<
      { readonly threadId: ThreadId; readonly created: boolean },
      HiddenOrchestratorError
    >;
    /** Appends one message from the orchestrator and surfaces it at the top of the Active list. */
    readonly speak: (input: {
      readonly message: string;
      readonly title?: string;
    }) => Effect.Effect<
      { readonly threadId: ThreadId; readonly messageId: MessageId },
      HiddenOrchestratorError
    >;
    /** Takes the orchestrator out of every client's view again. */
    readonly hide: Effect.Effect<{ readonly threadId: ThreadId | null }, HiddenOrchestratorError>;
  }
>()("t3/retivow/HiddenOrchestrator") {}

const uuid = Effect.sync(() => NodeCrypto.randomUUID());

/** `RETIVOW_ORCHESTRATOR_MODEL=<instance>:<model>` picks the orchestrator's own model. */
export function parseOrchestratorModel(value: string | undefined): ModelSelection | null {
  const trimmed = value?.trim();
  if (!trimmed) return null;
  const separator = trimmed.indexOf(":");
  if (separator <= 0 || separator === trimmed.length - 1) return null;
  return {
    instanceId: ProviderInstanceId.make(trimmed.slice(0, separator)),
    model: trimmed.slice(separator + 1),
  };
}

/** The note a background check hands the orchestrator; it decides whether to surface. */
export function watchBrief(
  threads: ReadonlyArray<{ readonly id: string; readonly title: string }>,
) {
  const list = threads.map((thread) => `- ${thread.title} (${thread.id})`).join("\n");
  return [
    "[retivow background check] These threads just finished a turn:",
    list,
    "",
    "You are the hidden orchestrator. The user does not see this thread. Read the threads above with the T3 tools (t3_thread_read and friends) and compare them with the rest of the active work.",
    "Only if something needs the user — a conflict between threads, a requirement one of them missed, a thing a thread is not saying — call `retivow_orchestrator_speak` with one short message.",
    "Otherwise end your turn without a message and call `retivow_orchestrator_hide`.",
  ].join("\n");
}

export interface HiddenOrchestratorOptions {
  /** Hand each batch of finished turns to the orchestrator's agent; off by default (it costs tokens). */
  readonly watch: boolean;
  readonly watchDebounce: Duration.Input;
  readonly model: ModelSelection | null;
}

export const optionsFromEnv = (
  env: Readonly<Record<string, string | undefined>>,
): HiddenOrchestratorOptions => ({
  watch: env.RETIVOW_ORCHESTRATOR_WATCH === "1" || env.RETIVOW_ORCHESTRATOR_WATCH === "true",
  watchDebounce: Duration.seconds(
    Math.max(5, Number(env.RETIVOW_ORCHESTRATOR_WATCH_DEBOUNCE_SECONDS) || 60),
  ),
  model: parseOrchestratorModel(env.RETIVOW_ORCHESTRATOR_MODEL),
});

export const make = Effect.fn("HiddenOrchestrator.make")(function* (
  options: HiddenOrchestratorOptions,
) {
  const sql = yield* SqlClient.SqlClient;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const sink = yield* EventSink.EventSinkV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const projects = yield* ProjectService.ProjectService;
  const config = yield* ServerConfig.ServerConfig;
  const settings = yield* ServerSettings.ServerSettingsService;
  const path = yield* Path.Path;
  const fileSystem = yield* FileSystem.FileSystem;

  const fail = (reason: string) => (cause: unknown) =>
    new HiddenOrchestratorError({ reason, cause });

  yield* sql`
    CREATE TABLE IF NOT EXISTS retivow_hidden_orchestrator (
      thread_id TEXT PRIMARY KEY,
      visible INTEGER NOT NULL DEFAULT 0,
      updated_at TEXT NOT NULL
    )
  `.pipe(Effect.orDie);
  const rows = yield* sql<{ readonly threadId: string; readonly visible: number }>`
    SELECT thread_id AS "threadId", visible FROM retivow_hidden_orchestrator
  `.pipe(Effect.orDie);
  const visibility = new Map<string, boolean>(rows.map((row) => [row.threadId, row.visible === 1]));
  setCurrentOrchestratorVisibility(visibility);

  const setVisible = Effect.fn("HiddenOrchestrator.setVisible")(function* (
    threadId: ThreadId,
    visible: boolean,
  ) {
    // The map changes first: the shell stream reads it for the events this change causes.
    visibility.set(threadId, visible);
    const now = DateTime.formatIso(yield* DateTime.now);
    yield* sql`
      INSERT INTO retivow_hidden_orchestrator (thread_id, visible, updated_at)
      VALUES (${threadId}, ${visible ? 1 : 0}, ${now})
      ON CONFLICT (thread_id) DO UPDATE SET visible = excluded.visible, updated_at = excluded.updated_at
    `.pipe(Effect.orDie);
  });

  const currentThread = Effect.gen(function* () {
    for (const id of visibility.keys()) {
      const threadId = ThreadId.make(id);
      const shell = yield* threads.getThreadShell(threadId).pipe(Effect.orElseSucceed(() => null));
      if (shell !== null && shell.deletedAt === null && shell.archivedAt === null) return shell;
    }
    return null;
  });

  const orchestratorProject = Effect.fn("HiddenOrchestrator.project")(function* (
    requested: ProjectId | undefined,
  ) {
    if (requested !== undefined) return requested;
    const existing = yield* projects.listShells().pipe(Effect.mapError(fail("list projects")));
    const first = existing[0];
    if (first !== undefined) return first.id;
    const workspaceRoot = path.join(config.baseDir, "orchestrator");
    // Looking a project up by its folder needs the folder to exist.
    yield* fileSystem
      .makeDirectory(workspaceRoot, { recursive: true })
      .pipe(Effect.mapError(fail("create the orchestrator folder")));
    const created = yield* projects
      .bootstrap({
        commandId: CommandId.make(`${EVENT_PREFIX}:project:${yield* uuid}`),
        projectId: ProjectId.make(yield* uuid),
        title: ORCHESTRATOR_DEFAULT_TITLE,
        workspaceRoot,
      })
      .pipe(Effect.mapError(fail("create the orchestrator project")));
    return created.project.id;
  });

  const ensure: HiddenOrchestrator["Service"]["ensure"] = Effect.fn("HiddenOrchestrator.ensure")(
    function* (input) {
      const existing = yield* currentThread;
      if (existing !== null) return { threadId: existing.id, created: false };
      const projectId = yield* orchestratorProject(input?.projectId);
      const current = yield* settings.getSettings.pipe(Effect.mapError(fail("read settings")));
      const modelSelection: ModelSelection = options.model ??
        current.defaultModelSelection ?? {
          instanceId: ProviderInstanceId.make("codex"),
          model: DEFAULT_MODEL,
        };
      const threadId = ThreadId.make(`thread:orchestrator:${yield* uuid}`);
      const now = yield* DateTime.now;
      const thread: OrchestrationV2AppThread = {
        createdBy: "system",
        creationSource: "server",
        id: threadId,
        projectId,
        title: input?.title?.trim() || ORCHESTRATOR_DEFAULT_TITLE,
        providerInstanceId: modelSelection.instanceId,
        modelSelection,
        runtimeMode: current.defaultRuntimeMode,
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        linkedPullRequest: null,
        branchPullRequest: null,
        activeProviderThreadId: null,
        // Its first run gets the messages it surfaced as context.
        historyOrigin: "v1_import",
        lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
        archivedAt: null,
        settledOverride: "settled",
        settledAt: now,
        unsettledAt: null,
        snoozedUntil: null,
        snoozedAt: null,
        pinnedAt: null,
        pinOrderKey: null,
        activeOrderKey: null,
        lastVisitedAt: null,
        deletedAt: null,
      };
      // Hidden before the thread exists, so no client ever gets a row for it.
      yield* setVisible(threadId, false);
      yield* sink
        .write({
          events: [
            {
              id: EventId.make(`${EVENT_PREFIX}:thread:${threadId}:created`),
              type: "thread.created",
              threadId,
              providerInstanceId: modelSelection.instanceId,
              occurredAt: now,
              payload: thread,
            },
          ],
        })
        .pipe(Effect.mapError(fail("create the orchestrator thread")));
      return { threadId, created: true };
    },
  );

  const command = (kind: string) =>
    uuid.pipe(Effect.map((id) => CommandId.make(`${EVENT_PREFIX}:${kind}:${id}`)));

  const speak: HiddenOrchestrator["Service"]["speak"] = Effect.fn("HiddenOrchestrator.speak")(
    function* (input) {
      const text = input.message.trim();
      if (!text) return yield* new HiddenOrchestratorError({ reason: "the message is empty" });
      const { threadId } = yield* ensure({ ...(input.title ? { title: input.title } : {}) });
      const shell = yield* threads
        .getThreadShell(threadId)
        .pipe(Effect.mapError(fail("read the orchestrator thread")));
      yield* setVisible(threadId, true);
      const dispatch = (cmd: Parameters<typeof threads.dispatch>[0]) =>
        threads.dispatch(cmd).pipe(Effect.mapError(fail(`dispatch ${cmd.type}`)));
      const title = input.title?.trim();
      if (title && shell !== null && shell.title !== title) {
        yield* dispatch({
          type: "thread.metadata.update",
          commandId: yield* command("title"),
          threadId,
          title,
        });
      }
      // An Active thread keeps its place; settling first re-anchors it at the top.
      if (shell?.settledOverride === "active" || shell?.activeOrderKey != null) {
        yield* dispatch({ type: "thread.settle", commandId: yield* command("settle"), threadId });
      }
      yield* dispatch({
        type: "thread.unsettle",
        commandId: yield* command("surface"),
        threadId,
        reason: "user",
      });
      const now = yield* DateTime.now;
      const id = yield* uuid;
      const messageId = MessageId.make(`${threadId}:retivow:${id}`);
      const turnItemId = TurnItemId.make(`${EVENT_PREFIX}:turn-item:${id}`);
      const ordinal = yield* projections
        .getNextTurnItemOrdinal(threadId)
        .pipe(Effect.mapError(fail("read the next message position")));
      const events: ReadonlyArray<OrchestrationV2DomainEvent> = [
        {
          id: EventId.make(`${EVENT_PREFIX}:message:${id}`),
          type: "message.updated",
          threadId,
          occurredAt: now,
          payload: {
            createdBy: "agent",
            creationSource: "server",
            id: messageId,
            threadId,
            runId: null,
            nodeId: null,
            role: "assistant",
            text,
            attachments: [],
            streaming: false,
            createdAt: now,
            updatedAt: now,
          },
        },
        {
          id: EventId.make(turnItemId),
          type: "turn-item.updated",
          threadId,
          occurredAt: now,
          payload: {
            id: turnItemId,
            threadId,
            runId: null,
            nodeId: null,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal,
            status: "completed",
            title: null,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "assistant_message",
            messageId,
            text,
            streaming: false,
          },
        },
      ];
      yield* sink.write({ events }).pipe(Effect.mapError(fail("append the message")));
      return { threadId, messageId };
    },
  );

  const hide: HiddenOrchestrator["Service"]["hide"] = Effect.gen(function* () {
    const shell = yield* currentThread;
    if (shell === null) return { threadId: null };
    yield* setVisible(shell.id, false);
    // Clients drop it on the next shell update; settling is that update and keeps it quiet.
    if (shell.settledOverride !== "settled") {
      yield* threads
        .dispatch({ type: "thread.settle", commandId: yield* command("hide"), threadId: shell.id })
        .pipe(Effect.mapError(fail("settle the orchestrator thread")));
    }
    return { threadId: shell.id };
  }).pipe(Effect.withSpan("HiddenOrchestrator.hide"));

  const status = Effect.gen(function* () {
    const shell = yield* currentThread;
    return {
      threadId: shell?.id ?? null,
      visible: shell !== null && !isHiddenOrchestratorShell(shell, visibility),
    };
  });

  // Settling a surfaced orchestrator hides it for good, even if a later run un-settles it.
  // With watching on, finished turns elsewhere go to the orchestrator in debounced batches.
  const finished = new Map<string, string>();
  const flushWatch = Effect.gen(function* () {
    if (finished.size === 0) return;
    const shell = yield* currentThread;
    if (shell === null) return;
    const batch = [...finished].map(([id, title]) => ({ id, title }));
    finished.clear();
    yield* threads
      .sendToThread({
        projectId: shell.projectId,
        commandId: yield* command("watch"),
        threadId: shell.id,
        messageId: MessageId.make(`${shell.id}:retivow-watch:${yield* uuid}`),
        text: watchBrief(batch),
        attachments: [],
        mode: "queue",
        createdBy: "system",
        creationSource: "server",
      })
      .pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("retivow orchestrator watch dispatch failed", { cause }),
        ),
      );
  });
  const onEvent = Effect.fn("HiddenOrchestrator.onEvent")(
    function* (event: OrchestrationV2DomainEvent) {
      if (event.type === "thread.settled" && visibility.get(event.threadId) === true) {
        yield* setVisible(event.threadId, false);
        return;
      }
      if (
        options.watch &&
        event.type === "run.updated" &&
        !visibility.has(event.threadId) &&
        TERMINAL_RUN_STATUSES.has(event.payload.status)
      ) {
        const shell = yield* threads
          .getThreadShell(event.threadId)
          .pipe(Effect.orElseSucceed(() => null));
        if (shell !== null && shell.lineage.relationshipToParent === null)
          finished.set(shell.id, shell.title);
      }
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("retivow orchestrator event handling failed", { cause }),
    ),
  );
  yield* Stream.runForEach(threads.streamDomainEvents, onEvent).pipe(
    Effect.catchCause((cause) => Effect.logWarning("retivow orchestrator stream ended", { cause })),
    Effect.forkScoped,
  );
  if (options.watch) {
    yield* Effect.sleep(options.watchDebounce).pipe(
      Effect.andThen(flushWatch),
      Effect.forever,
      Effect.forkScoped,
    );
  }

  return HiddenOrchestrator.of({ visibility, status, ensure, speak, hide });
});

export const layer = Layer.effect(
  HiddenOrchestrator,
  // oxlint-disable-next-line t3code/no-global-process-runtime -- Read once at startup, like other server env switches.
  make(optionsFromEnv(process.env)),
);
