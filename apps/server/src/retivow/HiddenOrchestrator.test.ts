import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import {
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2ThreadShell,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import { describe, expect } from "vite-plus/test";

import * as ServerConfig from "../config.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as HiddenOrchestrator from "./HiddenOrchestrator.ts";
import {
  hideOrchestratorShellItem,
  isHiddenOrchestratorShell,
  isOrchestratorThreadId,
  withoutHiddenOrchestrator,
} from "./orchestratorVisibility.ts";

const shell = (id: string, settledOverride: "settled" | "active" | null = null) =>
  ({ id: ThreadId.make(id), settledOverride }) as OrchestrationV2ThreadShell;

describe("visibility rules", () => {
  it("hides only the orchestrator, and only while it is not surfaced", () => {
    const hidden = new Map([["orchestrator", false]]);
    const surfaced = new Map([["orchestrator", true]]);
    const threads = [shell("a"), shell("orchestrator", "active"), shell("b", "settled")];
    expect(withoutHiddenOrchestrator(threads, hidden).map((thread) => thread.id)).toEqual([
      "a",
      "b",
    ]);
    expect(withoutHiddenOrchestrator(threads, surfaced)).toBe(threads);
    // Normal threads are untouched whatever their state.
    expect(withoutHiddenOrchestrator(threads, new Map())).toBe(threads);
    expect(isHiddenOrchestratorShell(shell("b", "settled"), hidden)).toBe(false);
  });

  it("hides a surfaced orchestrator the user settles, before the server records it", () => {
    const surfaced = new Map([["orchestrator", true]]);
    expect(isHiddenOrchestratorShell(shell("orchestrator", "settled"), surfaced)).toBe(true);
    expect(isHiddenOrchestratorShell(shell("orchestrator", null), surfaced)).toBe(false);
  });

  it("sends a hidden orchestrator's shell update as its removal", () => {
    const hidden = new Map([["orchestrator", false]]);
    const update = {
      kind: "thread.updated" as const,
      sequence: 7,
      location: "active" as const,
      thread: shell("orchestrator"),
    };
    expect(hideOrchestratorShellItem(update, hidden)).toEqual({
      kind: "thread.removed",
      sequence: 7,
      location: "active",
      threadId: "orchestrator",
    });
    const other = { ...update, thread: shell("a") };
    expect(hideOrchestratorShellItem(other, hidden)).toBe(other);
    expect(hideOrchestratorShellItem(update, new Map([["orchestrator", true]]))).toBe(update);
  });

  it("parses the orchestrator model override", () => {
    expect(HiddenOrchestrator.parseOrchestratorModel("claudeAgent:claude-opus-5-5")).toEqual({
      instanceId: "claudeAgent",
      model: "claude-opus-5-5",
    });
    expect(HiddenOrchestrator.parseOrchestratorModel("nocolon")).toBeNull();
    expect(HiddenOrchestrator.parseOrchestratorModel(undefined)).toBeNull();
  });
});

// ---------------------------------------------------------------------------------------------
// The service, against an in-memory thread store that applies the commands it sends.

function makeHarness() {
  const shells = new Map<string, OrchestrationV2ThreadShell>();
  const written: Array<OrchestrationV2DomainEvent> = [];
  const dispatched: Array<OrchestrationV2ServerCommand> = [];
  let ordinal = 1;
  const domainEvents = Effect.runSync(PubSub.unbounded<OrchestrationV2DomainEvent>());
  const now = () => new Date().toISOString();

  const apply = (command: OrchestrationV2ServerCommand) => {
    const thread = shells.get(command.threadId as string);
    if (!thread) return;
    if (command.type === "thread.settle")
      shells.set(thread.id, {
        ...thread,
        settledOverride: "settled",
        activeOrderKey: null,
        unsettledAt: null,
      } as OrchestrationV2ThreadShell);
    if (command.type === "thread.unsettle")
      shells.set(thread.id, {
        ...thread,
        settledOverride: "active",
        unsettledAt: now(),
      } as unknown as OrchestrationV2ThreadShell);
    if (command.type === "thread.metadata.update" && command.title)
      shells.set(thread.id, { ...thread, title: command.title });
  };

  const threads = {
    getThreadShell: (threadId: ThreadId) => Effect.sync(() => shells.get(threadId) ?? null),
    dispatch: (command: OrchestrationV2ServerCommand) =>
      Effect.sync(() => {
        dispatched.push(command);
        apply(command);
        return {} as never;
      }),
    sendToThread: () => Effect.die("not used"),
    streamDomainEvents: Stream.fromPubSub(domainEvents),
  } as unknown as ThreadManagement.ThreadManagementService["Service"];

  const sink = {
    write: (input: { readonly events: ReadonlyArray<OrchestrationV2DomainEvent> }) =>
      Effect.sync(() => {
        for (const event of input.events) {
          written.push(event);
          if (event.type === "thread.created")
            shells.set(event.threadId, {
              ...(event.payload as unknown as OrchestrationV2ThreadShell),
              deletedAt: null,
            });
        }
        return [];
      }),
  } as unknown as EventSink.EventSinkV2["Service"];

  const layer = Layer.effect(
    HiddenOrchestrator.HiddenOrchestrator,
    HiddenOrchestrator.make({ watch: false, watchDebounce: "1 minute", model: null }),
  ).pipe(
    Layer.provide(Layer.succeed(ThreadManagement.ThreadManagementService, threads)),
    Layer.provide(Layer.succeed(EventSink.EventSinkV2, sink)),
    Layer.provide(
      Layer.succeed(ProjectionStore.ProjectionStoreV2, {
        getNextTurnItemOrdinal: () => Effect.sync(() => ordinal++),
      } as unknown as ProjectionStore.ProjectionStoreV2["Service"]),
    ),
    Layer.provide(
      Layer.succeed(ProjectService.ProjectService, {
        listShells: () => Effect.succeed([{ id: ProjectId.make("project:main") }]),
      } as unknown as ProjectService.ProjectService["Service"]),
    ),
    Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "retivow-orchestrator-test" })),
    Layer.provide(ServerSettings.layerTest()),
    Layer.provideMerge(SqlitePersistence.layerMemory),
    Layer.provide(NodeServices.layer),
  );
  return { layer, shells, written, dispatched, domainEvents };
}

describe("HiddenOrchestrator", () => {
  it.effect("creates its thread hidden: clients never get a row for it", () => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const orchestrator = yield* HiddenOrchestrator.HiddenOrchestrator;
      const { threadId, created } = yield* orchestrator.ensure({ title: "Orchestrator" });
      expect(created).toBe(true);
      expect((yield* orchestrator.ensure()).created).toBe(false);
      const thread = harness.shells.get(threadId)!;
      expect(thread.settledOverride).toBe("settled");
      expect(thread.projectId).toBe("project:main");
      expect(isOrchestratorThreadId(threadId)).toBe(true);
      expect(withoutHiddenOrchestrator([thread], orchestrator.visibility)).toEqual([]);
      expect(yield* orchestrator.status).toEqual({ threadId, visible: false });
    }).pipe(Effect.provide(harness.layer));
  });

  it.effect("surfaces with exactly one message, re-anchored at the top of Active", () => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const orchestrator = yield* HiddenOrchestrator.HiddenOrchestrator;
      const { threadId, messageId } = yield* orchestrator.speak({
        message: "  Two threads edit the same migration.  ",
        title: "Heads up",
      });
      const thread = harness.shells.get(threadId)!;
      expect(thread.settledOverride).toBe("active");
      expect(thread.unsettledAt).not.toBeNull();
      expect(thread.title).toBe("Heads up");
      expect(yield* orchestrator.status).toEqual({ threadId, visible: true });
      expect(withoutHiddenOrchestrator([thread], orchestrator.visibility)).toEqual([thread]);

      const messages = harness.written.filter((event) => event.type === "message.updated");
      expect(messages).toHaveLength(1);
      expect(messages[0]!.payload).toMatchObject({
        id: messageId,
        role: "assistant",
        text: "Two threads edit the same migration.",
        runId: null,
      });
      const items = harness.written.filter((event) => event.type === "turn-item.updated");
      expect(items.map((event) => event.payload)).toMatchObject([
        { type: "assistant_message", messageId, ordinal: 1 },
      ]);
      // The title came with the thread it created, so surfacing is one un-settle.
      expect(harness.dispatched.map((command) => command.type)).toEqual(["thread.unsettle"]);

      // Speaking while already surfaced settles first, so the thread moves back to the top.
      yield* orchestrator.speak({ message: "One more thing." });
      expect(harness.dispatched.slice(1).map((command) => command.type)).toEqual([
        "thread.settle",
        "thread.unsettle",
      ]);
      expect(yield* Effect.flip(orchestrator.speak({ message: "   " }))).toMatchObject({
        _tag: "HiddenOrchestratorError",
      });
    }).pipe(Effect.provide(harness.layer));
  });

  it.live("hides again on hide and when the user settles it", () => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const orchestrator = yield* HiddenOrchestrator.HiddenOrchestrator;
      const { threadId } = yield* orchestrator.speak({ message: "Look at thread A." });
      yield* orchestrator.hide;
      expect(harness.shells.get(threadId)!.settledOverride).toBe("settled");
      expect(yield* orchestrator.status).toEqual({ threadId, visible: false });

      yield* orchestrator.speak({ message: "And thread B." });
      expect((yield* orchestrator.status).visible).toBe(true);
      // The user settles it in an unmodified client.
      yield* Effect.sync(() =>
        harness.shells.set(threadId, {
          ...harness.shells.get(threadId)!,
          settledOverride: "settled",
        }),
      );
      expect(
        withoutHiddenOrchestrator([harness.shells.get(threadId)!], orchestrator.visibility),
      ).toEqual([]);
      // The reactor subscribes from its own fiber; let it start before the event.
      yield* Effect.sleep("20 millis");
      yield* PubSub.publish(harness.domainEvents, {
        type: "thread.settled",
        threadId,
      } as unknown as OrchestrationV2DomainEvent);
      // A later run clears the settled override; the orchestrator must stay hidden.
      for (let attempt = 0; attempt < 200 && orchestrator.visibility.get(threadId); attempt++)
        yield* Effect.sleep("10 millis");
      expect(orchestrator.visibility.get(threadId)).toBe(false);
      expect(
        isHiddenOrchestratorShell(
          { ...harness.shells.get(threadId)!, settledOverride: null },
          orchestrator.visibility,
        ),
      ).toBe(true);
    }).pipe(Effect.provide(harness.layer));
  });

  it.effect("records which thread is the orchestrator and whether it shows", () => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const orchestrator = yield* HiddenOrchestrator.HiddenOrchestrator;
      const { threadId } = yield* orchestrator.speak({ message: "Hello." });
      const sql = yield* SqlClient.SqlClient;
      const rows = yield* sql<{ readonly threadId: string; readonly visible: number }>`
        SELECT thread_id AS "threadId", visible FROM retivow_hidden_orchestrator
      `;
      expect(rows).toEqual([{ threadId, visible: 1 }]);
    }).pipe(Effect.provide(harness.layer));
  });
});
