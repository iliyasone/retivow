import { it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import { expect } from "vite-plus/test";

import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectEnrichment from "../project/ProjectEnrichmentService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import { subscribeOrchestrationV2Shell } from "../ws.ts";
import * as HiddenOrchestrator from "./HiddenOrchestrator.ts";

const shell = (id: string, settledOverride: "settled" | "active" | null) =>
  ({
    id: ThreadId.make(id),
    projectId: "project",
    archivedAt: null,
    status: "completed",
    activityRunStatus: null,
    pendingRuntimeRequest: null,
    pendingBackgroundTasks: [],
    settledOverride,
    settledAt: null,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: ThreadId.make(id) },
  }) as unknown as OrchestrationV2ThreadShell;

const firstSnapshotIds = (
  threads: ReadonlyArray<OrchestrationV2ThreadShell>,
  visibility: HiddenOrchestrator.OrchestratorVisibility | null,
) =>
  subscribeOrchestrationV2Shell({}).pipe(
    Effect.flatMap((stream) => stream.pipe(Stream.take(1), Stream.runCollect)),
    Effect.map(([item]) =>
      item?.kind === "snapshot" ? item.snapshot.threads.map((thread) => thread.id) : null,
    ),
    Effect.provideService(ThreadManagement.ThreadManagementService, {
      listActiveShellIndex: () => Effect.succeed([]),
      readShellSnapshot: () =>
        Effect.succeed(
          Effect.succeed({ schemaVersion: 1, snapshotSequence: 0, threads, archivedThreads: [] }),
        ),
    } as unknown as ThreadManagement.ThreadManagementService["Service"]),
    Effect.provideService(ProjectStore.ProjectStoreV2, {
      listShells: () => Effect.succeed([]),
    } as unknown as ProjectStore.ProjectStoreV2["Service"]),
    Effect.provideService(ProjectService.ProjectService, {
      getShell: () => Effect.succeedNone,
    } as unknown as ProjectService.ProjectService["Service"]),
    Effect.provideServiceEffect(
      ProjectEnrichment.ProjectEnrichmentService,
      PubSub.unbounded().pipe(
        Effect.map(
          (changes) =>
            ({
              subscribeChanges: PubSub.subscribe(changes),
            }) as unknown as ProjectEnrichment.ProjectEnrichmentService["Service"],
        ),
      ),
    ),
    visibility === null
      ? (effect) => effect
      : Effect.provideService(HiddenOrchestrator.HiddenOrchestrator, {
          visibility,
        } as unknown as HiddenOrchestrator.HiddenOrchestrator["Service"]),
  );

const layer = OrchestrationEventStore.layer.pipe(Layer.provideMerge(SqlitePersistence.layerMemory));

it.effect("the shell snapshot leaves out a hidden orchestrator and nothing else", () =>
  Effect.gen(function* () {
    const threads = [
      shell("a", null),
      shell("orchestrator", "settled"),
      shell("b", "settled"),
      shell("c", "active"),
    ];
    // Without the service (upstream wiring), every thread goes out.
    expect(yield* firstSnapshotIds(threads, null)).toEqual(["a", "orchestrator", "b", "c"]);
    expect(yield* firstSnapshotIds(threads, new Map([["orchestrator", false]]))).toEqual([
      "a",
      "b",
      "c",
    ]);
    // Surfaced and active: it is a normal row.
    const surfaced = threads.map((thread) =>
      thread.id === "orchestrator" ? { ...thread, settledOverride: "active" as const } : thread,
    );
    expect(yield* firstSnapshotIds(surfaced, new Map([["orchestrator", true]]))).toEqual([
      "a",
      "orchestrator",
      "b",
      "c",
    ]);
  }).pipe(Effect.scoped, Effect.provide(layer)),
);
