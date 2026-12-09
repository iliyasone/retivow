import * as Schema from "effect/Schema";

import { IsoDateTime, ThreadId } from "./baseSchemas.ts";

export const RetivowThreadAttentionState = Schema.Literals(["foreground", "background"]);
export type RetivowThreadAttentionState = typeof RetivowThreadAttentionState.Type;

export const RetivowThreadAttentionActor = Schema.Literals(["agent", "user"]);
export type RetivowThreadAttentionActor = typeof RetivowThreadAttentionActor.Type;

export const RetivowThreadAttentionEntry = Schema.Struct({
  threadId: ThreadId,
  state: RetivowThreadAttentionState,
  updatedBy: RetivowThreadAttentionActor,
  reason: Schema.NullOr(Schema.String),
  updatedAt: IsoDateTime,
});
export type RetivowThreadAttentionEntry = typeof RetivowThreadAttentionEntry.Type;

export const RetivowThreadAttentionSnapshot = Schema.Struct({
  entries: Schema.Array(RetivowThreadAttentionEntry),
});
export type RetivowThreadAttentionSnapshot = typeof RetivowThreadAttentionSnapshot.Type;

export const RetivowSetThreadAttentionInput = Schema.Struct({
  threadId: ThreadId,
  state: RetivowThreadAttentionState,
  reason: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(500))),
});
export type RetivowSetThreadAttentionInput = typeof RetivowSetThreadAttentionInput.Type;

export class RetivowAttentionError extends Schema.TaggedError<RetivowAttentionError>()(
  "RetivowAttentionError",
  {
    message: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}
