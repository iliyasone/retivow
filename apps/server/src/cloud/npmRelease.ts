import {
  ServerNpmReleaseError,
  ServerNpmReleaseInput,
  type ServerNpmRelease,
} from "@t3tools/contracts/server";
import { cliReleaseIndexPageUrl, newestCliReleaseVersion } from "@t3tools/shared/cliRelease";
import * as Cache from "effect/Cache";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

const decodeInput = Schema.decodeUnknownEffect(ServerNpmReleaseInput);
const ReleaseEntry = Schema.Struct({
  tag_name: Schema.String,
  draft: Schema.optional(Schema.Boolean),
});
const decodeReleaseEntry = Schema.decodeUnknownEffect(Schema.fromJsonString(ReleaseEntry));
const decodeReleaseIndex = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Array(ReleaseEntry)),
);

const RELEASE_INDEX_MAX_PAGES = 5;

export class NpmRelease extends Context.Service<
  NpmRelease,
  {
    readonly get: (
      input: ServerNpmReleaseInput,
    ) => Effect.Effect<ServerNpmRelease | null, ServerNpmReleaseError>;
  }
>()("t3/cloud/npmRelease") {}

const githubHeaders = {
  Accept: "application/vnd.github+json",
  "User-Agent": "retivow",
} as const;

function releaseTagUrl(spec: string): string {
  const indexUrl = new URL(cliReleaseIndexPageUrl(1));
  indexUrl.search = "";
  indexUrl.pathname = `${indexUrl.pathname}/tags/v${encodeURIComponent(spec)}`;
  return indexUrl.toString();
}

export const make = Effect.fn("NpmRelease.make")(function* () {
  const http = yield* HttpClient.HttpClient;

  const lookupTrack = Effect.fn("NpmRelease.lookupTrack")(function* (
    channel: "stable" | "nightly",
  ) {
    const unavailable = new ServerNpmReleaseError({
      reason: "GitHub releases metadata could not be reached.",
    });
    for (let page = 1; page <= RELEASE_INDEX_MAX_PAGES; page += 1) {
      const response = yield* http
        .execute(
          HttpClientRequest.get(cliReleaseIndexPageUrl(page)).pipe(
            HttpClientRequest.setHeaders(githubHeaders),
          ),
        )
        .pipe(
          Effect.timeout(Duration.seconds(15)),
          Effect.mapError(() => unavailable),
        );
      if (response.status === 404) return null;
      if (response.status < 200 || response.status >= 300) return yield* unavailable;
      const body = yield* response.text.pipe(Effect.mapError(() => unavailable));
      const releases = yield* decodeReleaseIndex(body).pipe(
        Effect.mapError(
          // oxlint-disable-next-line t3code/require-error-cause -- RPC wire error with no cause field
          () => new ServerNpmReleaseError({ reason: "GitHub returned invalid release metadata." }),
        ),
      );
      const version = newestCliReleaseVersion(releases, channel);
      if (version !== undefined) return { version };
      if (releases.length < 100) return null;
    }
    return null;
  });

  const lookupExact = Effect.fn("NpmRelease.lookupExact")(function* (spec: string) {
    const unavailable = new ServerNpmReleaseError({
      reason: "GitHub releases metadata could not be reached.",
    });
    const response = yield* http
      .execute(
        HttpClientRequest.get(releaseTagUrl(spec)).pipe(
          HttpClientRequest.setHeaders(githubHeaders),
        ),
      )
      .pipe(
        Effect.timeout(Duration.seconds(15)),
        Effect.mapError(() => unavailable),
      );
    if (response.status === 404) return null;
    if (response.status < 200 || response.status >= 300) return yield* unavailable;
    const body = yield* response.text.pipe(Effect.mapError(() => unavailable));
    const release = yield* decodeReleaseEntry(body).pipe(
      Effect.mapError(
        // oxlint-disable-next-line t3code/require-error-cause -- RPC wire error with no cause field
        () => new ServerNpmReleaseError({ reason: "GitHub returned invalid release metadata." }),
      ),
    );
    if (release.draft === true || release.tag_name !== `v${spec}`) return null;
    return { version: spec };
  });

  const cache = yield* Cache.makeWith(
    Effect.fn("NpmRelease.lookup")(function* (spec: string) {
      if (spec === "latest") return yield* lookupTrack("stable");
      if (spec === "nightly") return yield* lookupTrack("nightly");
      return yield* lookupExact(spec);
    }),
    {
      capacity: 32,
      timeToLive: (exit) => (Exit.isSuccess(exit) ? Duration.minutes(1) : Duration.zero),
    },
  );

  return NpmRelease.of({
    get: Effect.fn("NpmRelease.get")(function* (input) {
      const { spec } = yield* decodeInput(input).pipe(
        Effect.mapError(
          // oxlint-disable-next-line t3code/require-error-cause -- RPC wire error with no cause field; the reason already names the invalid input
          () => new ServerNpmReleaseError({ reason: "Invalid release version or track." }),
        ),
      );
      return yield* Cache.get(cache, spec);
    }),
  });
});

export const layer = Layer.effect(NpmRelease, make());
