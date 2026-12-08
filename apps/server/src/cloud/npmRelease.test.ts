import { expect, it } from "@effect/vitest";
import { ServerNpmReleaseError } from "@t3tools/contracts/server";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Result from "effect/Result";
import * as TestClock from "effect/testing/TestClock";

import * as NpmRelease from "./npmRelease.ts";

const nightlyVersion = "0.1.15-nightly.20261208.1";
const stableVersion = "0.1.15";

const makeService = (handler: (url: string) => Response) =>
  NpmRelease.make().pipe(
    Effect.provideService(
      HttpClient.HttpClient,
      HttpClient.make((request) =>
        Effect.succeed(HttpClientResponse.fromWeb(request, handler(request.url))),
      ),
    ),
  );

it.effect("resolves nightly and latest tracks from GitHub releases and caches for one minute", () =>
  Effect.gen(function* () {
    const urls: string[] = [];
    const service = yield* makeService((url) => {
      urls.push(url);
      return new Response(
        JSON.stringify([
          { tag_name: "v0.1.15-preview.20261208.9", draft: true },
          { tag_name: `v${nightlyVersion}`, draft: false },
          { tag_name: `v${stableVersion}`, draft: false },
        ]),
        { status: 200 },
      );
    });

    expect(yield* service.get({ spec: "nightly" })).toEqual({ version: nightlyVersion });
    expect(yield* service.get({ spec: "nightly" })).toEqual({ version: nightlyVersion });
    expect(yield* service.get({ spec: "latest" })).toEqual({ version: stableVersion });
    expect(urls).toHaveLength(2);
    expect(urls[0]).toContain("/repos/iliyasone/retivow/releases?per_page=100&page=1");

    yield* TestClock.adjust("1 minute");
    expect(yield* service.get({ spec: "nightly" })).toEqual({ version: nightlyVersion });
    expect(urls).toHaveLength(3);
  }),
);

it.effect("resolves an exact release tag and treats 404 or drafts as unpublished", () =>
  Effect.gen(function* () {
    const service = yield* makeService((url) => {
      if (url.endsWith(`/tags/v${nightlyVersion}`)) {
        return new Response(JSON.stringify({ tag_name: `v${nightlyVersion}`, draft: false }), {
          status: 200,
        });
      }
      if (url.endsWith("/tags/v0.1.15-draft.1")) {
        return new Response(JSON.stringify({ tag_name: "v0.1.15-draft.1", draft: true }), {
          status: 200,
        });
      }
      return new Response("Not Found", { status: 404 });
    });

    expect(yield* service.get({ spec: nightlyVersion })).toEqual({ version: nightlyVersion });
    expect(yield* service.get({ spec: "0.1.15-draft.1" })).toBeNull();
    expect(yield* service.get({ spec: "9.9.9" })).toBeNull();
  }),
);

it.effect("fails with ServerNpmReleaseError on upstream HTTP error or invalid spec", () =>
  Effect.gen(function* () {
    const service = yield* makeService(() => new Response("error", { status: 503 }));
    const failed = yield* Effect.result(service.get({ spec: "nightly" }));
    expect(Result.isFailure(failed)).toBe(true);
    if (Result.isFailure(failed)) {
      expect(failed.failure).toBeInstanceOf(ServerNpmReleaseError);
    }

    const invalid = yield* Effect.result(service.get({ spec: "../bad" }));
    expect(Result.isFailure(invalid)).toBe(true);
    if (Result.isFailure(invalid)) {
      expect(invalid.failure).toBeInstanceOf(ServerNpmReleaseError);
    }
  }),
);

it.effect("retries a failed lookup instead of caching the failure", () =>
  Effect.gen(function* () {
    let calls = 0;
    const service = yield* makeService(() => {
      calls += 1;
      return calls === 1
        ? new Response("error", { status: 503 })
        : new Response(JSON.stringify([{ tag_name: `v${stableVersion}`, draft: false }]), {
            status: 200,
          });
    });

    const first = yield* Effect.result(service.get({ spec: "latest" }));
    expect(Result.isFailure(first)).toBe(true);
    expect(yield* service.get({ spec: "latest" })).toEqual({ version: stableVersion });
    expect(calls).toBe(2);
  }),
);
