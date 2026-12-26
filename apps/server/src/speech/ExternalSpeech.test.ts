import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import type { SpeechTranscriptionOptions } from "@t3tools/contracts/speech";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import * as ExternalSpeech from "./ExternalSpeech.ts";

const defaultOptions: SpeechTranscriptionOptions = {
  speechLanguage: "en",
  speechTranslateToEnglish: false,
  speechRemoveFillerWords: true,
  speechSilenceFiltering: true,
  speechCustomWords: [{ term: "Retivow", aliases: ["retivo"] }],
  speechHints: ["T3 Code"],
};

function samplePcm(): Uint8Array {
  const samples = new Float32Array([0, 0.5, -0.5, 1.0, -1.0]);
  return new Uint8Array(samples.buffer);
}

it.effect("encodes 16 kHz Float32 PCM as a mono PCM16 WAV file", () =>
  Effect.sync(() => {
    const wav = ExternalSpeech.encodePcmFloat32AsWav16k(samplePcm());
    expect(wav.byteLength).toBe(44 + 5 * 2);
    expect(new TextDecoder().decode(wav.subarray(0, 4))).toBe("RIFF");
    expect(new TextDecoder().decode(wav.subarray(8, 12))).toBe("WAVE");
    const view = new DataView(wav.buffer, wav.byteOffset, wav.byteLength);
    expect(view.getUint32(24, true)).toBe(16_000);
    expect(view.getUint16(34, true)).toBe(16);
    expect(view.getInt16(44, true)).toBe(0);
    expect(view.getInt16(46, true)).toBe(16384);
    expect(view.getInt16(48, true)).toBe(-16384);
  }),
);

it.effect("posts multipart WAV audio to the configured endpoint and applies post-processing", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const dir = yield* fs.makeTempDirectoryScoped({ prefix: "retivow-ext-speech-" });
    const tokenFile = path.join(dir, "token.json");
    yield* fs.writeFileString(tokenFile, JSON.stringify({ token: "secret-123" }));

    let seenUrl = "";
    let seenAuth: string | undefined;
    const service = yield* ExternalSpeech.make().pipe(
      Effect.provideService(HostProcess.Environment, {
        [ExternalSpeech.EXTERNAL_SPEECH_URL_ENV]:
          "https://speech.example.test/v1/audio/transcriptions",
        [ExternalSpeech.EXTERNAL_SPEECH_TOKEN_FILE_ENV]: tokenFile,
        [ExternalSpeech.EXTERNAL_SPEECH_MODEL_ENV]: "ciao-stt",
        [ExternalSpeech.EXTERNAL_SPEECH_NAME_ENV]: "Ciao",
      }),
      Effect.provideService(
        HttpClient.HttpClient,
        HttpClient.make((request) => {
          seenUrl = request.url;
          seenAuth = request.headers["authorization"];
          return Effect.succeed(
            HttpClientResponse.fromWeb(
              request,
              new Response(JSON.stringify({ text: "um hello retivo" }), { status: 200 }),
            ),
          );
        }),
      ),
    );

    expect(service.configured).toBe(true);
    expect(service.name).toBe("Ciao");
    const text = yield* service.transcribe(samplePcm(), defaultOptions);
    expect(seenUrl).toBe("https://speech.example.test/v1/audio/transcriptions");
    expect(seenAuth).toBe("Bearer secret-123");
    expect(text).toBe("hello Retivow");
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("stays unconfigured when RETIVOW_SPEECH_URL is unset", () =>
  Effect.gen(function* () {
    const service = yield* ExternalSpeech.make().pipe(
      Effect.provideService(HostProcess.Environment, {}),
      Effect.provideService(
        HttpClient.HttpClient,
        HttpClient.make(() => Effect.die("should not call HTTP")),
      ),
    );
    expect(service.configured).toBe(false);
  }).pipe(Effect.provide(NodeServices.layer)),
);
