import type { SpeechTranscriptionOptions } from "@t3tools/contracts/speech";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { cloudSpeechLanguages, effectiveSpeechLanguage } from "@t3tools/shared/speech";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import { applySpeechAliases, speechRecognitionWords } from "./customWords.ts";
import { removeSpeechFillerWords } from "./fillerWords.ts";

export const EXTERNAL_SPEECH_MODEL_ID = "retivow/external";
const EXTERNAL_SPEECH_DEFAULT_NAME = "External speech";
const EXTERNAL_SPEECH_DEFAULT_MODEL = "whisper-1";

export const EXTERNAL_SPEECH_URL_ENV = "RETIVOW_SPEECH_URL";
const EXTERNAL_SPEECH_TOKEN_ENV = "RETIVOW_SPEECH_TOKEN";
export const EXTERNAL_SPEECH_TOKEN_FILE_ENV = "RETIVOW_SPEECH_TOKEN_FILE";
export const EXTERNAL_SPEECH_MODEL_ENV = "RETIVOW_SPEECH_MODEL";
export const EXTERNAL_SPEECH_NAME_ENV = "RETIVOW_SPEECH_NAME";

const INPUT_SAMPLE_RATE = 16_000;
const REQUEST_TIMEOUT_MS = 60_000;

export class ExternalSpeechError extends Schema.TaggedError<ExternalSpeechError>()(
  "ExternalSpeechError",
  {
    message: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

export interface ExternalSpeechStream {
  readonly feed: (pcmBytes: Uint8Array) => {
    readonly revision: number;
    readonly text: { readonly committed: string; readonly tentative: string } | null;
  };
  readonly finish: () => Promise<string>;
  readonly close: () => void;
}

export class ExternalSpeech extends Context.Service<
  ExternalSpeech,
  {
    readonly configured: boolean;
    readonly name: string;
    readonly transcribe: (
      pcmBytes: Uint8Array,
      options: SpeechTranscriptionOptions,
    ) => Effect.Effect<string, ExternalSpeechError>;
    readonly startStream: (
      options: SpeechTranscriptionOptions,
    ) => Effect.Effect<ExternalSpeechStream, ExternalSpeechError>;
  }
>()("t3/speech/ExternalSpeech") {}

export function encodePcmFloat32AsWav16k(pcmBytes: Uint8Array): Uint8Array {
  const sampleCount = Math.floor(pcmBytes.byteLength / Float32Array.BYTES_PER_ELEMENT);
  const input = new DataView(pcmBytes.buffer, pcmBytes.byteOffset, pcmBytes.byteLength);
  const dataBytes = sampleCount * 2;
  const buffer = new ArrayBuffer(44 + dataBytes);
  const view = new DataView(buffer);
  const writeTag = (offset: number, value: string) => {
    for (let i = 0; i < value.length; i += 1) {
      view.setUint8(offset + i, value.charCodeAt(i));
    }
  };
  writeTag(0, "RIFF");
  view.setUint32(4, 36 + dataBytes, true);
  writeTag(8, "WAVE");
  writeTag(12, "fmt ");
  view.setUint32(16, 16, true);
  view.setUint16(20, 1, true);
  view.setUint16(22, 1, true);
  view.setUint32(24, INPUT_SAMPLE_RATE, true);
  view.setUint32(28, INPUT_SAMPLE_RATE * 2, true);
  view.setUint16(32, 2, true);
  view.setUint16(34, 16, true);
  writeTag(36, "data");
  view.setUint32(40, dataBytes, true);
  for (let i = 0; i < sampleCount; i += 1) {
    const raw = input.getFloat32(i * 4, true);
    const clamped = Number.isFinite(raw) ? Math.max(-1, Math.min(1, raw)) : 0;
    const pcm16 = clamped < 0 ? Math.round(clamped * 32768) : Math.round(clamped * 32767);
    view.setInt16(44 + i * 2, Math.max(-32768, Math.min(32767, pcm16)), true);
  }
  return new Uint8Array(buffer);
}

function extractTokenFromFileContent(raw: string): string | undefined {
  const trimmed = raw.trim();
  if (!trimmed) return undefined;
  if (trimmed.startsWith("{")) {
    try {
      const parsed = JSON.parse(trimmed) as Record<string, unknown>;
      for (const key of ["token", "accessToken", "apiKey", "a"]) {
        const value = parsed[key];
        if (typeof value === "string" && value.trim().length > 0) {
          return value.trim();
        }
      }
    } catch {
      return undefined;
    }
    return undefined;
  }
  return trimmed;
}

const ResponseTextSchema = Schema.Struct({
  text: Schema.String,
});
const decodeResponseText = Schema.decodeUnknownOption(Schema.fromJsonString(ResponseTextSchema));

function parseTranscriptBody(body: string): string {
  const decoded = decodeResponseText(body);
  if (decoded._tag === "Some") return decoded.value.text;
  return body.trim();
}

function postProcessTranscript(
  raw: string,
  options: SpeechTranscriptionOptions,
  language: string,
): string {
  const aliased = applySpeechAliases(raw, options.speechCustomWords);
  const cleaned = options.speechRemoveFillerWords
    ? removeSpeechFillerWords(
        aliased,
        language === "auto" ? undefined : language,
        options.speechCorrectionWord,
      )
    : aliased;
  return cleaned.trim();
}

export const make = Effect.fn("ExternalSpeech.make")(function* () {
  const env = yield* HostProcess.Environment;
  const fs = yield* FileSystem.FileSystem;
  const http = yield* HttpClient.HttpClient;

  const endpointUrl = env[EXTERNAL_SPEECH_URL_ENV]?.trim() || undefined;
  const inlineToken = env[EXTERNAL_SPEECH_TOKEN_ENV]?.trim() || undefined;
  const tokenFile = env[EXTERNAL_SPEECH_TOKEN_FILE_ENV]?.trim() || undefined;
  const modelName = env[EXTERNAL_SPEECH_MODEL_ENV]?.trim() || EXTERNAL_SPEECH_DEFAULT_MODEL;
  const displayName = env[EXTERNAL_SPEECH_NAME_ENV]?.trim() || EXTERNAL_SPEECH_DEFAULT_NAME;

  const resolveToken = Effect.fn("ExternalSpeech.resolveToken")(function* () {
    if (tokenFile) {
      const raw = yield* fs.readFileString(tokenFile).pipe(
        Effect.mapError(
          (cause) =>
            new ExternalSpeechError({
              message: `Failed to read ${EXTERNAL_SPEECH_TOKEN_FILE_ENV}.`,
              cause,
            }),
        ),
      );
      return extractTokenFromFileContent(raw);
    }
    return inlineToken;
  });

  const transcribe = Effect.fn("ExternalSpeech.transcribe")(function* (
    pcmBytes: Uint8Array,
    options: SpeechTranscriptionOptions,
  ) {
    if (!endpointUrl) {
      return yield* new ExternalSpeechError({
        message: `${EXTERNAL_SPEECH_URL_ENV} is not configured.`,
      });
    }
    const token = yield* resolveToken();
    const language = effectiveSpeechLanguage(cloudSpeechLanguages, options.speechLanguage);
    const words = speechRecognitionWords(
      options.speechHints,
      options.speechCustomWords.map(({ term }) => term),
    );
    const wav = encodePcmFloat32AsWav16k(pcmBytes);
    const wavCopy = new Uint8Array(wav.byteLength);
    wavCopy.set(wav);
    const form = new FormData();
    form.set("model", modelName);
    if (language !== "auto") form.set("language", language);
    if (words.length > 0) form.set("prompt", words.join(", "));
    form.set("file", new Blob([wavCopy], { type: "audio/wav" }), "dictation.wav");

    let request = HttpClientRequest.post(endpointUrl).pipe(HttpClientRequest.bodyFormData(form));
    if (token) {
      request = HttpClientRequest.setHeader(request, "Authorization", `Bearer ${token}`);
    }

    const response = yield* http.execute(request).pipe(
      Effect.provideService(HttpClient.TracerPropagationEnabled, false),
      Effect.timeout(REQUEST_TIMEOUT_MS),
      Effect.mapError(
        (cause) =>
          new ExternalSpeechError({
            message: "External speech provider request failed.",
            cause,
          }),
      ),
    );
    if (response.status < 200 || response.status >= 300) {
      const detail = yield* response.text.pipe(Effect.orElseSucceed(() => ""));
      return yield* new ExternalSpeechError({
        message: `External speech provider returned HTTP ${response.status}${detail ? `: ${detail.slice(0, 200)}` : ""}.`,
      });
    }
    const body = yield* response.text.pipe(
      Effect.mapError(
        (cause) =>
          new ExternalSpeechError({
            message: "Failed to read external speech provider response.",
            cause,
          }),
      ),
    );
    return postProcessTranscript(parseTranscriptBody(body), options, language);
  });

  const startStream = Effect.fn("ExternalSpeech.startStream")(function* (
    options: SpeechTranscriptionOptions,
  ) {
    if (!endpointUrl) {
      return yield* new ExternalSpeechError({
        message: `${EXTERNAL_SPEECH_URL_ENV} is not configured.`,
      });
    }
    const chunks: Uint8Array[] = [];
    let closed = false;
    const services = yield* Effect.context<never>();
    const runPromise = Effect.runPromiseWith(services);
    const stream: ExternalSpeechStream = {
      feed: (pcmBytes: Uint8Array) => {
        if (!closed && pcmBytes.byteLength > 0) {
          chunks.push(new Uint8Array(pcmBytes));
        }
        return { revision: 0, text: null };
      },
      finish: async () => {
        if (closed || chunks.length === 0) return "";
        const total = chunks.reduce((sum, chunk) => sum + chunk.byteLength, 0);
        const combined = new Uint8Array(total);
        let offset = 0;
        for (const chunk of chunks) {
          combined.set(chunk, offset);
          offset += chunk.byteLength;
        }
        chunks.length = 0;
        return runPromise(transcribe(combined, options));
      },
      close: () => {
        closed = true;
        chunks.length = 0;
      },
    };
    return stream;
  });

  return ExternalSpeech.of({
    configured: endpointUrl !== undefined,
    name: displayName,
    transcribe,
    startStream,
  });
});

export const layer = Layer.effect(ExternalSpeech, make()).pipe(
  Layer.provide(FetchHttpClient.layer),
);
