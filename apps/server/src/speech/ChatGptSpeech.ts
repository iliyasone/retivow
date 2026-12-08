/**
 * ChatGPT's own dictation as a speech engine for this server (retivow).
 *
 * chatgpt.com transcribes its composer's microphone over a WebSocket that takes the access token
 * of a signed-in ChatGPT account. This is not a public API: the protocol below is what the web
 * app sends. Clients stream 16 kHz Float32 PCM to this server as for any local model; the server
 * resamples it to the 24 kHz PCM16 ChatGPT expects and forwards it. A live session that fails
 * falls back to the file endpoint with the whole recording, as chatgpt.com does.
 */
// @effect-diagnostics-next-line nodeBuiltinImport:off - read on every recording so a renewed token is picked up.
import * as NodeFs from "node:fs/promises";
import * as NodeModule from "node:module";
// @effect-diagnostics-next-line nodeBuiltinImport:off - ids for the upstream protocol only.
import * as NodeCrypto from "node:crypto";

import type { SpeechTranscriptionOptions } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import type * as Undici from "undici";

import { applySpeechAliases, speechRecognitionWords } from "./customWords.ts";
import { removeSpeechFillerWords } from "./fillerWords.ts";

export const CHATGPT_DICTATION_URL =
  "wss://chatgpt.com/backend-api/dictation/stream?client_type=web&dictation_surface=composer";
export const CHATGPT_TRANSCRIBE_URL = "https://chatgpt.com/backend-api/transcribe";
export const CHATGPT_ORIGIN = "https://chatgpt.com";
export const CHATGPT_SAMPLE_RATE = 24_000;
export const CLIENT_SAMPLE_RATE = 16_000;
/** The model id clients see while ChatGPT dictation is this server's speech engine. */
export const CHATGPT_SPEECH_MODEL_ID = "chatgpt/dictation";
export const CHATGPT_SPEECH_MODEL_NAME = "ChatGPT dictation";
const MAX_CONTEXT_TERMS = 300;
/** chatgpt.com ends a dictation with this much silence before session.close. */
const TAIL_MS = 250;
const FINISH_TIMEOUT_MS = 30_000;
const FILE_TIMEOUT_MS = 120_000;

export class ChatGptSpeechError extends Schema.TaggedError<ChatGptSpeechError>()(
  "ChatGptSpeechError",
  { reason: Schema.String },
) {
  override get message(): string {
    return `ChatGPT dictation failed: ${this.reason}`;
  }
}

// ---------------------------------------------------------------------------------------------
// Configuration and token

export interface ChatGptSpeechConfig {
  readonly token?: string | undefined;
  readonly credsFile?: string | undefined;
  readonly proxy?: string | undefined;
}

/** Reads the ChatGPT speech configuration from the environment; null when none is set. */
export function chatGptSpeechConfigFromEnv(
  env: Readonly<Record<string, string | undefined>>,
): ChatGptSpeechConfig | null {
  const token = env.RETIVOW_CHATGPT_TOKEN?.trim() || undefined;
  const credsFile = env.RETIVOW_CHATGPT_CREDS_FILE?.trim() || undefined;
  if (!token && !credsFile) return null;
  const proxy =
    env.RETIVOW_CHATGPT_PROXY?.trim() ||
    env.HTTPS_PROXY?.trim() ||
    env.https_proxy?.trim() ||
    undefined;
  return { token, credsFile, proxy };
}

/**
 * The access token in a credentials file: a JSON object with `a`, `accessToken` or `token`, or
 * the raw token itself. Null when the text holds none.
 */
export function parseChatGptToken(raw: string): string | null {
  const text = raw.trim();
  if (!text) return null;
  if (text.startsWith("{")) {
    try {
      const value = JSON.parse(text) as Record<string, unknown>;
      for (const key of ["a", "accessToken", "access_token", "token"]) {
        const candidate = value[key];
        if (typeof candidate === "string" && candidate.trim()) return candidate.trim();
      }
    } catch {
      return null;
    }
    return null;
  }
  return /^[\w-]+\.[\w-]+\.[\w-]+$/.test(text) ? text : null;
}

/** When a token (a JWT) expires, in epoch milliseconds; null for anything else. */
export function chatGptTokenExpiresAt(token: string): number | null {
  try {
    const part = token.split(".")[1];
    if (!part) return null;
    const claims = JSON.parse(Buffer.from(part, "base64url").toString("utf8")) as {
      exp?: unknown;
    };
    return typeof claims.exp === "number" ? claims.exp * 1000 : null;
  } catch {
    return null;
  }
}

/** The token to use now. A credentials file is read on every use, so a renewed token is picked up. */
export async function loadChatGptToken(
  config: ChatGptSpeechConfig,
  readFile: (path: string) => Promise<string> = (path) => NodeFs.readFile(path, "utf8"),
): Promise<string> {
  if (config.token) {
    const token = parseChatGptToken(config.token);
    if (token) return token;
  }
  if (config.credsFile) {
    const token = parseChatGptToken(await readFile(config.credsFile));
    if (token) return token;
  }
  throw new ChatGptSpeechError({ reason: "no ChatGPT access token is configured" });
}

// ---------------------------------------------------------------------------------------------
// Audio

/**
 * Linear-interpolation resampler that keeps its position across chunks, so streamed audio is
 * resampled without clicks at chunk boundaries.
 */
export class StreamingResampler {
  private readonly step: number;
  private position = 0;
  private previous: number | null = null;

  constructor(fromRate = CLIENT_SAMPLE_RATE, toRate = CHATGPT_SAMPLE_RATE) {
    this.step = fromRate / toRate;
  }

  push(input: Float32Array): Float32Array {
    const length = input.length;
    if (length === 0) return new Float32Array(0);
    const at = (index: number) => (index < 0 ? (this.previous ?? input[0]!) : input[index]!);
    const capacity = Math.ceil((length + 1) / this.step) + 1;
    const output = new Float32Array(capacity);
    let count = 0;
    while (this.position <= length - 1) {
      const index = Math.floor(this.position);
      const fraction = this.position - index;
      const a = at(index);
      const b = fraction === 0 ? a : at(index + 1);
      output[count++] = a + (b - a) * fraction;
      this.position += this.step;
    }
    this.position -= length;
    this.previous = input[length - 1]!;
    return output.subarray(0, count);
  }
}

/** Float samples in [-1, 1] as little-endian signed 16-bit PCM bytes. */
export function floatToPcm16(samples: Float32Array): Uint8Array {
  const bytes = new Uint8Array(samples.length * 2);
  const view = new DataView(bytes.buffer);
  for (let index = 0; index < samples.length; index++) {
    const sample = Math.max(-1, Math.min(1, samples[index]!));
    view.setInt16(index * 2, Math.round(sample < 0 ? sample * 32768 : sample * 32767), true);
  }
  return bytes;
}

/** 16 kHz Float32 PCM bytes (the wire format of T3 Code clients) as 24 kHz PCM16 bytes. */
export function clientPcmToChatGptPcm16(pcmBytes: Uint8Array): Uint8Array {
  const samples = new Float32Array(Uint8Array.from(pcmBytes).buffer);
  return floatToPcm16(new StreamingResampler().push(samples));
}

/** A mono 16-bit WAV file around PCM bytes. */
export function wavFile(pcm16: Uint8Array, sampleRate = CHATGPT_SAMPLE_RATE): Uint8Array {
  const out = new Uint8Array(44 + pcm16.byteLength);
  const view = new DataView(out.buffer);
  const ascii = (at: number, text: string) => {
    for (let index = 0; index < text.length; index++)
      view.setUint8(at + index, text.charCodeAt(index));
  };
  ascii(0, "RIFF");
  view.setUint32(4, 36 + pcm16.byteLength, true);
  ascii(8, "WAVE");
  ascii(12, "fmt ");
  view.setUint32(16, 16, true);
  view.setUint16(20, 1, true);
  view.setUint16(22, 1, true);
  view.setUint32(24, sampleRate, true);
  view.setUint32(28, sampleRate * 2, true);
  view.setUint16(32, 2, true);
  view.setUint16(34, 16, true);
  ascii(36, "data");
  view.setUint32(40, pcm16.byteLength, true);
  out.set(pcm16, 44);
  return out;
}

// ---------------------------------------------------------------------------------------------
// Protocol

/** The token goes as a sub-protocol of the socket, as chatgpt.com sends it. */
export function chatGptDictationProtocols(token: string): string[] {
  return ["chatgpt-dictation", `openai-bearer.${token}`];
}

/**
 * Terms as session.start's context. The field is chatgpt.com's speaking practice ("say this
 * phrase"), the only way its dictation takes words; recognition leans toward them.
 */
export function chatGptDictationContext(
  terms: ReadonlyArray<string>,
): { kind: "speaking_exercise"; expected_phrase: string; target_words: string[] } | undefined {
  const words = [
    ...new Set(terms.map((term) => term.trim()).filter((term) => term && term.length <= 120)),
  ].slice(0, MAX_CONTEXT_TERMS);
  return words.length
    ? { kind: "speaking_exercise", expected_phrase: words.join(", "), target_words: words }
    : undefined;
}

export function chatGptSessionStart(input: {
  readonly sessionId: string;
  readonly attemptId: string;
  readonly terms: ReadonlyArray<string>;
}) {
  const context = chatGptDictationContext(input.terms);
  return {
    type: "session.start",
    dictation_session_id: input.sessionId,
    attempt_id: input.attemptId,
    config: {
      language: null,
      ...(context ? { context } : {}),
      input_audio_format: "pcm16",
      sample_rate_hz: CHATGPT_SAMPLE_RATE,
      num_channels: 1,
      max_buffer_size_bytes: 4_194_304,
      max_utterance_duration_ms: 30_000,
      session_ttl_ms: 300_000,
      provider_mode: "streaming_sse",
      transcript_delivery_mode: "segment",
      vad: { type: "server_vad", threshold: 0.5, prefix_padding_ms: 300, silence_duration_ms: 500 },
    },
  };
}

/** What the socket needs: the subset of a WHATWG WebSocket this session uses. */
export interface DictationSocket {
  readonly readyState: number;
  send(data: string): void;
  close(): void;
  onopen: ((event: unknown) => void) | null;
  onmessage: ((event: { readonly data: unknown }) => void) | null;
  onerror: ((event: unknown) => void) | null;
  onclose: ((event: { readonly code?: number; readonly reason?: string }) => void) | null;
}

interface Utterance {
  readonly revision: number;
  readonly text: string;
  readonly final: boolean;
}

export interface DictationText {
  readonly committed: string;
  readonly tentative: string;
}

const OPEN = 1;

/**
 * One ChatGPT dictation stream. session.start configures it, audio goes in as base64 PCM16, and
 * session.close ends it. The server sends each utterance's text as it grows (transcript.segment,
 * a higher revision replacing a lower one), then once more as final (transcript.final). Once
 * session.updated says "closed" after session.close, every final is in.
 */
export class ChatGptDictationSession {
  private readonly queue: string[] = [];
  private readonly utterances = new Map<string, Utterance>();
  private readonly completion = Promise.withResolvers<string>();
  private failure: string | null = null;
  private lost: string | null = null;
  private committedByUs = false;
  private closedByUs = false;
  private completed = false;
  private textRevision = 0;
  private shown = "";

  private readonly socket: DictationSocket;

  constructor(socket: DictationSocket, start: ReturnType<typeof chatGptSessionStart>) {
    this.socket = socket;
    void this.completion.promise.catch(() => undefined);
    socket.onopen = () => {
      for (const message of this.queue.splice(0)) socket.send(message);
    };
    socket.onmessage = (event) => this.handle(String(event.data));
    socket.onerror = (event) =>
      this.fail(
        /\b401\b/.test(String((event as { message?: unknown } | null)?.message))
          ? "ChatGPT refused the access token"
          : "could not reach ChatGPT",
      );
    socket.onclose = (event) => {
      if (!this.closedByUs && !this.completed)
        this.fail(`ChatGPT closed the dictation${event.reason ? `: ${event.reason}` : ""}`);
    };
    this.send(start);
  }

  get failed(): string | null {
    return this.failure;
  }

  get revision(): number {
    return this.textRevision;
  }

  append(pcm16: Uint8Array): void {
    if (pcm16.byteLength === 0 || this.committedByUs) return;
    this.send({ type: "audio.append", audio: Buffer.from(pcm16).toString("base64") });
  }

  /** The text so far: finals in order are committed, the rest is still tentative. */
  text(): DictationText {
    const committed: string[] = [];
    const tentative: string[] = [];
    for (const utterance of this.utterances.values()) {
      const words = utterance.text.trim();
      if (!words) continue;
      (utterance.final && tentative.length === 0 ? committed : tentative).push(words);
    }
    const first = committed.join(" ");
    const rest = tentative.join(" ");
    return { committed: first && rest ? `${first} ` : first, tentative: rest };
  }

  /** Ends the dictation and resolves with its whole text, or rejects when ChatGPT gave up. */
  finish(timeoutMs = FINISH_TIMEOUT_MS): Promise<string> {
    if (!this.committedByUs) {
      this.committedByUs = true;
      this.send({
        type: "audio.append",
        audio: Buffer.alloc((CHATGPT_SAMPLE_RATE * 2 * TAIL_MS) / 1000).toString("base64"),
      });
      this.send({ type: "session.close" });
    }
    // @effect-diagnostics-next-line globalTimers:off - The session is plain Promise code below the Effect service.
    const timer = setTimeout(() => this.fail("ChatGPT did not finish the dictation"), timeoutMs);
    return this.completion.promise.finally(() => clearTimeout(timer));
  }

  close(): void {
    this.closedByUs = true;
    try {
      this.socket.close();
    } catch {
      // Already closed.
    }
  }

  private send(message: object): void {
    const json = JSON.stringify(message);
    if (this.socket.readyState === OPEN) this.socket.send(json);
    else this.queue.push(json);
  }

  private fail(reason: string): void {
    if (this.failure !== null || this.completed) return;
    this.failure = reason;
    this.completion.reject(new ChatGptSpeechError({ reason }));
  }

  private wholeText(): string {
    const { committed, tentative } = this.text();
    return `${committed}${tentative}`.trim();
  }

  private handle(raw: string): void {
    let message: {
      type?: string;
      utterance_id?: string;
      revision?: number;
      text?: string;
      fatal?: boolean;
      error?: { message?: string };
      session?: { status?: string };
    };
    try {
      message = JSON.parse(raw);
    } catch {
      return;
    }
    switch (message.type) {
      case "transcript.segment":
      case "transcript.final": {
        const id = message.utterance_id ?? "";
        const revision = message.revision ?? 0;
        const final = message.type === "transcript.final";
        const previous = this.utterances.get(id);
        // As chatgpt.com: a final replaces anything but a later final; a guess, only an earlier guess.
        if (
          previous &&
          (final
            ? previous.final && revision < previous.revision
            : previous.final || revision < previous.revision)
        )
          return;
        this.utterances.set(id, { revision, text: message.text ?? "", final });
        const shown = this.wholeText();
        if (shown !== this.shown) {
          this.shown = shown;
          this.textRevision += 1;
        }
        break;
      }
      case "transcript.failed":
        this.lost ??= message.error?.message || "ChatGPT could not transcribe part of the audio";
        break;
      case "session.error":
        if (message.fatal) this.fail(message.error?.message || "ChatGPT dictation failed");
        break;
      case "session.updated":
        if (message.session?.status !== "closed") break;
        if (!this.committedByUs) return this.fail("ChatGPT closed the dictation early");
        if (this.lost) return this.fail(this.lost);
        this.completed = true;
        this.completion.resolve(this.wholeText());
        break;
    }
  }
}

// ---------------------------------------------------------------------------------------------
// Transport

// undici is external to the CLI bundle; load it from disk like outboundHttp.ts does.
const requireUndici = NodeModule.createRequire(import.meta.url);
const undici = () => requireUndici("undici") as typeof Undici;

export interface ChatGptTransport {
  readonly openSocket: (token: string) => DictationSocket;
  readonly fetch: (url: string, init: RequestInit) => Promise<Response>;
}

export function makeChatGptTransport(proxy: string | undefined): ChatGptTransport {
  let dispatcher: Undici.Dispatcher | undefined;
  const dispatcherFor = () => {
    if (!proxy) return undefined;
    dispatcher ??= new (undici().ProxyAgent)(proxy);
    return dispatcher;
  };
  return {
    openSocket: (token) =>
      new (undici().WebSocket)(CHATGPT_DICTATION_URL, {
        protocols: chatGptDictationProtocols(token),
        headers: { Origin: CHATGPT_ORIGIN },
        ...(dispatcherFor() ? { dispatcher: dispatcherFor()! } : {}),
      }) as unknown as DictationSocket,
    fetch: (url, init) => {
      const d = dispatcherFor();
      return undici().fetch(url, {
        ...(init as unknown as Undici.RequestInit),
        ...(d ? { dispatcher: d } : {}),
      }) as unknown as Promise<Response>;
    },
  };
}

/**
 * The recording as a multipart upload with one `file` part, as chatgpt.com sends it. Built as
 * bytes: a FormData from one undici copy does not serialize through another copy's fetch.
 */
export function multipartWav(pcm16: Uint8Array): { body: Uint8Array; contentType: string } {
  const boundary = `----retivow${NodeCrypto.randomUUID().replaceAll("-", "")}`;
  const head = Buffer.from(
    `--${boundary}\r\nContent-Disposition: form-data; name="file"; filename="audio.wav"\r\n` +
      `Content-Type: audio/wav\r\n\r\n`,
  );
  const tail = Buffer.from(`\r\n--${boundary}--\r\n`);
  return {
    body: new Uint8Array(Buffer.concat([head, wavFile(pcm16), tail])),
    contentType: `multipart/form-data; boundary=${boundary}`,
  };
}

/** Transcribes a whole recording (24 kHz PCM16) with ChatGPT's file endpoint. */
export async function transcribeChatGptFile(
  transport: Pick<ChatGptTransport, "fetch">,
  token: string,
  pcm16: Uint8Array,
  signal?: AbortSignal,
): Promise<string> {
  const upload = multipartWav(pcm16);
  const response = await transport.fetch(CHATGPT_TRANSCRIBE_URL, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${token}`,
      Origin: CHATGPT_ORIGIN,
      "Content-Type": upload.contentType,
    },
    body: upload.body,
    signal: signal ?? AbortSignal.timeout(FILE_TIMEOUT_MS),
    redirect: "error",
  });
  const body = (await response.json().catch(() => ({}))) as {
    text?: string;
    detail?: string | { message?: string };
  };
  if (!response.ok) {
    const detail = typeof body.detail === "string" ? body.detail : body.detail?.message;
    throw new ChatGptSpeechError({
      reason:
        response.status === 401
          ? "ChatGPT refused the access token"
          : (detail ?? `ChatGPT answered ${response.status}`),
    });
  }
  return (body.text ?? "").trim();
}

// ---------------------------------------------------------------------------------------------
// Service

export interface ChatGptSpeechStream {
  readonly feed: (pcm: Uint8Array) => { revision: number; text: DictationText | null };
  readonly finish: () => Promise<string>;
  readonly close: () => void;
}

function recognitionTerms(options: SpeechTranscriptionOptions): string[] {
  return speechRecognitionWords(
    options.speechHints,
    options.speechCustomWords.map(({ term }) => term),
  );
}

/** What T3 Code's own engines apply to a transcript: custom word aliases and filler removal. */
export function finishChatGptTranscript(text: string, options: SpeechTranscriptionOptions): string {
  const corrected = applySpeechAliases(text, options.speechCustomWords);
  return (
    options.speechRemoveFillerWords
      ? removeSpeechFillerWords(corrected, undefined, options.speechCorrectionWord)
      : corrected
  ).trim();
}

export function makeChatGptSpeechEngine(input: {
  readonly config: ChatGptSpeechConfig;
  readonly transport: ChatGptTransport;
  readonly readFile?: (path: string) => Promise<string>;
}) {
  const token = () => loadChatGptToken(input.config, input.readFile);

  const transcribe = async (pcmFloat32: Uint8Array, options: SpeechTranscriptionOptions) => {
    const text = await transcribeChatGptFile(
      input.transport,
      await token(),
      clientPcmToChatGptPcm16(pcmFloat32),
    );
    return finishChatGptTranscript(text, options);
  };

  const startStream = async (options: SpeechTranscriptionOptions): Promise<ChatGptSpeechStream> => {
    const accessToken = await token();
    const resampler = new StreamingResampler();
    const recorded: Uint8Array[] = [];
    let session: ChatGptDictationSession | null = null;
    try {
      session = new ChatGptDictationSession(
        input.transport.openSocket(accessToken),
        chatGptSessionStart({
          sessionId: NodeCrypto.randomUUID(),
          attemptId: NodeCrypto.randomUUID(),
          terms: recognitionTerms(options),
        }),
      );
    } catch {
      // The file endpoint still takes the recording at the end.
      session = null;
    }
    const fallback = () =>
      transcribeChatGptFile(input.transport, accessToken, Buffer.concat(recorded));
    return {
      feed: (pcm) => {
        const pcm16 = floatToPcm16(resampler.push(new Float32Array(Uint8Array.from(pcm).buffer)));
        recorded.push(pcm16);
        if (session && session.failed === null) session.append(pcm16);
        if (!session) return { revision: 0, text: null };
        const text = session.text();
        return { revision: session.revision, text };
      },
      finish: async () => {
        let text: string;
        try {
          if (!session || session.failed !== null) throw new Error(session?.failed ?? "no socket");
          text = await session.finish();
        } catch {
          text = recorded.length ? await fallback() : "";
        } finally {
          session?.close();
        }
        return finishChatGptTranscript(text, options);
      },
      close: () => session?.close(),
    };
  };

  return { transcribe, startStream };
}

export class ChatGptSpeech extends Context.Service<
  ChatGptSpeech,
  {
    /** True when this server transcribes with a ChatGPT account. */
    readonly configured: boolean;
    readonly transcribe: (
      pcm: Uint8Array,
      options: SpeechTranscriptionOptions,
    ) => Effect.Effect<string, ChatGptSpeechError>;
    readonly startStream: (
      options: SpeechTranscriptionOptions,
    ) => Effect.Effect<ChatGptSpeechStream, ChatGptSpeechError>;
  }
>()("t3/speech/ChatGptSpeech") {}

const isChatGptSpeechError = Schema.is(ChatGptSpeechError);
const toError = (cause: unknown) =>
  isChatGptSpeechError(cause)
    ? cause
    : new ChatGptSpeechError({ reason: cause instanceof Error ? cause.message : String(cause) });

export const make = (config: ChatGptSpeechConfig | null, transport?: ChatGptTransport) => {
  if (config === null) {
    const unconfigured = new ChatGptSpeechError({ reason: "not configured" });
    return ChatGptSpeech.of({
      configured: false,
      transcribe: Effect.fn("ChatGptSpeech.transcribe")(() => Effect.fail(unconfigured)),
      startStream: Effect.fn("ChatGptSpeech.startStream")(() => Effect.fail(unconfigured)),
    });
  }
  const engine = makeChatGptSpeechEngine({
    config,
    transport: transport ?? makeChatGptTransport(config.proxy),
  });
  return ChatGptSpeech.of({
    configured: true,
    transcribe: Effect.fn("ChatGptSpeech.transcribe")((pcm, options) =>
      Effect.tryPromise({ try: () => engine.transcribe(pcm, options), catch: toError }),
    ),
    startStream: Effect.fn("ChatGptSpeech.startStream")((options) =>
      Effect.tryPromise({ try: () => engine.startStream(options), catch: toError }),
    ),
  });
};

/** Configured from RETIVOW_CHATGPT_TOKEN / RETIVOW_CHATGPT_CREDS_FILE / RETIVOW_CHATGPT_PROXY. */
export const layer = Layer.sync(ChatGptSpeech, () =>
  // oxlint-disable-next-line t3code/no-global-process-runtime -- Read once at startup, like other server env switches.
  make(chatGptSpeechConfigFromEnv(process.env)),
);

export const layerTest = (
  config: ChatGptSpeechConfig | null,
  transport?: ChatGptTransport,
): Layer.Layer<ChatGptSpeech> => Layer.succeed(ChatGptSpeech, make(config, transport));
