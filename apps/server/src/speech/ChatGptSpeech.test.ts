import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import { DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import { describe, expect } from "vite-plus/test";

import * as ServerSettings from "../serverSettings.ts";
import * as ChatGptSpeech from "./ChatGptSpeech.ts";
import * as SpeechModelStore from "./SpeechModelStore.ts";
import * as SpeechService from "./SpeechService.ts";

class FakeSocket implements ChatGptSpeech.DictationSocket {
  readyState = 0;
  readonly sent: Array<Record<string, unknown>> = [];
  closed = false;
  onopen: ((event: unknown) => void) | null = null;
  onmessage: ((event: { readonly data: unknown }) => void) | null = null;
  onerror: ((event: unknown) => void) | null = null;
  onclose: ((event: { readonly code?: number; readonly reason?: string }) => void) | null = null;

  send(data: string) {
    this.sent.push(JSON.parse(data) as Record<string, unknown>);
  }
  close() {
    this.closed = true;
  }
  open() {
    this.readyState = 1;
    this.onopen?.({});
  }
  receive(message: object) {
    this.onmessage?.({ data: JSON.stringify(message) });
  }
}

const floatBytes = (samples: ReadonlyArray<number>) =>
  new Uint8Array(new Float32Array(samples).buffer);

// A token shaped like a JWT; its payload is not a real credential.
const fakeJwt = (claims: object) =>
  `e30.${Buffer.from(JSON.stringify(claims)).toString("base64url")}.c2ln`;

describe("audio", () => {
  it("resamples 16 kHz to 24 kHz: three samples out for every two in", () => {
    const resampler = new ChatGptSpeech.StreamingResampler();
    // The last output position of a chunk waits for the next chunk's first sample.
    expect(resampler.push(new Float32Array(16_000)).length).toBe(23_999);
    expect(resampler.push(new Float32Array(16_000)).length).toBe(24_000);
  });

  it("interpolates linearly and stays continuous across chunk boundaries", () => {
    const ramp = Float32Array.from({ length: 32 }, (_, index) => index / 32);
    const whole = new ChatGptSpeech.StreamingResampler().push(ramp);
    const chunked = new ChatGptSpeech.StreamingResampler();
    const parts = [ramp.subarray(0, 5), ramp.subarray(5, 17), ramp.subarray(17)].flatMap((part) => [
      ...chunked.push(part),
    ]);
    expect(parts.length).toBe(whole.length);
    parts.forEach((value, index) => expect(value).toBeCloseTo(whole[index]!, 6));
    // Output sample 1 sits two thirds of the way from input 0 to input 1.
    expect(whole[1]).toBeCloseTo((2 / 3) * (1 / 32), 6);
  });

  it("converts float samples to clamped little-endian PCM16", () => {
    const bytes = ChatGptSpeech.floatToPcm16(new Float32Array([0, 1, -1, 2, -2, 0.5]));
    const view = new DataView(bytes.buffer);
    expect([0, 1, 2, 3, 4, 5].map((index) => view.getInt16(index * 2, true))).toEqual([
      0, 32767, -32768, 32767, -32768, 16384,
    ]);
  });

  it("turns client PCM (16 kHz Float32) into 24 kHz PCM16 and wraps it as WAV", () => {
    const pcm16 = ChatGptSpeech.clientPcmToChatGptPcm16(floatBytes(new Array(1600).fill(0.1)));
    expect(pcm16.byteLength).toBe(2399 * 2);
    const wav = ChatGptSpeech.wavFile(pcm16);
    const view = new DataView(wav.buffer);
    expect(Buffer.from(wav.subarray(0, 4)).toString()).toBe("RIFF");
    expect(view.getUint32(24, true)).toBe(24_000);
    expect(view.getUint32(40, true)).toBe(pcm16.byteLength);
  });
});

describe("protocol", () => {
  it("sends the token as a sub-protocol, as chatgpt.com does", () => {
    expect(ChatGptSpeech.chatGptDictationProtocols("abc")).toEqual([
      "chatgpt-dictation",
      "openai-bearer.abc",
    ]);
  });

  it("passes up to 300 unique terms as a speaking-exercise context", () => {
    expect(ChatGptSpeech.chatGptDictationContext([" ", ""])).toBeUndefined();
    const context = ChatGptSpeech.chatGptDictationContext([
      "T3 Code",
      "Effect",
      "T3 Code",
      ...Array.from({ length: 400 }, (_, index) => `term${index}`),
    ])!;
    expect(context.kind).toBe("speaking_exercise");
    expect(context.target_words).toHaveLength(300);
    expect(context.target_words.slice(0, 2)).toEqual(["T3 Code", "Effect"]);
    expect(context.expected_phrase.startsWith("T3 Code, Effect, term0")).toBe(true);
  });

  it("frames session.start for 24 kHz PCM16 with server VAD", () => {
    const start = ChatGptSpeech.chatGptSessionStart({
      sessionId: "s",
      attemptId: "a",
      terms: ["retivow"],
    });
    expect(start).toMatchObject({
      type: "session.start",
      dictation_session_id: "s",
      attempt_id: "a",
      config: {
        language: null,
        input_audio_format: "pcm16",
        sample_rate_hz: 24_000,
        num_channels: 1,
        transcript_delivery_mode: "segment",
        context: { kind: "speaking_exercise", target_words: ["retivow"] },
      },
    });
  });

  it("queues frames until the socket opens, then streams segments and finals", async () => {
    const socket = new FakeSocket();
    const session = new ChatGptSpeech.ChatGptDictationSession(
      socket,
      ChatGptSpeech.chatGptSessionStart({ sessionId: "s", attemptId: "a", terms: [] }),
    );
    session.append(new Uint8Array([1, 0, 2, 0]));
    expect(socket.sent).toEqual([]);
    socket.open();
    expect(socket.sent.map((message) => message.type)).toEqual(["session.start", "audio.append"]);
    expect(socket.sent[1]!.audio).toBe(Buffer.from([1, 0, 2, 0]).toString("base64"));

    socket.receive({ type: "transcript.segment", utterance_id: "u1", revision: 1, text: "hel" });
    expect(session.text()).toEqual({ committed: "", tentative: "hel" });
    // An older guess never replaces a newer one.
    socket.receive({ type: "transcript.segment", utterance_id: "u1", revision: 0, text: "h" });
    socket.receive({ type: "transcript.final", utterance_id: "u1", revision: 2, text: "hello" });
    socket.receive({ type: "transcript.segment", utterance_id: "u2", revision: 1, text: "wor" });
    expect(session.text()).toEqual({ committed: "hello ", tentative: "wor" });
    expect(session.revision).toBe(3);

    const finished = session.finish();
    expect(socket.sent.slice(-2).map((message) => message.type)).toEqual([
      "audio.append",
      "session.close",
    ]);
    socket.receive({ type: "transcript.final", utterance_id: "u2", revision: 2, text: "world" });
    socket.receive({ type: "session.updated", session: { status: "closed" } });
    await expect(finished).resolves.toBe("hello world");
  });

  it("fails a session whose utterance ChatGPT gave up on", async () => {
    const socket = new FakeSocket();
    const session = new ChatGptSpeech.ChatGptDictationSession(
      socket,
      ChatGptSpeech.chatGptSessionStart({ sessionId: "s", attemptId: "a", terms: [] }),
    );
    socket.open();
    const finished = session.finish();
    socket.receive({ type: "transcript.failed", error: { message: "asr failed" } });
    socket.receive({ type: "session.updated", session: { status: "closed" } });
    await expect(finished).rejects.toMatchObject({ reason: "asr failed" });
  });
});

describe("token", () => {
  it("reads a token from JSON credentials or a raw JWT", () => {
    const token = fakeJwt({ exp: 2_000_000_000 });
    expect(ChatGptSpeech.parseChatGptToken(JSON.stringify({ a: token, ua: "x" }))).toBe(token);
    expect(ChatGptSpeech.parseChatGptToken(JSON.stringify({ accessToken: token }))).toBe(token);
    expect(ChatGptSpeech.parseChatGptToken(`  ${token}\n`)).toBe(token);
    expect(ChatGptSpeech.parseChatGptToken("{not json")).toBeNull();
    expect(ChatGptSpeech.parseChatGptToken("hello world")).toBeNull();
    expect(ChatGptSpeech.chatGptTokenExpiresAt(token)).toBe(2_000_000_000_000);
  });

  it("re-reads the credentials file on every use, so a renewed token is picked up", async () => {
    let contents = JSON.stringify({ a: fakeJwt({ n: 1 }) });
    const readFile = async () => contents;
    const config = { credsFile: "creds.json" };
    expect(await ChatGptSpeech.loadChatGptToken(config, readFile)).toBe(fakeJwt({ n: 1 }));
    contents = JSON.stringify({ a: fakeJwt({ n: 2 }) });
    expect(await ChatGptSpeech.loadChatGptToken(config, readFile)).toBe(fakeJwt({ n: 2 }));
    await expect(
      ChatGptSpeech.loadChatGptToken({ credsFile: "x" }, async () => "{}"),
    ).rejects.toMatchObject({ _tag: "ChatGptSpeechError" });
  });

  it("is configured only from its own variables, with an optional proxy", () => {
    expect(ChatGptSpeech.chatGptSpeechConfigFromEnv({ HTTPS_PROXY: "http://p:1" })).toBeNull();
    expect(
      ChatGptSpeech.chatGptSpeechConfigFromEnv({
        RETIVOW_CHATGPT_CREDS_FILE: "/creds.json",
        HTTPS_PROXY: "http://p:1",
      }),
    ).toEqual({ token: undefined, credsFile: "/creds.json", proxy: "http://p:1" });
    expect(
      ChatGptSpeech.chatGptSpeechConfigFromEnv({
        RETIVOW_CHATGPT_TOKEN: "t",
        RETIVOW_CHATGPT_PROXY: "http://q:2",
        HTTPS_PROXY: "http://p:1",
      }),
    ).toMatchObject({ token: "t", proxy: "http://q:2" });
  });
});

// ---------------------------------------------------------------------------------------------
// SpeechService wiring

const token = fakeJwt({ exp: 2_000_000_000 });

function fakeTransport(fileText = "from file") {
  const sockets: Array<{ socket: FakeSocket; token: string }> = [];
  const uploads: Array<{ url: string; init: RequestInit }> = [];
  const transport: ChatGptSpeech.ChatGptTransport = {
    openSocket: (accessToken) => {
      const socket = new FakeSocket();
      sockets.push({ socket, token: accessToken });
      queueMicrotask(() => socket.open());
      return socket;
    },
    fetch: async (url, init) => {
      uploads.push({ url, init });
      return Response.json({ text: fileText });
    },
  };
  return { transport, sockets, uploads };
}

const store = Layer.succeed(
  SpeechModelStore.SpeechModelStore,
  SpeechModelStore.SpeechModelStore.of({
    isReady: () => Effect.succeed(false),
    installedPath: () => Effect.undefined,
    download: () => Effect.die("no downloads here"),
    link: () => Effect.succeed([]),
    linkedFrom: () => Effect.undefined,
    remove: () => Effect.void,
  }),
);

const speechLayer = (chatgpt: Layer.Layer<ChatGptSpeech.ChatGptSpeech>) =>
  SpeechService.layer.pipe(
    Layer.provide(store),
    Layer.provide(chatgpt),
    Layer.provideMerge(ServerSettings.layerTest()),
    Layer.provide(NodeServices.layer),
  );

describe("SpeechService with ChatGPT dictation", () => {
  it.effect("reports a ready streaming engine without any local model", () => {
    const { transport } = fakeTransport();
    return Effect.gen(function* () {
      const speech = yield* SpeechService.SpeechService;
      const status = yield* speech.status;
      expect(status).toMatchObject({
        supported: true,
        state: "ready",
        modelId: ChatGptSpeech.CHATGPT_SPEECH_MODEL_ID,
        supportsStreaming: true,
        supportsBufferedStreaming: true,
      });
      if (status.supported) {
        expect(status.languages?.length).toBeGreaterThan(1);
        expect(status.languages).toContain("ru");
        expect(status.languages).toContain("en");
      }
      const { models } = yield* speech.models(false);
      expect(models[0]).toMatchObject({
        id: ChatGptSpeech.CHATGPT_SPEECH_MODEL_ID,
        active: true,
        state: "installed",
      });
      const displayNames = new Intl.DisplayNames(["en"], { type: "language" });
      expect(models[0]!.languages.length).toBeGreaterThan(1);
      for (const code of models[0]!.languages) {
        expect(displayNames.of(code)).toBeTruthy();
      }
      expect(models.slice(1).every((model) => !model.active)).toBe(true);
      yield* speech.prepareModel;
      yield* speech.unloadModel();
    }).pipe(Effect.provide(speechLayer(ChatGptSpeech.layerTest({ token }, transport))));
  });

  it.effect("transcribes a buffered recording through the file endpoint as 24 kHz WAV", () => {
    const { transport, uploads } = fakeTransport("hello uh world");
    return Effect.gen(function* () {
      const speech = yield* SpeechService.SpeechService;
      const text = yield* speech.transcribe(floatBytes(new Array(1600).fill(0.2)), {
        ...DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS,
        speechCustomWords: [{ term: "World", aliases: ["world"] }],
      });
      expect(text).toBe("hello World");
      expect(uploads).toHaveLength(1);
      expect(uploads[0]!.url).toBe(ChatGptSpeech.CHATGPT_TRANSCRIBE_URL);
      expect(new Headers(uploads[0]!.init.headers).get("authorization")).toBe(`Bearer ${token}`);
      const form = yield* Effect.promise(() =>
        new Response(uploads[0]!.init.body as Uint8Array<ArrayBuffer>, {
          headers: new Headers(uploads[0]!.init.headers),
        }).formData(),
      );
      const file = form.get("file") as File;
      expect(file.name).toBe("audio.wav");
      expect(file.type).toBe("audio/wav");
      expect(file.size).toBe(44 + 2399 * 2);
      expect(
        (yield* Effect.flip(
          speech.transcribe(new Uint8Array(3), DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS),
        ))._tag,
      ).toBe("SpeechInvalidAudioError");
    }).pipe(Effect.provide(speechLayer(ChatGptSpeech.layerTest({ token }, transport))));
  });

  it.effect("streams resampled audio to the dictation socket and finishes with its text", () => {
    const { transport, sockets, uploads } = fakeTransport();
    return Effect.gen(function* () {
      const speech = yield* SpeechService.SpeechService;
      yield* Effect.gen(function* () {
        const stream = yield* speech.startStream({
          ...DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS,
          speechCustomWords: [{ term: "retivow", aliases: [] }],
        });
        expect(yield* speech.status).toMatchObject({ state: "transcribing" });
        yield* Effect.promise(() => Promise.resolve());
        const { socket, token: used } = sockets[0]!;
        expect(used).toBe(token);
        expect(socket.sent[0]).toMatchObject({
          type: "session.start",
          config: { context: { target_words: ["retivow"] } },
        });
        yield* stream.feed(floatBytes(new Array(1600).fill(0.1)));
        const appended = socket.sent.at(-1)!;
        expect(appended.type).toBe("audio.append");
        expect(Buffer.from(appended.audio as string, "base64").byteLength).toBe(2399 * 2);
        socket.receive({ type: "transcript.segment", utterance_id: "u", revision: 1, text: "hi" });
        expect(yield* stream.feed(floatBytes([0.1, 0.1]))).toEqual({
          revision: 1,
          text: { committed: "", tentative: "hi" },
        });
        const finishing = yield* Effect.forkChild(stream.finish);
        while (!socket.sent.some((message) => message.type === "session.close"))
          yield* Effect.promise(() => new Promise((resolve) => setImmediate(resolve)));
        socket.receive({
          type: "transcript.final",
          utterance_id: "u",
          revision: 2,
          text: "hi there",
        });
        socket.receive({ type: "session.updated", session: { status: "closed" } });
        expect(yield* Fiber.join(finishing)).toBe("hi there");
        expect(uploads).toHaveLength(0);
      }).pipe(Effect.scoped);
      expect(yield* speech.status).toMatchObject({ state: "ready" });
    }).pipe(Effect.provide(speechLayer(ChatGptSpeech.layerTest({ token }, transport))));
  });

  it.effect("falls back to the file endpoint when the live stream fails", () => {
    const { transport, sockets, uploads } = fakeTransport("recovered text");
    return Effect.gen(function* () {
      const speech = yield* SpeechService.SpeechService;
      const text = yield* Effect.gen(function* () {
        const stream = yield* speech.startStream(DEFAULT_SPEECH_TRANSCRIPTION_OPTIONS);
        yield* Effect.promise(() => Promise.resolve());
        yield* stream.feed(floatBytes(new Array(1600).fill(0.1)));
        sockets[0]!.socket.receive({
          type: "session.error",
          fatal: true,
          error: { message: "boom" },
        });
        return yield* stream.finish;
      }).pipe(Effect.scoped);
      expect(text).toBe("recovered text");
      expect(uploads).toHaveLength(1);
    }).pipe(Effect.provide(speechLayer(ChatGptSpeech.layerTest({ token }, transport))));
  });

  it.effect("leaves the local engine in charge when ChatGPT is not configured", () =>
    Effect.gen(function* () {
      const speech = yield* SpeechService.SpeechService;
      const status = yield* speech.status;
      if (status.supported) expect(status.modelId).not.toBe(ChatGptSpeech.CHATGPT_SPEECH_MODEL_ID);
    }).pipe(Effect.provide(speechLayer(ChatGptSpeech.layerTest(null)))),
  );
});
