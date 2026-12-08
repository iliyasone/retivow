# retivow

retivow is a fork of [T3 Code](https://github.com/pingdotgg/t3code) focused on server-side
extensions (plus Retivow branding in `apps/web`). Its wire protocol is the same as T3 Code v0.1.14,
so unmodified T3 Code desktop, web and mobile clients connect to it as to any T3 Code server.

retivow is not affiliated with or endorsed by the T3 Code team. T3 Code's name and logo belong to
their owners (see [TRADEMARK.md](TRADEMARK.md)).

It adds two features.

## 1. Hidden orchestrator

One persistent thread watches the other threads in the background. Clients do not see it while it is
hidden.

- **Hidden by default.** The server leaves the orchestrator thread out of the shell stream, the HTTP
  shell snapshot and the older-settled pages. An unmodified client has no row for it.
- **Surfaces only when needed.** When the orchestrator has something to tell the user, it appends one
  message to its thread. The server makes the thread an Active thread anchored at the current time,
  so it shows at the top of the Active list. Connected clients get it as a normal live thread update.
- **Hides again.** When the user settles the thread, or the orchestrator calls
  `retivow_orchestrator_hide`, the thread leaves every client again. A later run on the thread does
  not bring it back. Only a new message from the orchestrator does.
- **Other threads are not affected.** Only the orchestrator thread is filtered.

Which thread is the orchestrator, and whether it is surfaced, is server state in the
`retivow_hidden_orchestrator` table. It is not a thread field.

### Ways to surface and hide it

| Way                                                               | Surface                                                 | Hide                        | Status                        |
| ----------------------------------------------------------------- | ------------------------------------------------------- | --------------------------- | ----------------------------- |
| MCP tool (the orchestrator's own agent, or an outside MCP client) | `retivow_orchestrator_speak`                            | `retivow_orchestrator_hide` | `retivow_orchestrator_status` |
| CLI on the server machine                                         | `t3 orchestrator speak "<message>" [--title "<title>"]` | `t3 orchestrator hide`      | `t3 orchestrator status`      |

Agents in normal threads do not see these tools. The CLI uses the same tools through the running
server's `/mcp` endpoint.

### Background checks (optional)

With `RETIVOW_ORCHESTRATOR_WATCH=1`, the server collects the top-level threads that finish a turn and
sends them to the orchestrator thread in batches. The orchestrator's agent reads those threads with
the normal T3 tools. It calls `retivow_orchestrator_speak` only when something needs the user, and
otherwise hides again. These runs use the orchestrator's provider and cost tokens, so watching is off
by default.

## 2. ChatGPT dictation as the server's voice engine

The server can transcribe voice input with ChatGPT's own dictation, the protocol chatgpt.com uses in
its message box. The server does not need a local speech model, a GPU or a supported platform.

- `GET /api/voice/status` reports a ready engine (`chatgpt/dictation`) with streaming support.
- Live dictation (`/ws/voice`): the server resamples the client's 16 kHz Float32 PCM to the 24 kHz
  PCM16 that ChatGPT expects, and streams it to
  `wss://chatgpt.com/backend-api/dictation/stream`. The token goes as the `openai-bearer.<token>`
  sub-protocol. Partial text goes back to the client while the user speaks.
- If the live stream fails, the server sends the whole recording to
  `https://chatgpt.com/backend-api/transcribe` as a WAV file.
- Buffered transcription (`POST /api/voice/transcribe`) uses the file endpoint.
- Custom words and the project hint go to ChatGPT as recognition context (up to 300 terms). The
  server applies custom-word aliases and filler-word removal, as for local models.

This is not a public OpenAI API. It uses the access token of a signed-in ChatGPT account and can
change without notice.

## Configuration

All settings are environment variables of the server process. Nothing is stored in the repository.

| Variable                                      | Meaning                                                                                                                                               |
| --------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `RETIVOW_CHATGPT_TOKEN`                       | A ChatGPT access token.                                                                                                                               |
| `RETIVOW_CHATGPT_CREDS_FILE`                  | A file with the token: JSON with `a` or `accessToken`, or the raw token. The server reads it for every recording, so a renewed token is used at once. |
| `RETIVOW_CHATGPT_PROXY`                       | HTTP proxy for ChatGPT requests. Falls back to `HTTPS_PROXY`.                                                                                         |
| `RETIVOW_ORCHESTRATOR_WATCH`                  | `1` turns on background checks.                                                                                                                       |
| `RETIVOW_ORCHESTRATOR_WATCH_DEBOUNCE_SECONDS` | How long finished turns collect before one check (default 60).                                                                                        |
| `RETIVOW_ORCHESTRATOR_MODEL`                  | `<provider instance>:<model>` for the orchestrator thread. Default: the server's default model.                                                       |

Without a ChatGPT token the server uses T3 Code's own speech engines, unchanged.

## Build and run

```sh
vp i
vp run build            # web client + server
T3CODE_HOME=~/.retivow RETIVOW_CHATGPT_CREDS_FILE=~/chatgpt-creds.json \
  node apps/server/dist/bin.mjs serve --port 3779 --host 127.0.0.1 --no-browser
```

To build only the server, run `vp pack` in `apps/server` and put a T3 Code web build of the same
version in `apps/server/dist/client`.

Use a `T3CODE_HOME` of its own. Do not point retivow at the data directory of another running
T3 Code server.

## Connect an unmodified T3 Code client

1. Make the server reachable over HTTPS, for example with a tunnel or a reverse proxy.
2. On the server machine, make a pairing code:
   `T3CODE_HOME=~/.retivow node apps/server/dist/bin.mjs pair --ttl 24h`
3. In the T3 Code app, add a remote environment with the server's URL and the pairing code.

When opened through Retivow's own web UI, any reachable `full-access` linked environments
configured on the server are automatically paired into the browser once (using standard
`peerLink.pairClient` one-time credentials), so a freshly paired browser sees all linked machines
without typing extra pairing codes.

## Tests

```sh
cd apps/server
vp test run src/retivow src/speech
```

- `src/retivow/HiddenOrchestrator.test.ts`: hidden by default, surfaces with one message on top,
  hides on settle and on hide, other threads not affected.
- `src/retivow/HiddenOrchestrator.wire.test.ts`: the shell snapshot that clients load.
- `src/speech/ChatGptSpeech.test.ts`: resampling, protocol framing and sub-protocols, token files,
  and the speech service wiring (stream, file fallback, status).

## Where the code is

- `apps/server/src/retivow/`: the hidden orchestrator service and its visibility rules.
- `apps/server/src/ws.ts`, `apps/server/src/orchestration-v2/http.ts`: the filters on the shell
  stream and snapshots.
- `apps/server/src/mcp/toolkits/retivow/`, `apps/server/src/cli/orchestrator.ts`: the MCP tools and
  the CLI.
- `apps/server/src/speech/ChatGptSpeech.ts`: the ChatGPT dictation engine.
- `apps/server/src/speech/SpeechService.ts`: routes status, streaming and buffered transcription to
  it when it is configured.
