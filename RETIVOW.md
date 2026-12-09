# retivow

retivow is a fork of [T3 Code](https://github.com/pingdotgg/t3code) with its own GitHub Releases
(nightly and stable desktop installers plus CLI server archives) and server/web extensions focused
on user attention. Its wire protocol stays compatible with T3 Code clients.

retivow is not affiliated with or endorsed by the T3 Code team. T3 Code's name and logo belong to
their owners (see [TRADEMARK.md](TRADEMARK.md)).

## 1. Agent-owned attention, self-naming, and Background shelf

Running threads stay in **Active** by default instead of folding automatically into a Working
shelf. Every thread's agent controls its own attention state and initial title:

- **Self-naming on turn 1.** External automatic title generation is skipped for initial user
  messages. Instead, the starting agent chooses a short 2-word title and decides whether the task
  needs live attention or should run in the background.
- **Attention MCP tools (loaded up front).**
  - `retivow_background({ title?, reason? })`: moves the thread into the **Background** section
    (releasing the user's attention) and optionally renames it.
  - `retivow_attention({ title?, reason? })`: keeps or returns the thread to **Active** (unsettling
    or unsnoozing it if needed) and optionally renames it.
- **Background section.** Toggleable in **Settings → General → Background section** (defaults on).
  Only explicitly backgrounded threads appear under **Background** (unless pinned, snoozed, or
  settled, which take precedence). Backgrounded threads return to **Active** automatically when
  their run finishes or opens a blocking user request (approval, question, secret, link, or
  handoff), or anytime the agent calls `retivow_attention` or the user clicks Bring to Active. Both
  directions are available from sidebar row hover controls.

State is stored in the `retivow_thread_attention` SQLite table and streamed live over
`retivow.attention.subscribe`.

## 2. Hidden orchestrator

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

## 2. External speech provider

The server can forward voice recordings to any OpenAI-compatible transcription endpoint
(`POST /v1/audio/transcriptions`), such as a Ciao speech server or a self-hosted Whisper service.
The server does not need a local speech model or GPU.

- `GET /api/voice/status` reports a ready engine (`retivow/external`).
- Buffered (`POST /api/voice/transcribe`) and live (`/ws/voice`) voice input are encoded as 16 kHz
  mono PCM16 WAV and posted as `multipart/form-data` with `file`, `model`, optional `language`, and
  optional `prompt` (built from custom words and hints).
- The server applies custom-word aliases and filler-word removal to the returned transcript.

Without `RETIVOW_SPEECH_URL`, the server uses T3 Code's built-in speech engines unchanged.

## Configuration

All settings are environment variables of the server process. Nothing is stored in the repository.

| Variable                                      | Meaning                                                                                                                                    |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `RETIVOW_SPEECH_URL`                          | OpenAI-compatible transcription endpoint URL (for example `http://127.0.0.1:8080/v1/audio/transcriptions`).                                |
| `RETIVOW_SPEECH_TOKEN`                        | Optional Bearer token for the external speech endpoint.                                                                                    |
| `RETIVOW_SPEECH_TOKEN_FILE`                   | Optional path to a file with the Bearer token (plain text or JSON with `token`, `accessToken`, `apiKey`, or `a`); re-read on each request. |
| `RETIVOW_SPEECH_MODEL`                        | Model field sent to the endpoint (default `whisper-1`).                                                                                    |
| `RETIVOW_SPEECH_NAME`                         | Display label shown in Voice settings (default `External speech`).                                                                         |
| `RETIVOW_ORCHESTRATOR_WATCH`                  | `1` turns on background checks.                                                                                                            |
| `RETIVOW_ORCHESTRATOR_WATCH_DEBOUNCE_SECONDS` | How long finished turns collect before one check (default 60).                                                                             |
| `RETIVOW_ORCHESTRATOR_MODEL`                  | `<provider instance>:<model>` for the orchestrator thread. Default: the server's default model.                                            |

## Releases and updates

retivow uses the same release pipeline as T3 Code (`.github/workflows/release.yml`):

- **Nightly**: scheduled checks on `main` (minimum 6-hour gap when new commits land) or manual
  `workflow_dispatch` with `channel: nightly`.
- **Stable**: git tag `v*.*.*` or manual `workflow_dispatch` with `channel: stable` (ships the
  commit from the latest published nightly).
- **Preview**: manual `workflow_dispatch` with `channel: preview` from any branch.

Desktop auto-updates, `t3 update`, and install scripts pull from `iliyasone/retivow` GitHub
Releases.

## Tests

```sh
cd apps/server
vp test run src/retivow src/speech
```

## Where the code is

- `apps/server/src/retivow/`: the hidden orchestrator service and its visibility rules.
- `apps/server/src/ws.ts`, `apps/server/src/orchestration-v2/http.ts`: the filters on the shell
  stream and snapshots.
- `apps/server/src/mcp/toolkits/retivow/`, `apps/server/src/cli/orchestrator.ts`: the MCP tools and
  the CLI.
- `apps/server/src/speech/ExternalSpeech.ts`, `apps/server/src/speech/SpeechService.ts`: external
  speech provider wiring.
