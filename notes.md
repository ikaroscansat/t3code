# Phase 1 — Codebase Orientation Notes

## 1. Framework
**Electron + React** desktop app. NOT Tauri.
- Main entry: `apps/desktop/src/main.ts` (Electron main process)
- Web UI: `apps/web/` (React, served by Electron)
- Server: `apps/server/` (Node.js backend, runs alongside Electron)
- Package manager: **bun** (`"packageManager": "bun@1.3.9"` in root package.json)

## 2. Message Flow
1. `apps/web/src/components/ChatView.tsx` — User submits message
2. `apps/web/src/nativeApi.ts` — Calls `api.orchestration.dispatchCommand("thread.turn.start")`
3. `apps/web/src/wsNativeApi.ts` — Routes via WebSocket RPC to server
4. `apps/server/src/ws.ts` — Receives command via WsRpcGroup
5. `apps/server/src/orchestration/Layers/OrchestrationEngine.ts` — Validates, stores event
6. `apps/server/src/orchestration/Layers/ProviderCommandReactor.ts` — Reacts to turn-start, routes to provider adapter
7. `apps/server/src/provider/Layers/{CodexAdapter|ClaudeAdapter}.ts` — Provider-specific session/streaming
8. Provider runtime events stream back via `ProviderRuntimeIngestion` → WebSocket push → React state update

## 3. Provider Interface
**`ProviderAdapterShape<TError>`** at `apps/server/src/provider/Services/ProviderAdapter.ts`

Key methods: `startSession`, `sendTurn`, `interruptTurn`, `respondToRequest`, `respondToUserInput`, `stopSession`, `listSessions`, `hasSession`, `readThread`, `rollbackThread`, `stopAll`, `streamEvents`

Each provider has:
- **Service tag** (Effect Context.Tag): `Services/{Codex|Claude}Adapter.ts`
- **Layer implementation**: `Layers/{Codex|Claude}Adapter.ts`
- **Provider snapshot service**: `Services/{Codex|Claude}Provider.ts` (extends `ServerProviderShape`)
- **Provider snapshot layer**: `Layers/{Codex|Claude}Provider.ts` (health checks, model lists)

## 4. API Key Loading
- **Codex**: Uses CLI binary (`codex`), auth managed by `codex login`. Binary path configurable in settings.
- **Claude**: Uses CLI binary (`claude`), auth via `claude auth login` or API key. Uses `@anthropic-ai/claude-agent-sdk`.
- **Settings persisted** to `~/.t3/userdata/settings.json` (via `ServerSettingsService`)
- No direct env var API keys — providers authenticate through their CLI tools

## 5. Data Model (packages/contracts/src/orchestration.ts)
- **ProviderKind**: `"codex" | "claudeAgent"` (Schema.Literals)
- **ModelSelection**: Union of CodexModelSelection | ClaudeModelSelection
- **OrchestrationThread**: id, projectId, title, modelSelection, messages[], activities[], checkpoints[], session
- **OrchestrationMessage**: id, role, text, attachments, turnId, streaming, timestamps
- **OrchestrationLatestTurn**: turnId, state, timestamps, assistantMessageId

## 6. Model Selector
**`apps/web/src/components/chat/ProviderModelPicker.tsx`**
- Groups models by provider via `PROVIDER_OPTIONS` from `session-logic.ts`
- Provider icons: OpenAI, ClaudeAI, CursorIcon (+ Gemini icon exists but listed as "coming soon")
- Gemini icon already defined in `apps/web/src/components/Icons.tsx`

## 7. Settings
**`apps/web/src/components/settings/SettingsPanels.tsx`** (large file)
- Per-provider: enabled toggle, binary path, custom models
- No direct API key input (CLI tools handle auth)

## 8. What Needs to Change for Gemini
Since Gemini has no CLI binary equivalent, the Gemini adapter will call the `@google/generative-ai` SDK directly with an API key. This means:
- GeminiSettings needs an `apiKey` field (unlike Codex/Claude which use CLI auth)
- GeminiAdapter calls the API directly (no child process spawning)
- GeminiProvider checks API key validity for health status
- UI needs API key input for Gemini in Settings
