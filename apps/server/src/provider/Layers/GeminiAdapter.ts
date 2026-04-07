/**
 * GeminiAdapterLive - Live implementation for the Gemini provider adapter.
 *
 * Wraps `@google/generative-ai` SDK behind the generic provider adapter
 * contract and emits canonical runtime events.
 *
 * @module GeminiAdapterLive
 */
import {
  GoogleGenerativeAI,
  type Content,
  type GenerativeModel,
} from "@google/generative-ai";
import {
  EventId,
  type ProviderRuntimeEvent,
  type ProviderSession,
  RuntimeItemId,
  ThreadId,
  TurnId,
} from "@t3tools/contracts";
import { DateTime, Effect, Layer, Queue, Random, Stream } from "effect";

import {
  ProviderAdapterRequestError,
  ProviderAdapterSessionClosedError,
  ProviderAdapterSessionNotFoundError,
  ProviderAdapterValidationError,
  type ProviderAdapterError,
} from "../Errors.ts";
import { GeminiAdapter, type GeminiAdapterShape } from "../Services/GeminiAdapter.ts";
import type { ProviderThreadSnapshot, ProviderThreadTurnSnapshot } from "../Services/ProviderAdapter.ts";
import { ServerSettingsService } from "../../serverSettings.ts";

const PROVIDER = "gemini" as const;

interface GeminiSessionContext {
  session: ProviderSession;
  readonly conversationHistory: Content[];
  readonly turns: Array<{ id: TurnId; items: Array<unknown> }>;
  abortController: AbortController | undefined;
  stopped: boolean;
}

const makeGeminiAdapter = Effect.fn("makeGeminiAdapter")(function* () {
  const serverSettings = yield* ServerSettingsService;
  const sessions = new Map<ThreadId, GeminiSessionContext>();
  const runtimeEventQueue = yield* Queue.unbounded<ProviderRuntimeEvent>();

  // ---------------------------------------------------------------------------
  // Event helpers (matching ClaudeAdapter patterns)
  // ---------------------------------------------------------------------------
  const nowIso = Effect.map(DateTime.now, DateTime.formatIso);
  const nextEventId = Effect.map(Random.nextUUIDv4, (id) => EventId.makeUnsafe(id));
  const makeEventStamp = () => Effect.all({ eventId: nextEventId, createdAt: nowIso });

  const offerRuntimeEvent = (event: ProviderRuntimeEvent): Effect.Effect<void> =>
    Queue.offer(runtimeEventQueue, event).pipe(Effect.asVoid);

  function getModel(apiKey: string, modelId: string): GenerativeModel {
    const genai = new GoogleGenerativeAI(apiKey);
    return genai.getGenerativeModel({ model: modelId });
  }

  const requireSession = (
    threadId: ThreadId,
  ): Effect.Effect<GeminiSessionContext, ProviderAdapterError> => {
    const context = sessions.get(threadId);
    if (!context) {
      return Effect.fail(
        new ProviderAdapterSessionNotFoundError({ provider: PROVIDER, threadId }),
      );
    }
    if (context.stopped || context.session.status === "closed") {
      return Effect.fail(
        new ProviderAdapterSessionClosedError({ provider: PROVIDER, threadId }),
      );
    }
    return Effect.succeed(context);
  };

  // ---------------------------------------------------------------------------
  // startSession
  // ---------------------------------------------------------------------------
  const startSession: GeminiAdapterShape["startSession"] = Effect.fn("startSession")(
    function* (input) {
      if (input.provider !== undefined && input.provider !== PROVIDER) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "startSession",
          issue: `Expected provider '${PROVIDER}' but received '${input.provider}'.`,
        });
      }

      const createdAt = yield* nowIso;
      const threadId = input.threadId;
      const modelId =
        input.modelSelection?.provider === "gemini"
          ? input.modelSelection.model
          : "gemini-2.5-flash";

      const session: ProviderSession = {
        provider: PROVIDER,
        status: "ready",
        runtimeMode: input.runtimeMode,
        threadId,
        model: modelId,
        createdAt,
        updatedAt: createdAt,
      };

      const context: GeminiSessionContext = {
        session,
        conversationHistory: [],
        turns: [],
        abortController: undefined,
        stopped: false,
      };

      sessions.set(threadId, context);

      const stamp = yield* makeEventStamp();
      yield* offerRuntimeEvent({
        type: "session.started",
        eventId: stamp.eventId,
        provider: PROVIDER,
        threadId,
        createdAt: stamp.createdAt,
        payload: {},
        providerRefs: {},
      } as ProviderRuntimeEvent);

      return session;
    },
  );

  // ---------------------------------------------------------------------------
  // sendTurn
  // ---------------------------------------------------------------------------
  const sendTurn: GeminiAdapterShape["sendTurn"] = Effect.fn("sendTurn")(function* (input) {
    const context = yield* requireSession(input.threadId);
    const settings = yield* serverSettings.getSettings.pipe(
      Effect.mapError(
        (error) =>
          new ProviderAdapterRequestError({
            provider: PROVIDER,
            method: "sendTurn",
            detail: `Failed to read settings: ${error}`,
          }),
      ),
    );
    const geminiSettings = settings.providers.gemini;

    if (!geminiSettings.apiKey) {
      return yield* new ProviderAdapterRequestError({
        provider: PROVIDER,
        method: "sendTurn",
        detail: "Gemini API key is not configured.",
      });
    }

    const modelSelection =
      input.modelSelection?.provider === "gemini" ? input.modelSelection : undefined;
    const modelId = modelSelection?.model ?? context.session.model ?? "gemini-2.5-flash";
    const turnId = TurnId.makeUnsafe(yield* Random.nextUUIDv4);
    const abortController = new AbortController();
    context.abortController = abortController;

    const updatedAt = yield* nowIso;
    context.session = {
      ...context.session,
      status: "running",
      activeTurnId: turnId,
      model: modelId,
      updatedAt,
    };

    // Emit turn.started
    const turnStartedStamp = yield* makeEventStamp();
    yield* offerRuntimeEvent({
      type: "turn.started",
      eventId: turnStartedStamp.eventId,
      provider: PROVIDER,
      threadId: input.threadId,
      createdAt: turnStartedStamp.createdAt,
      turnId,
      payload: { model: modelId },
      providerRefs: {},
    } as ProviderRuntimeEvent);

    // Run the Gemini API call in a detached fiber
    const threadId = input.threadId;
    const userText = input.input ?? "";

    yield* Effect.gen(function* () {
      const model = getModel(geminiSettings.apiKey, modelId);

      // Add user message to history
      if (userText) {
        context.conversationHistory.push({
          role: "user",
          parts: [{ text: userText }],
        });
      }

      const itemId = RuntimeItemId.makeUnsafe(
        `gemini-item-${Date.now()}-${Math.random().toString(36).slice(2)}`,
      );

      // Start the streaming request
      const result = yield* Effect.tryPromise({
        try: () => model.generateContentStream({ contents: context.conversationHistory }),
        catch: (cause) =>
          new ProviderAdapterRequestError({
            provider: PROVIDER,
            method: "sendTurn",
            detail: cause instanceof Error ? cause.message : String(cause),
          }),
      });

      // Process stream chunks
      let fullText = "";
      const iterator = result.stream[Symbol.asyncIterator]();
      let done = false;

      while (!done && !abortController.signal.aborted) {
        const next = yield* Effect.tryPromise({
          try: () => iterator.next(),
          catch: (cause) =>
            new ProviderAdapterRequestError({
              provider: PROVIDER,
              method: "sendTurn/stream",
              detail: cause instanceof Error ? cause.message : String(cause),
            }),
        });

        if (next.done) {
          done = true;
          break;
        }

        const text = next.value.text();
        if (text) {
          fullText += text;
          const deltaStamp = yield* makeEventStamp();
          yield* offerRuntimeEvent({
            type: "content.delta",
            eventId: deltaStamp.eventId,
            provider: PROVIDER,
            createdAt: deltaStamp.createdAt,
            threadId,
            turnId,
            itemId,
            payload: {
              streamKind: "assistant_text" as const,
              delta: text,
            },
            providerRefs: {},
          } as ProviderRuntimeEvent);
        }
      }

      // Add assistant response to history
      if (fullText) {
        context.conversationHistory.push({
          role: "model",
          parts: [{ text: fullText }],
        });
      }

      context.turns.push({ id: turnId, items: [] });

      // Emit turn.completed
      const completedStamp = yield* makeEventStamp();
      yield* offerRuntimeEvent({
        type: "turn.completed",
        eventId: completedStamp.eventId,
        provider: PROVIDER,
        createdAt: completedStamp.createdAt,
        threadId,
        turnId,
        payload: { state: "completed" as const },
        providerRefs: {},
      } as ProviderRuntimeEvent);

      const now = yield* nowIso;
      context.session = {
        ...context.session,
        status: "ready",
        activeTurnId: undefined,
        updatedAt: now,
      };
    }).pipe(
      Effect.catch((error) =>
        Effect.gen(function* () {
          if (abortController.signal.aborted) return;
          const message = error instanceof Error ? error.message : String(error);
          const errorStamp = yield* makeEventStamp();
          yield* offerRuntimeEvent({
            type: "turn.completed",
            eventId: errorStamp.eventId,
            provider: PROVIDER,
            createdAt: errorStamp.createdAt,
            threadId,
            turnId,
            payload: {
              state: "failed" as const,
              errorMessage: message,
            },
            providerRefs: {},
          } as ProviderRuntimeEvent);

          const now = yield* nowIso;
          context.session = {
            ...context.session,
            status: "ready",
            activeTurnId: undefined,
            lastError: message,
            updatedAt: now,
          };
        }),
      ),
      Effect.ensuring(Effect.sync(() => { context.abortController = undefined; })),
      Effect.ignoreCause({ log: true }),
      Effect.forkDetach,
    );

    return {
      threadId: input.threadId,
      turnId,
    };
  });

  // ---------------------------------------------------------------------------
  // interruptTurn
  // ---------------------------------------------------------------------------
  const interruptTurn: GeminiAdapterShape["interruptTurn"] = Effect.fn("interruptTurn")(
    function* (threadId) {
      const context = yield* requireSession(threadId);
      context.abortController?.abort();
      context.abortController = undefined;

      const now = yield* nowIso;
      context.session = {
        ...context.session,
        status: "ready",
        activeTurnId: undefined,
        updatedAt: now,
      };

      const stamp = yield* makeEventStamp();
      yield* offerRuntimeEvent({
        type: "turn.aborted",
        eventId: stamp.eventId,
        provider: PROVIDER,
        threadId,
        createdAt: stamp.createdAt,
        payload: { reason: "User interrupted" },
        providerRefs: {},
      } as ProviderRuntimeEvent);
    },
  );

  // ---------------------------------------------------------------------------
  // stopSession
  // ---------------------------------------------------------------------------
  const stopSession: GeminiAdapterShape["stopSession"] = Effect.fn("stopSession")(
    function* (threadId) {
      const context = sessions.get(threadId);
      if (!context) return;

      context.abortController?.abort();
      context.stopped = true;

      const now = yield* nowIso;
      context.session = {
        ...context.session,
        status: "closed",
        updatedAt: now,
      };

      const stamp = yield* makeEventStamp();
      yield* offerRuntimeEvent({
        type: "session.exited",
        eventId: stamp.eventId,
        provider: PROVIDER,
        threadId,
        createdAt: stamp.createdAt,
        payload: { reason: "Session stopped", exitKind: "graceful" as const },
        providerRefs: {},
      } as ProviderRuntimeEvent);

      sessions.delete(threadId);
    },
  );

  // ---------------------------------------------------------------------------
  // readThread / rollbackThread
  // ---------------------------------------------------------------------------
  const readThread: GeminiAdapterShape["readThread"] = Effect.fn("readThread")(
    function* (threadId) {
      const context = yield* requireSession(threadId);
      return {
        threadId,
        turns: context.turns.map(
          (t): ProviderThreadTurnSnapshot => ({
            id: t.id,
            items: t.items,
          }),
        ),
      } satisfies ProviderThreadSnapshot;
    },
  );

  const rollbackThread: GeminiAdapterShape["rollbackThread"] = Effect.fn("rollbackThread")(
    function* (threadId, numTurns) {
      const context = yield* requireSession(threadId);
      const pairsToRemove = Math.min(numTurns, context.turns.length);
      for (let i = 0; i < pairsToRemove; i++) {
        context.turns.pop();
        // Each turn corresponds to a user+model pair in conversation history
        context.conversationHistory.pop(); // model
        context.conversationHistory.pop(); // user
      }
      return {
        threadId,
        turns: context.turns.map(
          (t): ProviderThreadTurnSnapshot => ({
            id: t.id,
            items: t.items,
          }),
        ),
      } satisfies ProviderThreadSnapshot;
    },
  );

  // ---------------------------------------------------------------------------
  // No-ops for features Gemini doesn't support
  // ---------------------------------------------------------------------------
  const respondToRequest: GeminiAdapterShape["respondToRequest"] = Effect.fn("respondToRequest")(
    function* (_threadId, _requestId, _decision) {
      // Gemini does not use interactive approval requests
    },
  );

  const respondToUserInput: GeminiAdapterShape["respondToUserInput"] = Effect.fn(
    "respondToUserInput",
  )(function* (_threadId, _requestId, _answers) {
    // Gemini does not use interactive user input
  });

  // ---------------------------------------------------------------------------
  // Session queries
  // ---------------------------------------------------------------------------
  const listSessions: GeminiAdapterShape["listSessions"] = () =>
    Effect.succeed(
      Array.from(sessions.values())
        .filter((ctx) => !ctx.stopped)
        .map((ctx) => ctx.session),
    );

  const hasSession: GeminiAdapterShape["hasSession"] = (threadId) =>
    Effect.succeed(sessions.has(threadId) && !sessions.get(threadId)!.stopped);

  const stopAll: GeminiAdapterShape["stopAll"] = Effect.fn("stopAll")(function* () {
    for (const threadId of Array.from(sessions.keys())) {
      yield* stopSession(threadId);
    }
  });

  return {
    provider: PROVIDER,
    capabilities: {
      sessionModelSwitch: "in-session",
    },
    startSession,
    sendTurn,
    interruptTurn,
    readThread,
    rollbackThread,
    respondToRequest,
    respondToUserInput,
    stopSession,
    listSessions,
    hasSession,
    stopAll,
    get streamEvents() {
      return Stream.fromQueue(runtimeEventQueue);
    },
  } satisfies GeminiAdapterShape;
});

export const GeminiAdapterLive = Layer.effect(GeminiAdapter, makeGeminiAdapter());
