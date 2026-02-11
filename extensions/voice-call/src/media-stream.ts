/**
 * Media Stream Handler
 *
 * Handles bidirectional audio streaming between telephony providers and AI services.
 * - Receives mu-law audio from provider via WebSocket
 * - Forwards to OpenAI Realtime STT for transcription
 * - Sends TTS audio back to provider
 *
 * Supports multiple providers (Twilio, Telnyx) via the MediaStreamProtocol interface.
 */

import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import { WebSocket, WebSocketServer } from "ws";
import type {
  OpenAIRealtimeSTTProvider,
  RealtimeSTTSession,
} from "./providers/stt-openai-realtime.js";

// ---------------------------------------------------------------------------
// Provider-agnostic protocol interface
// ---------------------------------------------------------------------------

/**
 * Normalized incoming media stream message.
 */
export type MediaStreamMessage =
  | { event: "connected" }
  | { event: "start"; streamId: string; callId: string }
  | { event: "media"; payload: string }
  | { event: "stop" }
  | { event: "mark"; name: string }
  | { event: "dtmf"; digit: string }
  | { event: "error"; detail: string };

/**
 * Protocol adapter for provider-specific WebSocket message formats.
 */
export interface MediaStreamProtocol {
  /** Parse a raw JSON message into a normalized MediaStreamMessage. */
  parseMessage(raw: unknown): MediaStreamMessage | null;
  /** Format an outgoing audio payload message. */
  formatAudioMessage(streamId: string, base64Audio: string): unknown;
  /** Format a mark message. */
  formatMarkMessage(streamId: string, name: string): unknown;
  /** Format a clear-audio message. */
  formatClearMessage(streamId: string): unknown;
}

/**
 * Twilio media stream protocol.
 */
export const TwilioProtocol: MediaStreamProtocol = {
  parseMessage(raw: unknown): MediaStreamMessage | null {
    const msg = raw as TwilioMediaMessage;
    switch (msg.event) {
      case "connected":
        return { event: "connected" };
      case "start":
        return {
          event: "start",
          streamId: msg.streamSid || "",
          callId: msg.start?.callSid || "",
        };
      case "media":
        return { event: "media", payload: msg.media?.payload || "" };
      case "stop":
        return { event: "stop" };
      case "mark":
        return { event: "mark", name: msg.mark?.name || "" };
      default:
        return null;
    }
  },
  formatAudioMessage(streamId: string, base64Audio: string) {
    return { event: "media", streamSid: streamId, media: { payload: base64Audio } };
  },
  formatMarkMessage(streamId: string, name: string) {
    return { event: "mark", streamSid: streamId, mark: { name } };
  },
  formatClearMessage(streamId: string) {
    return { event: "clear", streamSid: streamId };
  },
};

/**
 * Telnyx media stream protocol.
 */
export const TelnyxProtocol: MediaStreamProtocol = {
  parseMessage(raw: unknown): MediaStreamMessage | null {
    const msg = raw as TelnyxMediaMessage;
    switch (msg.event) {
      case "connected":
        return { event: "connected" };
      case "start":
        return {
          event: "start",
          streamId: msg.stream_id || "",
          callId: msg.start?.call_control_id || "",
        };
      case "media":
        return { event: "media", payload: msg.media?.payload || "" };
      case "stop":
        return { event: "stop" };
      case "mark":
        return { event: "mark", name: msg.mark?.name || "" };
      case "dtmf":
        return { event: "dtmf", digit: msg.dtmf?.digit || "" };
      case "error":
        return { event: "error", detail: msg.payload?.detail || "unknown error" };
      default:
        return null;
    }
  },
  formatAudioMessage(_streamId: string, base64Audio: string) {
    return { event: "media", media: { payload: base64Audio } };
  },
  formatMarkMessage(_streamId: string, name: string) {
    return { event: "mark", mark: { name } };
  },
  formatClearMessage(_streamId: string) {
    return { event: "clear" };
  },
};

/**
 * Configuration for the media stream handler.
 */
export interface MediaStreamConfig {
  /** STT provider for transcription */
  sttProvider: OpenAIRealtimeSTTProvider;
  /** Protocol adapter for the telephony provider (defaults to Twilio) */
  protocol?: MediaStreamProtocol;
  /** Validate whether to accept a media stream for the given call ID */
  shouldAcceptStream?: (params: { callId: string; streamSid: string; token?: string }) => boolean;
  /** Callback when transcript is received */
  onTranscript?: (callId: string, transcript: string) => void;
  /** Callback for partial transcripts (streaming UI) */
  onPartialTranscript?: (callId: string, partial: string) => void;
  /** Callback when stream connects */
  onConnect?: (callId: string, streamSid: string) => void;
  /** Callback when speech starts (barge-in) */
  onSpeechStart?: (callId: string) => void;
  /** Callback when stream disconnects */
  onDisconnect?: (callId: string) => void;
}

/**
 * Active media stream session.
 */
interface StreamSession {
  callId: string;
  streamSid: string;
  ws: WebSocket;
  sttSession: RealtimeSTTSession;
}

type TtsQueueEntry = {
  playFn: (signal: AbortSignal) => Promise<void>;
  controller: AbortController;
  resolve: () => void;
  reject: (error: unknown) => void;
};

/**
 * Manages WebSocket connections for provider media streams.
 */
export class MediaStreamHandler {
  private wss: WebSocketServer | null = null;
  private sessions = new Map<string, StreamSession>();
  private config: MediaStreamConfig;
  private protocol: MediaStreamProtocol;
  /** TTS playback queues per stream (serialize audio to prevent overlap) */
  private ttsQueues = new Map<string, TtsQueueEntry[]>();
  /** Whether TTS is currently playing per stream */
  private ttsPlaying = new Map<string, boolean>();
  /** Active TTS playback controllers per stream */
  private ttsActiveControllers = new Map<string, AbortController>();

  constructor(config: MediaStreamConfig) {
    this.config = config;
    this.protocol = config.protocol ?? TwilioProtocol;
  }

  /**
   * Handle WebSocket upgrade for media stream connections.
   */
  handleUpgrade(request: IncomingMessage, socket: Duplex, head: Buffer): void {
    if (!this.wss) {
      this.wss = new WebSocketServer({ noServer: true });
      this.wss.on("connection", (ws, req) => this.handleConnection(ws, req));
    }

    this.wss.handleUpgrade(request, socket, head, (ws) => {
      this.wss?.emit("connection", ws, request);
    });
  }

  /**
   * Handle new WebSocket connection from a telephony provider.
   */
  private async handleConnection(ws: WebSocket, _request: IncomingMessage): Promise<void> {
    let session: StreamSession | null = null;
    const streamToken = this.getStreamToken(_request);

    ws.on("message", async (data: Buffer) => {
      try {
        const raw = JSON.parse(data.toString()) as unknown;
        const message = this.protocol.parseMessage(raw);
        if (!message) {
          return;
        }

        switch (message.event) {
          case "connected":
            console.log("[MediaStream] Provider connected");
            break;

          case "start":
            session = await this.handleStart(ws, message.streamId, message.callId, streamToken);
            break;

          case "media":
            if (session && message.payload) {
              // Forward audio to STT
              const audioBuffer = Buffer.from(message.payload, "base64");
              session.sttSession.sendAudio(audioBuffer);
            }
            break;

          case "stop":
            if (session) {
              this.handleStop(session);
              session = null;
            }
            break;
        }
      } catch (error) {
        console.error("[MediaStream] Error processing message:", error);
      }
    });

    ws.on("close", () => {
      if (session) {
        this.handleStop(session);
      }
    });

    ws.on("error", (error) => {
      console.error("[MediaStream] WebSocket error:", error);
    });
  }

  /**
   * Handle stream start event.
   */
  private async handleStart(
    ws: WebSocket,
    streamSid: string,
    callSid: string,
    streamToken?: string,
  ): Promise<StreamSession | null> {
    console.log(`[MediaStream] Stream started: ${streamSid} (call: ${callSid})`);
    if (!callSid) {
      console.warn("[MediaStream] Missing callId; closing stream");
      ws.close(1008, "Missing callId");
      return null;
    }
    if (
      this.config.shouldAcceptStream &&
      !this.config.shouldAcceptStream({ callId: callSid, streamSid, token: streamToken })
    ) {
      console.warn(`[MediaStream] Rejecting stream for unknown call: ${callSid}`);
      ws.close(1008, "Unknown call");
      return null;
    }

    // Create STT session
    const sttSession = this.config.sttProvider.createSession();

    // Set up transcript callbacks
    sttSession.onPartial((partial) => {
      this.config.onPartialTranscript?.(callSid, partial);
    });

    sttSession.onTranscript((transcript) => {
      this.config.onTranscript?.(callSid, transcript);
    });

    sttSession.onSpeechStart(() => {
      this.config.onSpeechStart?.(callSid);
    });

    const session: StreamSession = {
      callId: callSid,
      streamSid,
      ws,
      sttSession,
    };

    this.sessions.set(streamSid, session);

    // Notify connection BEFORE STT connect so TTS can work even if STT fails
    this.config.onConnect?.(callSid, streamSid);

    // Connect to OpenAI STT (non-blocking, log errors but don't fail the call)
    sttSession.connect().catch((err) => {
      console.warn(`[MediaStream] STT connection failed (TTS still works):`, err.message);
    });

    return session;
  }

  /**
   * Handle stream stop event.
   */
  private handleStop(session: StreamSession): void {
    console.log(`[MediaStream] Stream stopped: ${session.streamSid}`);

    this.clearTtsState(session.streamSid);
    session.sttSession.close();
    this.sessions.delete(session.streamSid);
    this.config.onDisconnect?.(session.callId);
  }

  private getStreamToken(request: IncomingMessage): string | undefined {
    if (!request.url || !request.headers.host) {
      return undefined;
    }
    try {
      const url = new URL(request.url, `http://${request.headers.host}`);
      return url.searchParams.get("token") ?? undefined;
    } catch {
      return undefined;
    }
  }

  /**
   * Get an active session with an open WebSocket, or undefined if unavailable.
   */
  private getOpenSession(streamSid: string): StreamSession | undefined {
    const session = this.sessions.get(streamSid);
    return session?.ws.readyState === WebSocket.OPEN ? session : undefined;
  }

  /**
   * Send a message to a stream's WebSocket if available.
   */
  private sendToStream(streamSid: string, message: unknown): void {
    const session = this.getOpenSession(streamSid);
    session?.ws.send(JSON.stringify(message));
  }

  /**
   * Send audio to a specific stream (for TTS playback).
   * Audio should be mu-law encoded at 8kHz mono.
   */
  sendAudio(streamSid: string, muLawAudio: Buffer): void {
    this.sendToStream(
      streamSid,
      this.protocol.formatAudioMessage(streamSid, muLawAudio.toString("base64")),
    );
  }

  /**
   * Send a mark event to track audio playback position.
   */
  sendMark(streamSid: string, name: string): void {
    this.sendToStream(streamSid, this.protocol.formatMarkMessage(streamSid, name));
  }

  /**
   * Clear audio buffer (interrupt playback).
   */
  clearAudio(streamSid: string): void {
    this.sendToStream(streamSid, this.protocol.formatClearMessage(streamSid));
  }

  /**
   * Queue a TTS operation for sequential playback.
   * Only one TTS operation plays at a time per stream to prevent overlap.
   */
  async queueTts(streamSid: string, playFn: (signal: AbortSignal) => Promise<void>): Promise<void> {
    const queue = this.getTtsQueue(streamSid);
    let resolveEntry: () => void;
    let rejectEntry: (error: unknown) => void;
    const promise = new Promise<void>((resolve, reject) => {
      resolveEntry = resolve;
      rejectEntry = reject;
    });

    queue.push({
      playFn,
      controller: new AbortController(),
      resolve: resolveEntry!,
      reject: rejectEntry!,
    });

    if (!this.ttsPlaying.get(streamSid)) {
      void this.processQueue(streamSid);
    }

    return promise;
  }

  /**
   * Clear TTS queue and interrupt current playback (barge-in).
   */
  clearTtsQueue(streamSid: string): void {
    const queue = this.getTtsQueue(streamSid);
    queue.length = 0;
    this.ttsActiveControllers.get(streamSid)?.abort();
    this.clearAudio(streamSid);
  }

  /**
   * Get active session by call ID.
   */
  getSessionByCallId(callId: string): StreamSession | undefined {
    return [...this.sessions.values()].find((session) => session.callId === callId);
  }

  /**
   * Close all sessions.
   */
  closeAll(): void {
    for (const session of this.sessions.values()) {
      this.clearTtsState(session.streamSid);
      session.sttSession.close();
      session.ws.close();
    }
    this.sessions.clear();
  }

  private getTtsQueue(streamSid: string): TtsQueueEntry[] {
    const existing = this.ttsQueues.get(streamSid);
    if (existing) {
      return existing;
    }
    const queue: TtsQueueEntry[] = [];
    this.ttsQueues.set(streamSid, queue);
    return queue;
  }

  /**
   * Process the TTS queue for a stream.
   * Uses iterative approach to avoid stack accumulation from recursion.
   */
  private async processQueue(streamSid: string): Promise<void> {
    this.ttsPlaying.set(streamSid, true);

    while (true) {
      const queue = this.ttsQueues.get(streamSid);
      if (!queue || queue.length === 0) {
        this.ttsPlaying.set(streamSid, false);
        this.ttsActiveControllers.delete(streamSid);
        return;
      }

      const entry = queue.shift()!;
      this.ttsActiveControllers.set(streamSid, entry.controller);

      try {
        await entry.playFn(entry.controller.signal);
        entry.resolve();
      } catch (error) {
        if (entry.controller.signal.aborted) {
          entry.resolve();
        } else {
          console.error("[MediaStream] TTS playback error:", error);
          entry.reject(error);
        }
      } finally {
        if (this.ttsActiveControllers.get(streamSid) === entry.controller) {
          this.ttsActiveControllers.delete(streamSid);
        }
      }
    }
  }

  private clearTtsState(streamSid: string): void {
    const queue = this.ttsQueues.get(streamSid);
    if (queue) {
      queue.length = 0;
    }
    this.ttsActiveControllers.get(streamSid)?.abort();
    this.ttsActiveControllers.delete(streamSid);
    this.ttsPlaying.delete(streamSid);
    this.ttsQueues.delete(streamSid);
  }
}

// ---------------------------------------------------------------------------
// Provider-specific WebSocket message types (used by protocol adapters)
// ---------------------------------------------------------------------------

/**
 * Twilio Media Stream message format.
 */
interface TwilioMediaMessage {
  event: "connected" | "start" | "media" | "stop" | "mark" | "clear";
  sequenceNumber?: string;
  streamSid?: string;
  start?: {
    streamSid: string;
    accountSid: string;
    callSid: string;
    tracks: string[];
    mediaFormat: {
      encoding: string;
      sampleRate: number;
      channels: number;
    };
  };
  media?: {
    track?: string;
    chunk?: string;
    timestamp?: string;
    payload?: string;
  };
  mark?: {
    name: string;
  };
}

/**
 * Telnyx Media Stream message format.
 */
interface TelnyxMediaMessage {
  event: "connected" | "start" | "media" | "stop" | "mark" | "dtmf" | "error";
  sequence_number?: string;
  stream_id?: string;
  start?: {
    user_id?: string;
    call_control_id: string;
    call_session_id?: string;
    from?: string;
    to?: string;
    media_format?: {
      encoding: string;
      sample_rate: number;
      channels: number;
    };
  };
  media?: {
    track?: string;
    chunk?: string;
    timestamp?: string;
    payload?: string;
  };
  mark?: {
    name: string;
  };
  dtmf?: {
    digit: string;
  };
  payload?: {
    code?: number;
    title?: string;
    detail?: string;
  };
}
