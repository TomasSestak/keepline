import { KeeplineError } from '../core/errors';
import type { WebSocketBinaryType, WebSocketLike } from '../core/types';
import { PacketType, namespacePrefix, parseHeader } from './parser';

/**
 * Close code reported when the Socket.IO CONNECT is refused, whichever way the
 * refusal arrived (see {@link SocketIoConnectErrorReason}). keepline classifies
 * it as `policy` and never retries it on its own.
 */
export const REFUSED_CLOSE_CODE = 1008;

/**
 * How a Socket.IO CONNECT was refused:
 *
 * - `'connect-error'` — the server answered with a CONNECT_ERROR (`44`)
 *   packet, e.g. an auth middleware's `next(new Error(...))`. `message` and
 *   `data` are the server's.
 * - `'auth-failed'` — the `auth` option threw, rejected, or resolved to
 *   something that cannot be sent. Nothing reached the server; the original
 *   error is the `cause`.
 * - `'session-ended'` — the server ended the session (Engine.IO close `1`, or
 *   namespace DISCONNECT `41`) instead of acknowledging the CONNECT.
 * - `'closed-before-ack'` — the WebSocket closed before the CONNECT was
 *   acknowledged, and the server did not say why: either with an
 *   auth-failure code (1008, 3000, 4001, 4401, 4403), at any point before the
 *   ack — a gateway or proxy rejecting the client — or, after the CONNECT was
 *   sent, with any other code but a "come back later" one
 *   (1001/1012/1013/1014) {@link MAX_DROPS_BEFORE_ACK} attempts in a row.
 *   A single such drop is a network blip (mobile network, proxy, VPN) and is
 *   retried with backoff, unreported. `closeCode` is the last close's code,
 *   the only detail there is.
 */
export type SocketIoConnectErrorReason =
  | 'connect-error'
  | 'auth-failed'
  | 'session-ended'
  | 'closed-before-ack';

/**
 * How far the connection attempt got before it was refused:
 *
 * - `'handshake'` — waiting for the Engine.IO handshake (`0`), possibly
 *   before the WebSocket even opened.
 * - `'authorizing'` — handshake done, `auth()` resolving; nothing sent yet.
 * - `'awaiting-ack'` — CONNECT (`40`) sent, no answer yet.
 */
export type SocketIoConnectPhase = 'handshake' | 'authorizing' | 'awaiting-ack';

/**
 * How many attempts in a row may drop after the CONNECT was sent and before
 * it was acknowledged (with a code keepline retries that is neither an auth
 * failure nor "come back later"): the fifth such drop in a row is reported as
 * a `'closed-before-ack'` refusal instead of retried. An attempt that ends any
 * other way — acknowledged, refused, dropped before the CONNECT was sent,
 * closed by keepline, timed out, "come back later" — breaks the streak.
 */
const MAX_DROPS_BEFORE_ACK = 5;

/**
 * A refused Socket.IO CONNECT, passed to `onConnectError` once per refusal,
 * right after keepline has processed the {@link REFUSED_CLOSE_CODE} close.
 */
export class SocketIoConnectError extends KeeplineError {
  /** How the CONNECT was refused. */
  readonly reason: SocketIoConnectErrorReason;
  /**
   * Where the refused attempt was. `undefined` only on an error constructed
   * outside the codec.
   */
  readonly phase: SocketIoConnectPhase | undefined;
  /**
   * 1-based number of the refused attempt, counted since the last
   * acknowledged CONNECT or the last refusal, whichever is later (so `5` for
   * the refusal after {@link MAX_DROPS_BEFORE_ACK} drops). Counted by the
   * codec, which does not see keepline's own `attempt`; they match unless
   * something else ended an attempt in between.
   */
  readonly attempt: number | undefined;
  /**
   * Milliseconds from the WebSocket's `open` to the refusal. `undefined` when
   * the WebSocket never opened (a refusal before the upgrade completed).
   */
  readonly elapsedMs: number | undefined;
  /**
   * The `data` field of the CONNECT_ERROR payload, if the server sent one.
   * Always `undefined` unless `reason` is `'connect-error'`.
   */
  readonly data: unknown;
  /**
   * Code of the WebSocket close that ended the attempt, when `reason` is
   * `'closed-before-ack'` (`undefined` if the close carried none). Always
   * `undefined` otherwise.
   */
  readonly closeCode: number | undefined;

  constructor(
    message: string,
    data?: unknown,
    options?: {
      cause?: unknown;
      /** Default `'connect-error'`. */
      reason?: SocketIoConnectErrorReason;
      closeCode?: number;
      phase?: SocketIoConnectPhase;
      attempt?: number;
      elapsedMs?: number;
    }
  ) {
    super(message, options);
    this.name = 'SocketIoConnectError';
    this.reason = options?.reason ?? 'connect-error';
    this.data = data;
    this.closeCode = options?.closeCode;
    this.phase = options?.phase;
    this.attempt = options?.attempt;
    this.elapsedMs = options?.elapsedMs;
  }
}

export type SocketIoAuth =
  | object
  | null
  | undefined
  | (() => object | null | undefined | Promise<object | null | undefined>);

/**
 * State that outlives one transport: the run of attempts since the last
 * acknowledged CONNECT or refusal. Owned by the codec, shared by every
 * transport it wraps.
 */
export interface AttemptRun {
  /** Attempts started in this run, including the current one. */
  started: number;
  /**
   * How many of the latest attempts in a row dropped after the CONNECT and
   * before the ack. Any attempt that ends another way sets it back to 0.
   */
  dropsBeforeAck: number;
}

export interface TransportConfig {
  namespace: string;
  auth: SocketIoAuth;
  onConnectError: ((error: SocketIoConnectError) => void) | undefined;
  run: AttemptRun;
}

type Listener = (event: unknown) => void;
type Phase =
  /** Waiting for Engine.IO's `0` handshake. */
  | 'handshake'
  /** Handshake done; resolving `auth`. Nothing sent yet. */
  | 'authorizing'
  /** CONNECT sent; the server has not answered it yet. */
  | 'awaiting-ack'
  /** CONNECT acknowledged. keepline has seen `open`. */
  | 'connected'
  /** Closed and detached — reported, or closed by keepline itself. */
  | 'done';

interface CloseEventShape {
  code: number;
  reason: string;
  wasClean: boolean;
}

const CONNECTING = 0;
const OPEN = 1;
const CLOSED = 3;

const isPromiseLike = (value: unknown): value is PromiseLike<unknown> =>
  typeof (value as PromiseLike<unknown> | null)?.then === 'function';

const errorMessage = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);

/**
 * Close codes a server sends on purpose to say "come back later". Kept as-is
 * even before the CONNECT ack, so a restart is not mistaken for a refusal.
 */
const isDeliberateRetrySignal = (code: number | undefined): boolean =>
  // Inlined rather than imported from close-codes: sharing that module would
  // split it into its own chunk and cost the core entry bytes.
  code === 1001 || code === 1012 || code === 1013 || code === 1014;

/**
 * Close codes that reject credentials — core's `isAuthFailure`, inlined for
 * the same reason. Before the CONNECT is sent, only these are a refusal: a
 * gateway or proxy turning the upgrade away before Socket.IO is involved.
 */
/**
 * Close codes keepline never retries besides the auth failures — core's
 * protocol, too-large and TLS categories, inlined for the same reason. Such a
 * close ends the run on its own, so it is not counted as a drop.
 */
const isFatalClose = (code: number | undefined): boolean =>
  code === 1002 ||
  code === 1003 ||
  code === 1007 ||
  code === 1009 ||
  code === 1010 ||
  code === 1015;

const isAuthFailureClose = (code: number | undefined): boolean =>
  code === 1008 ||
  code === 3000 ||
  code === 4001 ||
  code === 4401 ||
  code === 4403;

/**
 * Wrap a raw WebSocket so keepline sees a Socket.IO session instead.
 *
 * The wrapper owns everything below the application layer: it answers the
 * Engine.IO handshake with a CONNECT, answers pings, watches the server's ping
 * cadence, and holds back keepline's `open` until the server acknowledges the
 * CONNECT. That last part is why `status === 'open'` means "Socket.IO
 * connected", and why keepline's own send queue cannot flush into a namespace
 * the server has not admitted yet.
 *
 * Failures are translated into close events keepline already has policy for:
 * a refused CONNECT becomes 1008 (policy — never retried), a dead ping loop
 * becomes 1006 (abnormal — retried), a server-side disconnect becomes
 * 1000/1001 (retried). A connection that drops before the CONNECT ack keeps
 * its own code, so keepline retries it with its usual backoff and budget,
 * until {@link MAX_DROPS_BEFORE_ACK} drops in a row turn into a refusal.
 * Only application frames are forwarded as messages.
 */
export const wrapTransport = (
  raw: WebSocketLike,
  config: TransportConfig
): WebSocketLike => {
  const { namespace, run } = config;
  /** This attempt ended as a counted drop; anything else breaks the streak. */
  let countedDrop = false;
  const prefix = namespacePrefix(namespace);
  const listeners = new Map<string, Set<Listener>>();
  run.started += 1;
  /** `Date.now()` at the raw WebSocket's `open`, if it has opened. */
  let openedAt: number | undefined;

  let phase: Phase = 'handshake';
  /** `close()` was called by keepline; the raw close is forwarded verbatim. */
  let clientClosed = false;
  let pingWindowMs = 0;
  let pingTimer: ReturnType<typeof setTimeout> | undefined;
  /** An `error` seen while awaiting the ack, held until its `close`. */
  let heldError: { event: unknown } | undefined;

  const dispatch = (type: string, event: unknown): void => {
    for (const listener of [...(listeners.get(type) ?? [])]) listener(event);
  };

  const clearPingTimer = (): void => {
    if (pingTimer !== undefined) clearTimeout(pingTimer);
    pingTimer = undefined;
  };

  const armPingTimer = (): void => {
    clearPingTimer();
    pingTimer = setTimeout(() => {
      pingTimer = undefined;
      terminate({
        code: 1006,
        reason: 'socket.io: ping timeout',
        wasClean: false
      });
    }, pingWindowMs);
  };

  const detach = (): void => {
    raw.removeEventListener('message', onRawMessage);
    raw.removeEventListener('error', onRawError);
    raw.removeEventListener('close', onRawClose);
  };

  /**
   * Report a close keepline should act on, and drop the raw transport.
   * `afterClose` runs once keepline has processed the close.
   */
  const terminate = (event: CloseEventShape, afterClose?: () => void): void => {
    if (phase === 'done') return;
    phase = 'done';
    // After keepline's own close() the streak is already broken, and a late
    // raw close must not reset what newer attempts have counted since.
    if (!countedDrop && !clientClosed) run.dropsBeforeAck = 0;
    clearPingTimer();
    detach();
    try {
      raw.close(1000);
    } catch {
      // Already closing or closed; the event below is what keepline acts on.
    }
    const held = heldError;
    heldError = undefined;
    if (held) dispatch('error', held.event);
    try {
      dispatch('close', event);
    } finally {
      afterClose?.();
    }
  };

  /**
   * A refusal of this attempt, stamped with where and when it happened. Must
   * be built before `terminate`, which moves `phase` to `done`.
   */
  const connectError = (
    message: string,
    data: unknown,
    options: {
      reason: SocketIoConnectErrorReason;
      cause?: unknown;
      closeCode?: number;
    }
  ): SocketIoConnectError =>
    new SocketIoConnectError(message, data, {
      ...options,
      phase: phase as SocketIoConnectPhase,
      attempt: run.started,
      elapsedMs: openedAt === undefined ? undefined : Date.now() - openedAt
    });

  /**
   * The one way a CONNECT is refused: close with 1008, then tell the app.
   * Telling it only after keepline has settled the close means the app sees
   * the socket `closed`, and a `reconnect()` from the callback starts a clean
   * attempt instead of abandoning one keepline still thinks is connecting.
   * `closeReason` defaults to `socket.io: ${error.message}`.
   */
  const refuse = (error: SocketIoConnectError, closeReason?: string): void => {
    // A refusal ends the run: a later reconnect() starts with a full count.
    run.started = 0;
    run.dropsBeforeAck = 0;
    terminate(
      {
        code: REFUSED_CLOSE_CODE,
        reason: closeReason ?? `socket.io: ${error.message}`,
        wasClean: false
      },
      () => {
        try {
          config.onConnectError?.(error);
        } catch {
          // A throwing observer must not affect the closed session.
        }
      }
    );
  };

  const failAuth = (error: unknown): void => {
    if (phase !== 'authorizing' || clientClosed) return;
    refuse(
      connectError(`auth() failed: ${errorMessage(error)}`, undefined, {
        reason: 'auth-failed',
        cause: error
      })
    );
  };

  const sendConnect = (payload: unknown): void => {
    // keepline may have closed or abandoned the transport while auth resolved.
    if (phase !== 'authorizing' || clientClosed) return;
    let frame: string;
    try {
      if (payload != null && typeof payload !== 'object') {
        throw new TypeError(
          'auth must resolve to an object, null or undefined'
        );
      }
      frame =
        payload == null
          ? `40${prefix}`
          : `40${prefix}${JSON.stringify(payload)}`;
    } catch (error) {
      failAuth(error);
      return;
    }
    try {
      raw.send(frame);
    } catch {
      // The transport is going away; its close event drives recovery.
      return;
    }
    phase = 'awaiting-ack';
  };

  const beginConnect = (): void => {
    phase = 'authorizing';
    const { auth } = config;
    if (typeof auth !== 'function') {
      sendConnect(auth);
      return;
    }
    let resolved: unknown;
    try {
      resolved = (auth as () => unknown)();
    } catch (error) {
      failAuth(error);
      return;
    }
    if (isPromiseLike(resolved)) resolved.then(sendConnect, failAuth);
    else sendConnect(resolved);
  };

  const onHandshake = (frame: string): void => {
    let handshake: unknown;
    try {
      handshake = JSON.parse(frame.slice(1));
    } catch {
      handshake = undefined;
    }
    const { pingInterval, pingTimeout } = (handshake ?? {}) as {
      pingInterval?: unknown;
      pingTimeout?: unknown;
    };
    if (
      typeof pingInterval !== 'number' ||
      typeof pingTimeout !== 'number' ||
      !(pingInterval > 0) ||
      !(pingTimeout >= 0)
    ) {
      // A server speaking something else. A bug, not a blip: 1002 is a
      // protocol close, which keepline does not retry.
      terminate({
        code: 1002,
        reason: 'socket.io: malformed Engine.IO handshake',
        wasClean: false
      });
      return;
    }
    pingWindowMs = pingInterval + pingTimeout;
    armPingTimer();
    beginConnect();
  };

  /**
   * A server-initiated end. After the CONNECT ack it is an ordinary disconnect
   * and is retried; in answer to a pending CONNECT it is a refusal.
   */
  const endSession = (code: number, reason: string): void => {
    if (phase === 'awaiting-ack') {
      refuse(
        connectError(`${reason} before acknowledging CONNECT`, undefined, {
          reason: 'session-ended'
        })
      );
      return;
    }
    terminate({ code, reason: `socket.io: ${reason}`, wasClean: true });
  };

  /** Socket.IO control packets for this namespace. `false` = not handled. */
  const onControlPacket = (frame: string): boolean => {
    const kind = frame.charCodeAt(1) - 48;
    if (
      kind !== PacketType.CONNECT &&
      kind !== PacketType.DISCONNECT &&
      kind !== PacketType.CONNECT_ERROR
    )
      return false;

    // The header is enough to route a control packet. Its JSON is parsed only
    // where it is used, so a malformed payload cannot hide a refusal.
    const header = parseHeader(frame.slice(1));
    if (header.nsp !== namespace) return false;

    if (kind === PacketType.CONNECT) {
      if (phase !== 'awaiting-ack') return false;
      phase = 'connected';
      run.started = 0;
      run.dropsBeforeAck = 0;
      dispatch('open', { type: 'open' });
      return true;
    }

    if (kind === PacketType.CONNECT_ERROR) {
      // Only an answer to our CONNECT is a refusal. Out of turn it is a
      // protocol error, reported by keepline's decode like a stray `40`.
      if (phase !== 'awaiting-ack') return false;
      let body: { message?: unknown; data?: unknown } = {};
      try {
        body = JSON.parse(header.payload) ?? {};
      } catch {
        // Still a refusal; just one without a readable reason.
      }
      refuse(
        connectError(
          typeof body.message === 'string'
            ? body.message
            : 'connection refused',
          body.data,
          { reason: 'connect-error' }
        )
      );
      return true;
    }

    endSession(1000, 'server disconnected the namespace');
    return true;
  };

  function onRawMessage(event: unknown): void {
    if (phase === 'done' || clientClosed) return;
    const { data } = event as { data: unknown };
    if (typeof data !== 'string') {
      dispatch('message', event);
      return;
    }

    switch (data.charAt(0)) {
      case '0':
        if (phase === 'handshake') {
          onHandshake(data);
          return;
        }
        break;
      case '1':
        endSession(1001, 'server closed the session');
        return;
      case '2':
        if (data === '2') {
          try {
            raw.send('3');
          } catch {
            // Closing; the close event takes over.
          }
          armPingTimer();
          return;
        }
        break;
      case '3':
      case '6':
        // Pong (keepline never pings) and noop.
        return;
      case '4':
        try {
          if (onControlPacket(data)) return;
        } catch {
          // Unparseable header: keepline's decode reports it by name.
        }
        break;
    }

    // Events, plus anything unsupported or malformed: keepline's `decode`
    // turns the latter into a `decode-error` naming what arrived.
    dispatch('message', event);
  }

  function onRawError(event: unknown): void {
    if (phase === 'done') return;
    if (phase === 'awaiting-ack' && !clientClosed) {
      // keepline abandons a transport whose `error` is not followed by `close`
      // within 50ms and retries it as a plain error. Hold the error so the
      // attempt is classified by its close instead: a refusal or a drop.
      heldError = { event };
      return;
    }
    dispatch('error', event);
  }

  function onRawClose(event: unknown): void {
    if (phase === 'done') return;
    const close = event as Partial<CloseEventShape>;

    // A refusal needs the server to have said so. Before the ack, that is a
    // close with an auth-failure code. Any other close after the CONNECT was
    // sent is a drop — a mobile network, proxy or VPN cutting the connection
    // looks exactly like this — and keeps its code so keepline retries it,
    // until too many in a row say the server is turning us away after all.
    // "Come back later" codes are neither: retried, and not counted; nor is
    // a close keepline will not retry anyway, which ends the run by itself.
    let refused = false;
    if (!clientClosed && phase !== 'connected') {
      if (isAuthFailureClose(close.code)) refused = true;
      else if (
        phase === 'awaiting-ack' &&
        !isDeliberateRetrySignal(close.code) &&
        !isFatalClose(close.code)
      ) {
        countedDrop = true;
        run.dropsBeforeAck += 1;
        refused = run.dropsBeforeAck >= MAX_DROPS_BEFORE_ACK;
      }
    }
    if (refused) {
      const detail =
        close.code === undefined
          ? ''
          : ` (${close.code}${close.reason ? ` ${close.reason}` : ''})`;
      refuse(
        connectError(
          `connection closed${detail} before CONNECT was acknowledged`,
          undefined,
          { reason: 'closed-before-ack', closeCode: close.code }
        ),
        // Kept free of the transport's code, so the close reason is stable.
        'socket.io: connection closed before CONNECT was acknowledged'
      );
      return;
    }

    terminate({
      code: close.code ?? 1006,
      reason: close.reason ?? '',
      wasClean: close.wasClean ?? false
    });
  }

  // Only stamps the time, so it is harmless if it outlives `detach`.
  raw.addEventListener('open', () => {
    openedAt = Date.now();
  });
  raw.addEventListener('message', onRawMessage);
  raw.addEventListener('error', onRawError);
  raw.addEventListener('close', onRawClose);

  return {
    CONNECTING,
    OPEN,
    CLOSING: 2,
    CLOSED,
    get url() {
      return raw.url;
    },
    get readyState() {
      if (phase === 'done' && !clientClosed) return CLOSED;
      const state = raw.readyState;
      if (clientClosed || phase === 'connected') return state;
      // Open at the WebSocket layer is still connecting at the Socket.IO one.
      return state === raw.OPEN ? CONNECTING : state;
    },
    get bufferedAmount() {
      return raw.bufferedAmount;
    },
    get extensions() {
      return raw.extensions;
    },
    get protocol() {
      return raw.protocol;
    },
    get binaryType(): WebSocketBinaryType {
      return raw.binaryType;
    },
    set binaryType(value: WebSocketBinaryType) {
      raw.binaryType = value;
    },
    send(data) {
      raw.send(data);
    },
    close(code, reason) {
      if (clientClosed || phase === 'done') return;
      clientClosed = true;
      // keepline ended this attempt (close, reconnect, connect timeout): not
      // a drop, so the streak is broken.
      run.dropsBeforeAck = 0;
      clearPingTimer();
      if (phase === 'connected' && raw.readyState === raw.OPEN) {
        try {
          raw.send(`41${prefix}`);
        } catch {
          // Best effort: the close below is what matters.
        }
      }
      if (code === undefined) raw.close();
      else raw.close(code, reason);
    },
    addEventListener(type, listener) {
      const set = listeners.get(type) ?? new Set<Listener>();
      set.add(listener);
      listeners.set(type, set);
    },
    removeEventListener(type, listener) {
      listeners.get(type)?.delete(listener);
    }
  };
};
