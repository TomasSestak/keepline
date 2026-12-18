import { act, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { type KeeplineEvent, constantBackoff, createSocket } from '../src';
import { useSocket } from '../src/react';
import {
  REFUSED_CLOSE_CODE,
  SocketIoConnectError,
  SocketIoProtocolError,
  socketIo,
  socketIoUrl
} from '../src/socket-io';
import { parsePacket } from '../src/socket-io/parser';
import { MockWebSocket, mockSocketFactory } from '../src/testing';

interface ServerEvents {
  NEW: (notification: { id: number }) => void;
  pair: (a: string, b: number) => void;
}
interface ClientEvents {
  markRead: (id: number) => void;
}

const HANDSHAKE =
  '0{"sid":"e1","upgrades":[],"pingInterval":25000,"pingTimeout":20000,"maxPayload":1000000}';

const last = (): MockWebSocket => {
  const ws = MockWebSocket.last();
  if (!ws) throw new Error('no socket');
  return ws;
};

const created: Array<{ destroy(): void }> = [];

const setup = (
  config: Parameters<typeof socketIo>[0] = {},
  extra: { reconnect?: false | { backoff?: (attempt: number) => number } } = {}
) => {
  const events: KeeplineEvent[] = [];
  const io = socketIo<ServerEvents, ClientEvents>({
    socketFactory: mockSocketFactory,
    ...config
  });
  const socket = createSocket({
    url: 'ws://example.test/socket.io/?EIO=4&transport=websocket',
    reconnect: { backoff: constantBackoff(10) },
    ...extra,
    ...io.options,
    onEvent: (event) => events.push(event as KeeplineEvent)
  });
  created.push(socket);
  return { io, socket, events };
};

/** Drive one connection up to a pending CONNECT (sent, not acknowledged). */
const awaitAck = async (ws = last()) => {
  ws.acceptConnection();
  ws.serverSendRaw(HANDSHAKE);
  await Promise.resolve();
  expect(ws.sent).toHaveLength(1);
};

/** Drive one connection through WebSocket open, handshake and CONNECT ack. */
const connect = async (ws = last(), ack = '40{"sid":"s1"}') => {
  await awaitAck(ws);
  ws.serverSendRaw(ack);
};

const ofType = <T extends KeeplineEvent['type']>(
  events: KeeplineEvent[],
  type: T
) =>
  events.filter(
    (e): e is Extract<KeeplineEvent, { type: T }> => e.type === type
  );

/** The single `onConnectError` call, asserting there was exactly one. */
const onlyCall = (fn: ReturnType<typeof vi.fn>): SocketIoConnectError => {
  expect(fn).toHaveBeenCalledTimes(1);
  const [error] = fn.mock.calls[0] as [SocketIoConnectError];
  expect(error).toBeInstanceOf(SocketIoConnectError);
  return error;
};

beforeEach(() => {
  MockWebSocket.reset();
});

afterEach(() => {
  for (const socket of created.splice(0)) socket.destroy();
  vi.useRealTimers();
});

describe('parsePacket', () => {
  it('parses events in the default namespace', () => {
    expect(parsePacket('2["NEW",{"a":1}]')).toEqual({
      type: 2,
      nsp: '/',
      data: ['NEW', { a: 1 }]
    });
  });

  it('parses a namespace, an ack id and a payload', () => {
    expect(parsePacket('2/admin,12["x"]')).toEqual({
      type: 2,
      nsp: '/admin',
      id: 12,
      data: ['x']
    });
    expect(parsePacket('0/admin,')).toEqual({ type: 0, nsp: '/admin' });
    expect(parsePacket('1/admin')).toEqual({ type: 1, nsp: '/admin' });
    expect(parsePacket('0{"sid":"x"}')).toEqual({
      type: 0,
      nsp: '/',
      data: { sid: 'x' }
    });
  });

  it('skips the attachment count of binary packets', () => {
    expect(
      parsePacket('51-/admin,["x",{"_placeholder":true,"num":0}]')
    ).toMatchObject({
      type: 5,
      nsp: '/admin'
    });
    expect(() => parsePacket('5["x"]')).toThrow(SocketIoProtocolError);
  });

  it('rejects unknown types and malformed JSON', () => {
    expect(() => parsePacket('9')).toThrow(/unknown Socket.IO packet type/);
    expect(() => parsePacket('')).toThrow(SocketIoProtocolError);
    expect(() => parsePacket('2["x"')).toThrow(/malformed JSON/);
  });
});

describe('socketIoUrl', () => {
  it('builds the Engine.IO websocket URL with the app query', () => {
    expect(
      socketIoUrl('https://api.example.com', {
        language: 'en',
        skip: undefined
      })
    ).toBe(
      'wss://api.example.com/socket.io/?language=en&EIO=4&transport=websocket'
    );
    expect(socketIoUrl('http://localhost:3000/ignored')).toBe(
      'ws://localhost:3000/socket.io/?EIO=4&transport=websocket'
    );
  });

  it('honours a custom path and never lets the query pick the transport', () => {
    expect(
      socketIoUrl(
        'wss://x.test',
        { transport: 'polling', n: 1 },
        { path: '/api/socket.io/' }
      )
    ).toBe('wss://x.test/api/socket.io/?transport=websocket&n=1&EIO=4');
    expect(socketIoUrl('wss://x.test', {}, { path: '/realtime' })).toBe(
      'wss://x.test/realtime/?EIO=4&transport=websocket'
    );
  });
});

describe('handshake and CONNECT', () => {
  it('reports open only once the server acknowledges the CONNECT', async () => {
    const { socket, events } = setup();
    const ws = last();

    ws.acceptConnection();
    expect(socket.status).toBe('connecting');
    expect(socket.readyState).toBe(0);

    ws.serverSendRaw(HANDSHAKE);
    await Promise.resolve();
    expect(ws.sent).toEqual(['40']);
    expect(socket.status).toBe('connecting');

    ws.serverSendRaw('40{"sid":"s1"}');
    expect(socket.status).toBe('open');
    expect(socket.readyState).toBe(1);
    expect(ofType(events, 'open')).toHaveLength(1);
    // Control frames are not application messages.
    expect(socket.metrics.messagesReceived).toBe(0);
  });

  it('sends the auth payload, re-resolving it on every connection', async () => {
    let n = 0;
    const { socket } = setup({ auth: async () => ({ token: `t${++n}` }) });
    await connect();
    expect(last().sent).toEqual(['40{"token":"t1"}']);

    last().serverClose({ code: 1006 });
    await vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(2));
    await connect();
    expect(last().sent).toEqual(['40{"token":"t2"}']);
    expect(socket.status).toBe('open');
  });

  it('connects a namespace and filters events by it', async () => {
    const { socket } = setup({ namespace: 'admin', auth: { k: 1 } });
    const received: unknown[] = [];
    socket.onMessage((m) => received.push(m));
    await connect(last(), '40/admin,{"sid":"s1"}');

    expect(last().sent).toEqual(['40/admin,{"k":1}']);
    expect(socket.status).toBe('open');

    last().serverSendRaw('42/admin,["NEW",{"id":1}]');
    expect(received).toEqual([{ event: 'NEW', args: [{ id: 1 }] }]);
  });

  it('ignores a CONNECT ack for another namespace', async () => {
    const { socket, events } = setup({ namespace: '/admin' });
    await connect(last(), '40{"sid":"s1"}');
    expect(socket.status).toBe('connecting');
    expect(ofType(events, 'decode-error')).toHaveLength(1);
  });

  it('closes with a protocol error on a malformed handshake, without retrying', () => {
    const { socket, events } = setup();
    last().acceptConnection();
    last().serverSendRaw('0{"sid":"x"}');
    expect(ofType(events, 'close')[0]).toMatchObject({
      code: 1002,
      category: 'protocol',
      willReconnect: false
    });
    expect(socket.status).toBe('closed');
  });
});

describe('ping/pong and liveness', () => {
  it('answers every ping with a pong at once', async () => {
    const { socket } = setup();
    await connect();
    last().serverSendRaw('2');
    last().serverSendRaw('2');
    expect(last().sent).toEqual(['40', '3', '3']);
    expect(socket.metrics.messagesReceived).toBe(0);
  });

  it('reconnects when pings stop for pingInterval + pingTimeout', async () => {
    vi.useFakeTimers();
    const { socket, events } = setup();
    await connect();

    vi.advanceTimersByTime(44_000);
    last().serverSendRaw('2'); // resets the window
    vi.advanceTimersByTime(44_000);
    expect(socket.status).toBe('open');

    vi.advanceTimersByTime(1_000);
    expect(ofType(events, 'close')[0]).toMatchObject({
      code: 1006,
      reason: 'socket.io: ping timeout',
      willReconnect: true
    });
    expect(socket.status).toBe('reconnecting');
  });
});

describe('events', () => {
  it('delivers events as { event, args } and routes them with io.on', async () => {
    const { io, socket } = setup();
    const onNew = vi.fn();
    const onPair = vi.fn();
    io.on(socket, 'NEW', onNew);
    const off = io.on(socket, 'pair', onPair);
    await connect();

    last().serverSendRaw('42["NEW",{"id":7}]');
    last().serverSendRaw('42["pair","a",2]');
    off();
    last().serverSendRaw('42["pair","b",3]');

    expect(onNew).toHaveBeenCalledWith({ id: 7 });
    expect(onPair).toHaveBeenCalledTimes(1);
    expect(onPair).toHaveBeenCalledWith('a', 2);
    expect(socket.metrics.messagesReceived).toBe(3);
  });

  it('queues emits until the CONNECT is acknowledged', async () => {
    const { io, socket } = setup({ namespace: '/admin' });
    last().acceptConnection();
    expect(io.emit(socket, 'markRead', 1)).toBe(true);
    last().serverSendRaw(HANDSHAKE);
    await Promise.resolve();
    expect(last().sent).toEqual(['40/admin,']);

    last().serverSendRaw('40/admin,{"sid":"s"}');
    expect(last().sent).toEqual(['40/admin,', '42/admin,["markRead",1]']);
  });

  it('refuses to encode binary payloads instead of sending {}', async () => {
    const { socket, events } = setup();
    await connect();
    const sent = socket.send({
      event: 'markRead',
      args: [new Uint8Array([1]) as unknown as number]
    });
    expect(sent).toBe(false);
    expect(ofType(events, 'error')[0]).toMatchObject({ phase: 'encode' });
    expect(last().sent).toEqual(['40']);
  });

  it.each([
    ['an acknowledgement', '43["x"]', /acknowledgements are not supported/],
    [
      'an event asking for an ack',
      '4212["NEW",{}]',
      /asks for an acknowledgement/
    ],
    [
      'a binary event',
      '451-["NEW",{"_placeholder":true,"num":0}]',
      /binary attachments/
    ],
    [
      'a binary ack',
      '461-1[{"_placeholder":true,"num":0}]',
      /acknowledgements/
    ],
    ['another namespace', '42/other,["NEW",{}]', /namespace \/other/],
    ['malformed JSON', '42["NEW",', /malformed JSON/],
    [
      'an event without a name',
      '42[1,2]',
      /must be an array starting with the event name/
    ],
    ['an upgrade', '5', /upgrade/],
    ['an unknown Engine.IO type', 'x', /unknown Engine.IO packet type/]
  ])(
    'reports %s as a decode-error and stays open',
    async (_, frame, message) => {
      const { socket, events } = setup();
      const received = vi.fn();
      socket.onMessage(received);
      await connect();

      last().serverSendRaw(frame);
      const [error] = ofType(events, 'decode-error');
      expect(error?.error).toBeInstanceOf(SocketIoProtocolError);
      expect(String((error?.error as Error).message)).toMatch(message);
      expect(error?.data).toBe(frame);
      expect(received).not.toHaveBeenCalled();
      expect(socket.status).toBe('open');
    }
  );

  it('reports binary frames as a decode-error', async () => {
    const { events } = setup();
    await connect();
    last().serverSendRaw(new ArrayBuffer(2));
    expect(
      String((ofType(events, 'decode-error')[0]?.error as Error).message)
    ).toMatch(/binary frames are not supported/);
  });
});

describe('refused connections stop reconnecting', () => {
  it('treats CONNECT_ERROR (44) as a policy close', async () => {
    const onConnectError = vi.fn();
    const { socket, events } = setup({
      auth: { token: 'bad' },
      onConnectError
    });
    last().acceptConnection();
    last().serverSendRaw(HANDSHAKE);
    await Promise.resolve();
    last().serverSendRaw('44{"message":"unauthorized","data":{"code":401}}');

    const [close] = ofType(events, 'close');
    expect(close).toMatchObject({
      code: REFUSED_CLOSE_CODE,
      category: 'policy',
      reason: 'socket.io: unauthorized',
      willReconnect: false
    });
    expect(socket.status).toBe('closed');
    const error = onlyCall(onConnectError);
    expect(error.reason).toBe('connect-error');
    expect(error.message).toBe('unauthorized');
    expect(error.data).toEqual({ code: 401 });
    expect(error.closeCode).toBeUndefined();
    expect(error.phase).toBe('awaiting-ack');
    expect(error.attempt).toBe(1);
    expect(error.elapsedMs).toEqual(expect.any(Number));

    // The raw transport is released, and nothing retries behind our back.
    await Promise.resolve();
    expect(last().readyState).toBe(MockWebSocket.CLOSED);
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(MockWebSocket.instances).toHaveLength(1);

    // The app retries deliberately, e.g. after refreshing credentials.
    socket.reconnect();
    expect(MockWebSocket.instances).toHaveLength(2);
    await connect();
    expect(socket.status).toBe('open');
  });

  it('retries a 1006 drop before the CONNECT ack instead of refusing, however late the close', async () => {
    vi.useFakeTimers();
    const onConnectError = vi.fn();
    const { socket, events } = setup({ onConnectError });
    last().acceptConnection();
    last().serverSendRaw(HANDSHAKE);
    await Promise.resolve();
    expect(last().sent).toEqual(['40']);

    // A dropped handshake (mobile network, proxy, VPN): error, then a 1006
    // close, here delivered after keepline's 50ms error grace period.
    last().serverError();
    vi.advanceTimersByTime(200);
    last().serverClose({ code: 1006 });

    expect(onConnectError).not.toHaveBeenCalled();
    const seen = events.map((event) => event.type);
    expect(ofType(events, 'error')).toHaveLength(1);
    expect(seen.indexOf('error')).toBeLessThan(seen.indexOf('close'));
    expect(ofType(events, 'close')).toEqual([
      expect.objectContaining({
        code: 1006,
        category: 'abnormal',
        willReconnect: true
      })
    ]);
    expect(socket.status).toBe('reconnecting');

    // The next attempt is acknowledged and the session works.
    vi.advanceTimersByTime(10);
    expect(MockWebSocket.instances).toHaveLength(2);
    await connect();
    expect(socket.status).toBe('open');
    expect(onConnectError).not.toHaveBeenCalled();
  });

  it.each([1000, 1005, 1011])(
    'retries a %i close before the CONNECT ack without reporting it',
    async (code) => {
      const onConnectError = vi.fn();
      const { socket, events } = setup({ onConnectError });
      await awaitAck();
      last().serverClose({ code });
      expect(ofType(events, 'close')).toEqual([
        expect.objectContaining({ code, willReconnect: true })
      ]);
      expect(socket.status).toBe('reconnecting');
      expect(onConnectError).not.toHaveBeenCalled();
    }
  );

  it('refuses once after five consecutive drops before the ack, then stops', async () => {
    const onConnectError = vi.fn();
    const { socket, events } = setup({ onConnectError });

    for (let attempt = 1; attempt <= 5; attempt += 1) {
      await vi.waitFor(() =>
        expect(MockWebSocket.instances).toHaveLength(attempt)
      );
      await awaitAck();
      last().serverClose({ code: 1006 });
      if (attempt < 5) {
        expect(socket.status).toBe('reconnecting');
        expect(onConnectError).not.toHaveBeenCalled();
      }
    }

    expect(onlyCall(onConnectError)).toMatchObject({
      reason: 'closed-before-ack',
      closeCode: 1006,
      data: undefined,
      message: 'connection closed (1006) before CONNECT was acknowledged',
      phase: 'awaiting-ack',
      attempt: 5
    });
    expect(
      ofType(events, 'close').map(({ code, willReconnect }) => ({
        code,
        willReconnect
      }))
    ).toEqual([
      { code: 1006, willReconnect: true },
      { code: 1006, willReconnect: true },
      { code: 1006, willReconnect: true },
      { code: 1006, willReconnect: true },
      { code: REFUSED_CLOSE_CODE, willReconnect: false }
    ]);
    expect(ofType(events, 'close')[4]).toMatchObject({
      category: 'policy',
      reason: 'socket.io: connection closed before CONNECT was acknowledged'
    });
    expect(socket.status).toBe('closed');
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(MockWebSocket.instances).toHaveLength(5);

    // A deliberate reconnect() starts a fresh count: one drop is retried.
    socket.reconnect();
    await awaitAck();
    last().serverClose({ code: 1006 });
    expect(socket.status).toBe('reconnecting');
    expect(onConnectError).toHaveBeenCalledTimes(1);
  });

  it('resets the drop count once the CONNECT is acknowledged', async () => {
    const onConnectError = vi.fn();
    const { socket } = setup({ onConnectError });
    const dropBeforeAck = async (count: number) => {
      for (let i = 0; i < count; i += 1) {
        const next = MockWebSocket.instances.length + 1;
        await awaitAck();
        last().serverClose({ code: 1006 });
        await vi.waitFor(() =>
          expect(MockWebSocket.instances).toHaveLength(next)
        );
      }
    };

    await dropBeforeAck(4);
    await connect();
    expect(socket.status).toBe('open');
    // The established session drops; that is not a pre-ack drop.
    last().serverClose({ code: 1006 });
    await vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(6));

    await dropBeforeAck(4);
    expect(socket.status).not.toBe('closed');
    expect(onConnectError).not.toHaveBeenCalled();

    await awaitAck();
    last().serverClose({ code: 1006 });
    expect(onlyCall(onConnectError).reason).toBe('closed-before-ack');
    expect(socket.status).toBe('closed');
  });

  it('does not count 1001/1012/1013/1014 closes before the ack as drops', async () => {
    const onConnectError = vi.fn();
    const { socket } = setup({ onConnectError });
    for (let attempt = 1; attempt <= 6; attempt += 1) {
      await vi.waitFor(() =>
        expect(MockWebSocket.instances).toHaveLength(attempt)
      );
      await awaitAck();
      last().serverClose({ code: attempt % 2 ? 1006 : 1012 });
      expect(socket.status).toBe('reconnecting');
    }
    expect(onConnectError).not.toHaveBeenCalled();
  });

  it('refuses the attempt when auth() throws', async () => {
    const onConnectError = vi.fn();
    const cause = new Error('no token');
    const { socket, events } = setup({
      auth: () => {
        throw cause;
      },
      onConnectError
    });
    last().acceptConnection();
    last().serverSendRaw(HANDSHAKE);
    expect(socket.status).toBe('closed');
    expect(last().sent).toEqual([]);
    expect(onlyCall(onConnectError)).toMatchObject({
      reason: 'auth-failed',
      message: 'auth() failed: no token',
      data: undefined,
      cause,
      phase: 'authorizing',
      attempt: 1
    });
    expect(ofType(events, 'close')).toEqual([
      expect.objectContaining({
        code: REFUSED_CLOSE_CODE,
        reason: 'socket.io: auth() failed: no token',
        willReconnect: false
      })
    ]);
  });

  it.each([
    ['sync', () => ({ id: 1n })],
    ['async', async () => ({ id: 1n })]
  ])(
    'refuses, rather than hangs, when %s auth cannot be serialized',
    async (_, auth) => {
      const onConnectError = vi.fn();
      const { socket } = setup({ auth, onConnectError });
      last().acceptConnection();
      last().serverSendRaw(HANDSHAKE);
      await vi.waitFor(() => expect(socket.status).toBe('closed'));
      expect(last().sent).toEqual([]);
      expect(onlyCall(onConnectError).reason).toBe('auth-failed');
    }
  );

  it('treats a CONNECT_ERROR with an unreadable payload as a refusal', async () => {
    const onConnectError = vi.fn();
    const { socket, events } = setup({ onConnectError });
    last().acceptConnection();
    last().serverSendRaw(HANDSHAKE);
    await Promise.resolve();
    last().serverSendRaw('44{not json');
    expect(ofType(events, 'close')).toEqual([
      expect.objectContaining({
        code: 1008,
        reason: 'socket.io: connection refused',
        willReconnect: false
      })
    ]);
    expect(socket.status).toBe('closed');
    expect(onlyCall(onConnectError)).toMatchObject({
      reason: 'connect-error',
      message: 'connection refused',
      data: undefined,
      closeCode: undefined
    });
  });

  it('treats a CONNECT_ERROR outside the CONNECT exchange as a decode-error, not a refusal', async () => {
    const onConnectError = vi.fn();
    const { socket, events } = setup({ onConnectError });
    await connect();
    last().serverSendRaw('44{"message":"late"}');
    await vi.waitFor(() =>
      expect(ofType(events, 'decode-error')).toHaveLength(1)
    );
    expect(String(ofType(events, 'decode-error')[0]?.error)).toMatch(
      /unexpected control packet of type 4/
    );
    expect(socket.status).toBe('open');
    expect(ofType(events, 'close')).toEqual([]);
    expect(onConnectError).not.toHaveBeenCalled();
    // The session is untouched: emits still go out.
    socket.send({ event: 'markRead', args: [1] });
    expect(last().sent.at(-1)).toBe('42["markRead",1]');
  });

  it('ignores a CONNECT_ERROR that arrives before the CONNECT is sent', async () => {
    const onConnectError = vi.fn();
    let release: (value: object) => void = () => {};
    const { socket, events } = setup({
      auth: () =>
        new Promise<object>((resolve) => {
          release = resolve;
        }),
      onConnectError
    });
    last().acceptConnection();
    last().serverSendRaw(HANDSHAKE);
    last().serverSendRaw('44{"message":"stray"}');
    await vi.waitFor(() =>
      expect(ofType(events, 'decode-error')).toHaveLength(1)
    );
    expect(onConnectError).not.toHaveBeenCalled();

    release({ token: 't' });
    await vi.waitFor(() => expect(last().sent).toEqual(['40{"token":"t"}']));
    last().serverSendRaw('40{"sid":"s1"}');
    expect(socket.status).toBe('open');
  });

  it.each([1001, 1012, 1013, 1014])(
    'retries a deliberate %i close that lands before the CONNECT ack',
    async (code) => {
      const onConnectError = vi.fn();
      const { socket, events } = setup({ onConnectError });
      await awaitAck();
      last().serverClose({ code });
      expect(ofType(events, 'close')[0]).toMatchObject({
        code,
        willReconnect: true
      });
      expect(socket.status).toBe('reconnecting');
      expect(onConnectError).not.toHaveBeenCalled();
    }
  );

  it.each([
    ['Engine.IO close (1)', '1', 'server closed the session'],
    ['namespace DISCONNECT (41)', '41', 'server disconnected the namespace']
  ])(
    'treats %s in answer to the CONNECT as a refusal',
    async (_, frame, what) => {
      const onConnectError = vi.fn();
      const { socket, events } = setup({ onConnectError });
      await awaitAck();
      last().serverSendRaw(frame);

      expect(onlyCall(onConnectError)).toMatchObject({
        reason: 'session-ended',
        message: `${what} before acknowledging CONNECT`,
        data: undefined,
        closeCode: undefined
      });
      expect(ofType(events, 'close')).toEqual([
        expect.objectContaining({
          code: REFUSED_CLOSE_CODE,
          category: 'policy',
          reason: `socket.io: ${what} before acknowledging CONNECT`,
          willReconnect: false
        })
      ]);
      expect(socket.status).toBe('closed');
      await new Promise((resolve) => setTimeout(resolve, 30));
      expect(MockWebSocket.instances).toHaveLength(1);
    }
  );

  it.each([1008, 3000, 4001, 4401, 4403])(
    'refuses at once on an auth-failure %i close before the ack, keeping the close reason stable',
    async (code) => {
      const onConnectError = vi.fn();
      const { socket, events } = setup({ onConnectError });
      await awaitAck();
      last().serverClose({ code, reason: 'token expired' });

      expect(onlyCall(onConnectError)).toMatchObject({
        reason: 'closed-before-ack',
        closeCode: code,
        message: `connection closed (${code} token expired) before CONNECT was acknowledged`
      });
      expect(ofType(events, 'close')).toEqual([
        expect.objectContaining({
          code: REFUSED_CLOSE_CODE,
          reason:
            'socket.io: connection closed before CONNECT was acknowledged',
          willReconnect: false
        })
      ]);
      expect(socket.status).toBe('closed');
      await new Promise((resolve) => setTimeout(resolve, 30));
      expect(MockWebSocket.instances).toHaveLength(1);
    }
  );

  it('still refuses when onConnectError throws', async () => {
    const onConnectError = vi.fn(() => {
      throw new Error('observer bug');
    });
    const { socket, events } = setup({ onConnectError });
    await awaitAck();
    last().serverClose({ code: 4401 });

    expect(onConnectError).toHaveBeenCalledTimes(1);
    expect(ofType(events, 'close')).toEqual([
      expect.objectContaining({
        code: REFUSED_CLOSE_CODE,
        willReconnect: false
      })
    ]);
    expect(socket.status).toBe('closed');
  });

  it('does not report a client-initiated close before the ack as a refusal', async () => {
    const onConnectError = vi.fn();
    const { socket, events } = setup({ onConnectError });
    await awaitAck();
    socket.close();
    await vi.waitFor(() => expect(socket.status).toBe('closed'));
    expect(onConnectError).not.toHaveBeenCalled();
    expect(ofType(events, 'close')[0]?.code).not.toBe(REFUSED_CLOSE_CODE);
  });

  it('does not report a reconnect() before the ack as a refusal', async () => {
    const onConnectError = vi.fn();
    const { socket } = setup({ onConnectError });
    await awaitAck();
    socket.reconnect();
    await vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(2));
    await connect();
    expect(socket.status).toBe('open');
    expect(onConnectError).not.toHaveBeenCalled();
  });

  it('still retries a connection that drops before the handshake', () => {
    const onConnectError = vi.fn();
    const { socket } = setup({ onConnectError });
    last().acceptConnection();
    last().serverClose({ code: 1006 });
    expect(socket.status).toBe('reconnecting');
    expect(onConnectError).not.toHaveBeenCalled();
  });

  it('still retries a connection that drops while an async auth() resolves', async () => {
    const onConnectError = vi.fn();
    let release: (value: object) => void = () => {};
    const { socket, events } = setup({
      auth: () =>
        new Promise<object>((resolve) => {
          release = resolve;
        }),
      onConnectError
    });
    last().acceptConnection();
    last().serverSendRaw(HANDSHAKE);
    last().serverClose({ code: 1006 });
    expect(ofType(events, 'close')).toEqual([
      expect.objectContaining({ code: 1006, willReconnect: true })
    ]);
    expect(socket.status).toBe('reconnecting');

    // auth() settling late neither sends on the dead transport nor refuses.
    release({ token: 't' });
    await Promise.resolve();
    await Promise.resolve();
    expect(MockWebSocket.instances[0]?.sent).toEqual([]);
    expect(onConnectError).not.toHaveBeenCalled();
    await vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(2));
  });

  it.each([
    ['before the Engine.IO handshake', 1008, false],
    ['before the Engine.IO handshake', 4401, false],
    ['while an async auth() resolves', 4403, true],
    ['while an async auth() resolves', 3000, true],
    ['while an async auth() resolves', 4001, true]
  ])(
    'treats an auth-failure close %s (%i) as a refusal',
    async (_, code, pastHandshake) => {
      const onConnectError = vi.fn();
      const { socket, events } = setup({
        auth: () => new Promise<object>(() => {}),
        onConnectError
      });
      last().acceptConnection();
      if (pastHandshake) last().serverSendRaw(HANDSHAKE);
      last().serverClose({ code, reason: 'rejected' });

      expect(onlyCall(onConnectError)).toMatchObject({
        reason: 'closed-before-ack',
        closeCode: code,
        data: undefined,
        message: `connection closed (${code} rejected) before CONNECT was acknowledged`,
        phase: pastHandshake ? 'authorizing' : 'handshake',
        attempt: 1
      });
      expect(ofType(events, 'close')).toEqual([
        expect.objectContaining({
          code: REFUSED_CLOSE_CODE,
          category: 'policy',
          reason:
            'socket.io: connection closed before CONNECT was acknowledged',
          willReconnect: false
        })
      ]);
      expect(socket.status).toBe('closed');
      await new Promise((resolve) => setTimeout(resolve, 30));
      expect(MockWebSocket.instances).toHaveLength(1);
      expect(MockWebSocket.instances[0]?.sent).toEqual([]);
    }
  );

  it('does not report an auth-failure close the app initiated as a refusal', async () => {
    const onConnectError = vi.fn();
    const { socket, events } = setup({ onConnectError });
    last().acceptConnection();
    // A wrapper close() reaches the raw socket with the app's own code.
    socket.close(4401, 'logged out');
    await vi.waitFor(() => expect(socket.status).toBe('closed'));
    expect(onConnectError).not.toHaveBeenCalled();
    expect(ofType(events, 'close')[0]).toMatchObject({ code: 4401 });
  });

  it.each([
    [
      'connect-error',
      (ws: MockWebSocket) => ws.serverSendRaw('44{"message":"no"}')
    ],
    ['session-ended', (ws: MockWebSocket) => ws.serverSendRaw('1')],
    ['closed-before-ack', (ws: MockWebSocket) => ws.serverClose({ code: 4401 })]
  ])(
    'delivers a transport error held before a %s refusal first',
    async (reason, refuse) => {
      vi.useFakeTimers();
      const onConnectError = vi.fn();
      const { socket, events } = setup({ onConnectError });
      last().acceptConnection();
      last().serverSendRaw(HANDSHAKE);
      await Promise.resolve();
      last().serverError();
      vi.advanceTimersByTime(200);
      expect(ofType(events, 'error')).toEqual([]);
      refuse(last());

      expect(ofType(events, 'error')).toHaveLength(1);
      expect(onlyCall(onConnectError).reason).toBe(reason);
      const seen = events.map((event) => event.type);
      expect(seen.indexOf('error')).toBeLessThan(seen.indexOf('close'));
      expect(socket.status).toBe('closed');
    }
  );
});

describe('counting drops before the ack', () => {
  /** One post-CONNECT drop on the newest transport, then wait for the retry. */
  const dropAfterConnect = async (code = 1006) => {
    const next = MockWebSocket.instances.length + 1;
    await awaitAck();
    last().serverClose({ code });
    await vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(next));
  };

  it.each([
    [
      'a drop before the handshake',
      () => {
        last().acceptConnection();
        last().serverClose({ code: 1006 });
      }
    ],
    [
      'a 1012 "come back later"',
      async () => {
        await awaitAck();
        last().serverClose({ code: 1012 });
      }
    ],
    [
      'a ping timeout',
      async () => {
        vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
        await awaitAck();
        // Ping window, then the 10ms backoff, both on the fake clock.
        vi.advanceTimersByTime(45_000 + 10);
        vi.useRealTimers();
      }
    ]
  ])('starts the streak again after %s', async (_, interrupt) => {
    const onConnectError = vi.fn();
    const { socket } = setup({ onConnectError });
    for (let i = 0; i < 4; i += 1) await dropAfterConnect();
    const next = MockWebSocket.instances.length + 1;
    await interrupt();
    await vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(next));
    for (let i = 0; i < 4; i += 1) await dropAfterConnect();
    expect(onConnectError).not.toHaveBeenCalled();
    expect(socket.status).toBe('reconnecting');
  });

  it('starts the streak again after the app reconnects mid-attempt', async () => {
    const onConnectError = vi.fn();
    const { socket } = setup({ onConnectError });
    for (let i = 0; i < 4; i += 1) await dropAfterConnect();
    await awaitAck();
    socket.reconnect();
    await vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(6));
    for (let i = 0; i < 4; i += 1) await dropAfterConnect();
    expect(onConnectError).not.toHaveBeenCalled();
  });

  it('ignores a late raw close from a transport keepline already closed', async () => {
    const onConnectError = vi.fn();
    const { socket } = setup({ onConnectError });
    await awaitAck();
    // Attempt A is abandoned, but its raw close hangs (a dead network).
    const abandoned = last();
    abandoned.close = () => {};
    socket.reconnect();
    await vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(2));

    for (let i = 0; i < 4; i += 1) await dropAfterConnect();
    // A's close finally arrives: it must not wipe the newer attempts' streak.
    abandoned.serverClose({ code: 1006 });
    await awaitAck();
    last().serverClose({ code: 1006 });
    expect(onlyCall(onConnectError)).toMatchObject({
      reason: 'closed-before-ack',
      // A counts as an attempt of this run too: six since the last ack.
      attempt: 6
    });
    expect(socket.status).toBe('closed');
  });

  it('does not count a close keepline will not retry, such as 1002', async () => {
    const onConnectError = vi.fn();
    const { socket, events } = setup({ onConnectError });
    for (let i = 0; i < 4; i += 1) await dropAfterConnect();
    await awaitAck();
    last().serverClose({ code: 1002 });
    expect(ofType(events, 'close').at(-1)).toMatchObject({
      code: 1002,
      willReconnect: false
    });
    expect(socket.status).toBe('closed');
    expect(onConnectError).not.toHaveBeenCalled();

    // Brought back deliberately, the next drop is the first of a new streak.
    socket.reconnect();
    for (let i = 0; i < 4; i += 1) await dropAfterConnect();
    expect(onConnectError).not.toHaveBeenCalled();
  });

  it('counts each socket separately when they share one codec', async () => {
    const onConnectError = vi.fn();
    const io = socketIo<ServerEvents, ClientEvents>({
      socketFactory: mockSocketFactory,
      onConnectError
    });
    const open = () => {
      const socket = createSocket({
        url: 'ws://example.test/socket.io/?EIO=4&transport=websocket',
        reconnect: { backoff: constantBackoff(10) },
        ...io.options
      });
      created.push(socket);
      return { socket, ws: () => last() };
    };
    const a = open();
    const wsA: MockWebSocket[] = [last()];
    const b = open();
    const wsB: MockWebSocket[] = [last()];
    const latest = (list: MockWebSocket[]) =>
      list[list.length - 1] as MockWebSocket;
    const drop = async (list: MockWebSocket[]) => {
      const before = MockWebSocket.instances.length;
      await awaitAck(latest(list));
      latest(list).serverClose({ code: 1006 });
      await vi.waitFor(() =>
        expect(MockWebSocket.instances.length).toBe(before + 1)
      );
      list.push(last());
    };

    // Three drops each: six together, but neither socket has five.
    for (let i = 0; i < 3; i += 1) {
      await drop(wsA);
      await drop(wsB);
    }
    expect(onConnectError).not.toHaveBeenCalled();

    // An ack on A does not reset B's streak.
    await connect(latest(wsA));
    expect(a.socket.status).toBe('open');
    await drop(wsB);
    await awaitAck(latest(wsB));
    latest(wsB).serverClose({ code: 1006 });
    expect(onlyCall(onConnectError)).toMatchObject({ attempt: 5 });
    expect(b.socket.status).toBe('closed');
    expect(a.socket.status).toBe('open');
  });
});

describe('SocketIoConnectError context', () => {
  it('reports the time since the WebSocket opened', async () => {
    vi.useFakeTimers();
    const onConnectError = vi.fn();
    setup({ onConnectError });
    vi.advanceTimersByTime(1_000); // time before open does not count
    last().acceptConnection();
    last().serverSendRaw(HANDSHAKE);
    await Promise.resolve();
    vi.advanceTimersByTime(140);
    last().serverSendRaw(
      '44{"message":"The request requires valid user authorization"}'
    );
    expect(onlyCall(onConnectError)).toMatchObject({
      reason: 'connect-error',
      phase: 'awaiting-ack',
      attempt: 1,
      elapsedMs: 140
    });
  });

  it('leaves elapsedMs undefined when the WebSocket never opened', () => {
    const onConnectError = vi.fn();
    setup({ onConnectError });
    last().serverClose({ code: 4403 });
    expect(onlyCall(onConnectError)).toMatchObject({
      reason: 'closed-before-ack',
      phase: 'handshake',
      attempt: 1,
      elapsedMs: undefined
    });
  });

  it('counts attempts since the last acknowledged CONNECT', async () => {
    const onConnectError = vi.fn();
    const { socket } = setup({ onConnectError });
    // Attempt 1 drops before the handshake, attempt 2 after the CONNECT.
    last().acceptConnection();
    last().serverClose({ code: 1006 });
    await vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(2));
    await awaitAck();
    last().serverClose({ code: 1006 });
    await vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(3));
    await awaitAck();
    last().serverSendRaw('44{"message":"no"}');
    expect(onlyCall(onConnectError)).toMatchObject({
      reason: 'connect-error',
      attempt: 3
    });

    // A refusal ends the sequence; an ack resets it too.
    socket.reconnect();
    await connect();
    last().serverClose({ code: 1006 });
    await vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(5));
    await awaitAck();
    last().serverSendRaw('44{"message":"no"}');
    expect(onConnectError).toHaveBeenCalledTimes(2);
    expect(onConnectError.mock.calls[1]?.[0]).toMatchObject({ attempt: 1 });
  });

  it('leaves the context fields undefined on a hand-made error', () => {
    const error = new SocketIoConnectError('x');
    expect(error.attempt).toBeUndefined();
    expect(error.elapsedMs).toBeUndefined();
    expect(error.phase).toBeUndefined();
  });
});

describe('reconnecting from onConnectError', () => {
  it('runs after keepline has settled the refusal, so reconnect() starts a clean attempt', async () => {
    const seen: Array<{ status: string; closes: number[] }> = [];
    const onClose = vi.fn();
    const onConnectError = vi.fn(() => {
      seen.push({
        status: socket.status,
        closes: ofType(events, 'close').map((close) => close.code)
      });
      if (seen.length === 1) socket.reconnect();
    });
    const io = socketIo<ServerEvents, ClientEvents>({
      socketFactory: mockSocketFactory,
      onConnectError
    });
    const events: KeeplineEvent[] = [];
    const socket = createSocket({
      url: 'ws://example.test/socket.io/?EIO=4&transport=websocket',
      reconnect: { backoff: constantBackoff(10) },
      ...io.options,
      onClose,
      onEvent: (event) => events.push(event as KeeplineEvent)
    });
    created.push(socket);

    await awaitAck();
    last().serverClose({ code: 4401 });

    // The refused attempt is fully reported before the callback runs.
    expect(seen[0]).toEqual({ status: 'closed', closes: [1008] });
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(onClose.mock.calls[0]?.[0]).toMatchObject({
      code: 1008,
      willReconnect: false
    });
    expect(socket.metrics.failedAttempts).toBe(1);

    // reconnect() from inside the callback opens one new attempt at once.
    expect(MockWebSocket.instances).toHaveLength(2);
    expect(socket.status).toBe('connecting');

    // A second refusal is reported the same way and settles closed.
    await awaitAck();
    last().serverSendRaw('44{"message":"still no"}');
    expect(seen[1]).toEqual({ status: 'closed', closes: [1008, 1008] });
    expect(onClose).toHaveBeenCalledTimes(2);
    expect(socket.status).toBe('closed');
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(MockWebSocket.instances).toHaveLength(2);
  });
});

describe('server-side disconnects reconnect', () => {
  it.each([
    ['namespace DISCONNECT (41)', '41', 1000],
    ['Engine.IO close (1)', '1', 1001]
  ])('%s reconnects and re-sends CONNECT', async (_, frame, code) => {
    const onConnectError = vi.fn();
    const { socket, events } = setup({
      auth: () => ({ n: 1 }),
      onConnectError
    });
    await connect();
    last().serverSendRaw(frame);
    expect(onConnectError).not.toHaveBeenCalled();

    expect(ofType(events, 'close')[0]).toMatchObject({
      code,
      willReconnect: true
    });
    expect(socket.status).toBe('reconnecting');
    await vi.waitFor(() => expect(MockWebSocket.instances).toHaveLength(2));
    await connect();
    expect(last().sent).toEqual(['40{"n":1}']);
    expect(socket.status).toBe('open');
    expect(socket.metrics.reconnects).toBe(1);
  });

  it('lets the app veto reconnecting after a kick, as the README shows', async () => {
    const io = socketIo({ socketFactory: mockSocketFactory });
    const socket = createSocket({
      url: 'ws://x.test',
      ...io.options,
      reconnect: {
        shouldReconnect: ({ reason }) =>
          reason !== 'socket.io: server disconnected the namespace'
      }
    });
    created.push(socket);
    await connect();
    last().serverSendRaw('41');
    expect(socket.status).toBe('closed');
  });

  it('sends DISCONNECT before closing on socket.close()', async () => {
    const { socket } = setup({ namespace: '/admin' });
    await connect(last(), '40/admin,{"sid":"s"}');
    socket.close();
    expect(last().sent).toEqual(['40/admin,', '41/admin,']);
    await vi.waitFor(() => expect(socket.status).toBe('closed'));
  });
});

describe('composition', () => {
  it('stays idle without a WebSocket global or a factory', () => {
    vi.stubGlobal('WebSocket', undefined);
    try {
      const io = socketIo();
      expect(io.options.socketFactory).toBeUndefined();
      const socket = createSocket({ url: 'ws://x.test', ...io.options });
      created.push(socket);
      expect(socket.status).toBe('idle');
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('picks up a WebSocket installed after the codec was created', () => {
    vi.stubGlobal('WebSocket', undefined);
    const io = socketIo();
    vi.unstubAllGlobals();
    vi.stubGlobal('WebSocket', MockWebSocket);
    try {
      const socket = createSocket({ url: 'ws://x.test', ...io.options });
      created.push(socket);
      last().acceptConnection();
      last().serverSendRaw(HANDSHAKE);
      expect(last().sent).toEqual(['40']);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('names the mistake when the codec transport was replaced', () => {
    const io = socketIo();
    const events: KeeplineEvent[] = [];
    const socket = createSocket({
      url: 'ws://x.test',
      ...io.options,
      socketFactory: mockSocketFactory,
      onEvent: (event) => events.push(event as KeeplineEvent)
    });
    created.push(socket);
    last().acceptConnection();
    last().serverSendRaw(HANDSHAKE);
    expect(
      String((ofType(events, 'decode-error')[0]?.error as Error).message)
    ).toMatch(/Pass socketFactory to socketIo\(\), not to createSocket\(\)/);
  });

  it('works with useSocket: open means CONNECT acknowledged', async () => {
    const io = socketIo<ServerEvents, ClientEvents>({
      socketFactory: mockSocketFactory
    });
    const { result } = renderHook(() =>
      useSocket({ url: 'ws://example.test/socket.io/', ...io.options })
    );
    const ws = last();
    act(() => ws.acceptConnection());
    expect(result.current.isOpen).toBe(false);
    await act(async () => {
      ws.serverSendRaw(HANDSHAKE);
      await Promise.resolve();
      ws.serverSendRaw('40{"sid":"s"}');
    });
    expect(result.current.isOpen).toBe(true);
    act(() => {
      io.emit(result.current, 'markRead', 3);
    });
    expect(ws.sent).toEqual(['40', '42["markRead",3]']);
  });
});
