---
"keepline": patch
---

`keepline/socket-io`: a connection that drops before the CONNECT is acknowledged is retried, not treated as a refused connection.

- **A dropped handshake reconnects.** Since 0.7.0, any close after the client's `40` and before the server's acknowledgement was reported as a `1008` refusal, which keepline never retries. A mobile network switching, a proxy or load balancer cutting the connection, or a VPN reconnecting does exactly that (browsers report it as a bare `1006`), so one unlucky moment left the socket down until the page was reloaded, and `onConnectError` reported it as `'closed-before-ack'`. Such a close now keeps its own code, keepline retries it with its usual backoff and `reconnect.attempts` budget, and `onConnectError` is not called.
- **Refusals still stop.** A `44` CONNECT_ERROR (`'connect-error'`), a failing `auth()` (`'auth-failed'`), the server ending the session (`'session-ended'`) and a close with an auth-failure code (`1008`, `3000`, `4001`, `4401`, `4403`, still `'closed-before-ack'`) are refused at once, as before. `1001`/`1012`/`1013`/`1014` are retried, as before.
- **`'closed-before-ack'` now also means "five drops in a row".** So a server that rejects by dropping the connection does not become a retry loop, the fifth consecutive drop after the `40`, with no acknowledged CONNECT in between, is reported once as `'closed-before-ack'` (with `attempt: 5` and the last `closeCode`) and the socket stops, as for any refusal. An acknowledged CONNECT or any refusal resets the count. If `reconnect.attempts` is below 5, keepline's own budget runs out first and the socket settles `gave-up` without an `onConnectError` call.
- **`SocketIoConnectError` says where and when.** New fields: `phase` (`'handshake'`, `'authorizing'` or `'awaiting-ack'`, exported as `SocketIoConnectPhase`), `attempt` (1-based, since the last acknowledged CONNECT or refusal) and `elapsedMs` (from the WebSocket's `open` to the refusal; `undefined` if it never opened). All are `undefined` on an error constructed by hand.

If your `onConnectError` handler filtered out `'closed-before-ack'` with `closeCode: 1006` as network noise, a call with that reason is now a persistent failure and is worth reporting.
