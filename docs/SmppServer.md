# SmppServer

`JamaaTech.Smpp.Net.Server` adds an event-driven SMPP server to JamaaSMPP. It listens on TCP, accepts multiple ESME connections, and lets the owning application authenticate binds and handle requests. The server uses the existing PDUs, `StreamParser`, `PDUTransmitter`, and response handlers; it does not depend on `SmppClient`.

The Server assembly targets .NET Framework 4.8, .NET Standard 2.0, and .NET 8.0.

## Quick start

```csharp
using System;
using JamaaTech.Smpp.Net.Lib;
using JamaaTech.Smpp.Net.Lib.Protocol;
using JamaaTech.Smpp.Net.Server;

public static class SmppServerExample
{
    public static void Run()
    {
        SmppServerSession receiptSession = null;

        using (var server = new SmppServer())
        {
            server.Properties.IPAddress = System.Net.IPAddress.Any;
            server.Properties.Port = 2775;
            server.Properties.SystemID = "MySMSC";

            // BindRequestReceived is synchronous. The reply is sent when this handler returns.
            server.BindRequestReceived += (sender, args) =>
            {
                if (args.Request.SystemID != "esme1" || args.Request.Password != "secret")
                {
                    args.Response.Header.ErrorCode = SmppErrorCode.ESME_RINVPASWD;
                }
            };

            // This notification is off-thread. Do not use it to impose an observer order
            // relative to ClientConnected.
            server.ClientBound += (sender, args) => receiptSession = args.Session;

            // RequestReceived is synchronous. Start with args.Response and change its fields.
            server.RequestReceived += (sender, args) =>
            {
                switch (args.Request)
                {
                    case SubmitSm submit:
                        ((SubmitSmResp)args.Response).MessageID = StoreMessage(submit);
                        break;

                    case QuerySm query:
                        ((QuerySmResp)args.Response).FinalDate = "260101000000000+";
                        break;

                    default:
                        // A subscriber acknowledges responsibility. ROK is not proof that an
                        // application actually handled or stored a request.
                        if (args.Response != null)
                        {
                            args.Response.Header.ErrorCode = SmppErrorCode.ESME_RSYSERR;
                        }
                        break;
                }
            };

            server.ClientDisconnected += (sender, args) =>
                Console.WriteLine($"{args.Session.SystemID} left: {args.Reason}");

            server.Start();
            Console.WriteLine($"Listening on port {server.Properties.BoundPort}");

            // Later, after ClientBound has supplied a bound receiver/transceiver session,
            // the application can push a delivery receipt.
            if (receiptSession != null && receiptSession.IsAlive)
            {
                var deliver = new DeliverSm(server.Properties.SmppEncodingService)
                {
                    EsmClass = EsmClass.DeliveryReceipt
                };
                deliver.SourceAddress.Ton = TypeOfNumber.Alphanumeric;
                deliver.SourceAddress.Address = "1234";
                deliver.DestinationAddress.Address = "esme1";
                deliver.SetMessageText(
                    "id:42 submit date:2601010000 done date:2601010001 stat:DELIVRD err:000",
                    DataCoding.ASCII);

                DeliverSmResp response = (DeliverSmResp)receiptSession.SendPdu(deliver, 5000);
                Console.WriteLine($"Delivery receipt status: {response.Header.ErrorCode}");
            }
        }
    }

    private static string StoreMessage(SubmitSm submit)
    {
        // Application-specific persistence goes here.
        return "42";
    }
}
```

Set `Port` to `0` in tests or examples that need a free port, then read `Properties.BoundPort` after `Start()`.

## Events and ordering

| Event | Delivery | Purpose |
|---|---|---|
| `BindRequestReceived` | Synchronous | Authenticate a bind and optionally reject `args.Response` |
| `RequestReceived` | Synchronous | Handle a permitted bound-session request and fill its response |
| `ClientConnected` | Off-thread | A connection is wired and about to start parsing |
| `ClientBound` | Off-thread | A bind succeeded and its response was sent |
| `ClientDisconnected` | Off-thread, exactly once per session | The first terminal transition and its reason |
| `PduError` | Off-thread | A malformed PDU, byte dump, header, and optional PDU |
| `ServerError` | Off-thread | Listener/accept errors or application request-handler exceptions |
| `StateChanged` | Off-thread | The listener started or reached terminal shutdown |

The two request events must be synchronous because their response values are used immediately. All other public events are dispatched independently with per-handler exception isolation. Consequently, **observer execution order is not guaranteed**, including between `ClientConnected` and `ClientBound`. An application must not infer protocol order from the order in which these independent notifications happen to run.

An exception from `BindRequestReceived` or `RequestReceived` travels back to the session. The session reports it through `HandlerException`/`ServerError`, answers with `ESME_RSYSERR`, and closes a failed bind. Exceptions in off-thread event handlers are logged and do not terminate the accept loop.

## Configuration

| Property | Default | Behavior |
|---|---:|---|
| `IPAddress` | `IPAddress.Any` | Listening address |
| `Port` | `2775` | `0` selects a free port |
| `BoundPort` | `0` | Read-only; valid after `Start()` and reset on shutdown |
| `SystemID` | `JamaaSMPP` | Placed in the default bind response |
| `MaxConnections` | `1000` | `0` means unlimited; an over-limit accepted socket is closed |
| `BindTimeout` | `30000` | Milliseconds before closing an unbound connection; `0` disables |
| `IdleTimeout` | `0` | Milliseconds without bound-session activity; `0` disables |
| `MaxPduLength` | `128 KiB` | Per-parser limit, including the 16-byte header |
| `DefaultResponseTimeout` | `5000` | Default response wait assigned to every session |
| `Backlog` | `100` | Passed to `TcpListener.Start` |
| `SmppEncodingService` | A new service | Shared by sessions for PDU encoding |

## Request routing

| Received | Session state | Server/session action |
|---|---|---|
| `bind_*` | Open | Raise `BindRequestReceived`, validate and send the reply. A successful bind is committed before the response; `ClientBound` follows a successful send |
| `bind_*` | Bound | Reply `ESME_RALYBND`; do not raise a request event |
| `enquire_link` | Bound | Reply ROK automatically; do not raise a request event |
| `enquire_link` | Open | Reply `ESME_RINVBNDSTS` |
| `unbind` | Bound | Reply ROK and close with `UnbindRequested` |
| `unbind` | Open | Reply `ESME_RINVBNDSTS`, then close with `UnbindRequested` |
| `outbind` | Any live state | Reply GenericNack with `ESME_RINVCMDID`; never raise it or call its broken default-response method |
| Other request | Open | Return its default error response with `ESME_RINVBNDSTS`, or GenericNack if it has no response |
| Other request | Bound, wrong source/session | Return `ESME_RINVBNDSTS`; do not raise it |
| Other request | Bound and permitted | Raise `RequestReceived` with the default response, or `null` when the request has no response |
| Response | Live | Update activity and correlate it with an expected server-initiated request |
| Malformed body | Live | Send the appropriate default error response or GenericNack; `outbind` is special-cased |
| Invalid length/fatal parser error | Any | Best-effort GenericNack, then mandatory socket closure |

A replacement response must preserve both the request sequence number and expected response command type. A mismatch, a null replacement for a request that requires a response, or a handler exception produces the preserved default response with `ESME_RSYSERR`.

## Fail-closed defaults

**When no application handler is subscribed, the server does not acknowledge work as successful.**

| Request | Reply when the relevant handler has no subscriber |
|---|---|
| `bind_*` | `ESME_RBINDFAIL`, followed by closure |
| `submit_sm` | `ESME_RSUBMITFAIL` |
| `data_sm` | `ESME_RSYSERR` |
| `query_sm` | `ESME_RQUERYFAIL` |
| `cancel_sm` | `ESME_RCANCELFAIL` |
| `replace_sm` | `ESME_RREPLACEFAIL` |
| Anything else with a response | `ESME_RSYSERR` |

Once the relevant handler is subscribed, the preset response remains **ROK unless the application changes it**. There is no implicit “handled” detection: merely attaching an empty handler changes the default from failure to success. Applications should explicitly set an error in their default branch for unsupported operations.

## Threading and response correlation

- One task runs the accept loop. Each accepted connection has one `StreamParser` thread, which is suitable for hundreds of connections but is a known limit at tens of thousands.
- Bind, unbind, and terminal close transitions are serialized per session. A queued normal request cannot observe a half-committed bind.
- Normal bound-session request handlers may run concurrently. Replies can therefore be reordered; this is legal because SMPP correlates responses by sequence number.
- One approximately 250 ms timer sweeps bind and idle timeouts with reentrancy protection. The session's first-terminal-transition gate prevents a timeout from replacing a bind or an earlier close reason.
- `LastActivityUtc` advances on received requests/responses and successfully sent PDUs.
- Server sessions explicitly use `ConcurrentResponseHandler`, not the global factory default. A pending-request adapter rejects unsolicited and late responses instead of retaining attacker-controlled sequence numbers.
- `SendPdu` supports server-initiated `DeliverSm`, `DataSm`, `AlertNotification`, `EnquireLink`, and `Unbind`. Source and bind-state rules are enforced.
- There is no automatic server-initiated keepalive; on-demand `SendPdu(new EnquireLink(...))` is supported.

Existing response handlers clamp explicit waits below 5000 ms to their default timeout. Consequently, a response timeout is not necessarily the requested upper bound and does not include time spent acquiring the TCP send lock. `SendPduAsync` performs an asynchronous socket send followed by the existing synchronous response wait. Its cancellation token can cancel waiting for the send lock, but not an in-flight socket send or the response wait.

## Shutdown and disposal

`Shutdown()` stops the listener and timeout sweeper, snapshots the sessions, and starts each graceful close in parallel. A bound session gets a separate external one-second unbind deadline. Every close is followed by force-close/cleanup, even if sending or waiting fails or blocks. Any sessions still alive after the graceful phase are forcibly ended.

Internal sockets and dictionary state are cleaned up before `Shutdown()` returns. Public disconnect/state notifications are off-thread and may be observed afterward. `Restart()` invalidates stale accept and timer callbacks with a generation check, and `Dispose()` is idempotent.

## Errors and limits

- `Start()` throws `SmppServerException` if the port cannot be bound; details are also available through `LastException`.
- Invalid PDU lengths below 16 bytes or above `MaxPduLength` are rejected before command creation or body allocation. The server makes a best-effort GenericNack reply and always closes the stream.
- `MaxPduLength` is a configured compatibility limit, not a substitute for firewall or peer authentication.
- TLS and automatic server keepalive are not included.
