# Changelog

All notable changes to `belisoful/prado-http2` are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Security
- `TH2Session::pump()` drained all of `send()` into an output buffer with no limit. A peer that sent and never read ended a server process with a fatal memory error, which no caller can catch: a PING flood grew memory byte for byte with the input, because nghttp2's flood guard only counts acknowledgements still in its own queue and the pump kept that queue empty. A peer that granted a 2^31-1 flow-control window did the same with response DATA, even under an explicit `writeAsync()` high-water mark. The pump now holds at most about 64 KiB and stops draining nghttp2 past that, so frames wait in nghttp2's queue and stream bytes in their `TH2Stream`. The flood now ends with `http2_session_recv_failed` ("Flooding was detected") from `pump()` after about 0.1 MB, and the writer waits. Affects 1.3.0 to 1.5.0.
- The default `writeAsync()` high-water mark was the peer's stream window, so a peer granting a 2 GiB window let a stream's queue grow without bound. The default is now that window capped at 256 KiB (`TH2Stream::DEFAULT_WRITE_HIGH_WATER_MARK`).
- A client stream merged every 1xx response into its headers. Each block stayed under the 64 KiB header list limit, but the union grew without bound: 1,200 `103` responses (17 MB on the wire) ended a client at a 128 MB `memory_limit`. A 1xx response now goes to `TH2Stream::getInformationalHeaders()` and replaces the one before. Affects every release since 1.0.0.
- Received trailers were merged into the stream's headers and replaced them, so a client could send `authorization`, `cookie`, or `content-type` again in its request trailers and code that read the headers after the body saw those values instead of the ones `onRequest` saw (RFC 9110 §6.5.1). Trailers now go to `TH2Stream::getTrailers()` and leave `getHeaders()` as it was. Affects every release since 1.0.0.
- Under automatic flow control (the default) a body the application did not read was buffered without limit; an anonymous client ended a server process by uploading more than `memory_limit`. A session's streams now hold at most 16 MiB unread together (`TH2Session::DEFAULT_MAX_INCOMING_BUFFER_SIZE`). DATA that would pass the limit is dropped, its stream is reset (RST_STREAM ENHANCE_YOUR_CALM), and `onInvalidFrame` is raised with `error` `TNgHttp2::ERR_FLOW_CONTROL`.
- `TNgHttp2::MIN_VERSION` is now 1.61.0. libnghttp2 1.60.0 processes the CONTINUATION frames of a header block without limit (CVE-2024-28182, fixed upstream in 1.61.0); a 1.60.x library is now reported as `http2_library_too_old`.

### Added
- `TH2Stream::getTrailers()` and `getTrailer($name)`: the trailing header block the peer sent. `pushTrailers()` is the session side.
- `TH2Stream::getInformationalHeaders()`: the latest 1xx response a client stream received, `:status` included. `pushInformationalHeaders()` is the session side.
- `TH2Stream::getHeaderValues($name)`: every value of a header field, kept apart. Repeated `set-cookie` fields were joined with `, `, and a cookie whose `Expires` holds a comma could not be split back (RFC 9110 §5.3). `getHeader()` still returns the joined form. `mergeHeaderValues()` is the session side.
- `TH2Options::setMaxIncomingBufferSize($bytes)` / `getMaxIncomingBufferSize()`, `TH2Session::getMaxIncomingBufferSize()`, and `TH2Session::DEFAULT_MAX_INCOMING_BUFFER_SIZE` (16 MiB). Null is the default, `0` turns the limit off.
- `TH2Stream::DEFAULT_WRITE_HIGH_WATER_MARK` (256 KiB).
- `TNgHttp2::ENHANCE_YOUR_CALM` (0x0b) and `TNgHttp2::ERR_FLOW_CONTROL` (-524).
- `TH2Session::normalizeHeaders($headers, $trailers = false)` is public and static: the validation `request()`, `respond()`, `submitTrailers()`, and `sendTrailers()` apply. A subclass may override it; `request()`, `respond()`, and `submitTrailers()` call it through `static::`.

### Changed
- Outgoing headers are checked against more of RFC 9113 and throw `http2_header_invalid` where nghttp2 sent them and the peer reset the stream (-531) or dropped the field: the connection-specific fields of §8.2.2 (`connection`, `keep-alive`, `proxy-connection`, `transfer-encoding`, `upgrade`, and `te` other than `trailers`), a pseudo-header HTTP/2 does not define, a pseudo-header in trailers, and a value that starts or ends with a space or tab (§8.2.1).
- `TH2Stream::sendTrailers()` validates the trailers when it is called. An invalid block was accepted and failed later, inside the data provider, so the exception left a later `send()` or `pump()` and the stream was reset. The trailers are stored normalized.
- DATA on a pushed stream (push enabled explicitly) is returned to the connection window under `ConsumeOnRead` or `NoAutoWindowUpdate`. It was discarded without accounting, and the connection stalled for every stream after 64 KiB of pushed data.

### Upgrading
- Code that read trailers with `getHeader()` or `getHeaders()` reads them with `getTrailer()`/`getTrailers()`. Code that read a 1xx response with `getHeader()` (in `onInformationalResponse`, or a `103`'s `link` after the final response) reads it with `getInformationalHeaders()`. On a client stream `getHeader(':status')` is null until the final response.
- A server whose application collects bodies larger than 16 MiB before reading them raises `TH2Options::setMaxIncomingBufferSize()`, or sets `0`.
- A caller that sent a connection-specific field or a value with leading or trailing whitespace removes or trims it; the call now throws where the stream used to fail on the wire.
- A `writeAsync()` caller that relied on the peer's large window to write without waiting sets `setWriteHighWaterMark()`.
- Install libnghttp2 1.61.0 or newer.

## [1.5.0] - 2026-11-10

### Added
- `TH2Stream::setResetAfterEnd(true)` / `getResetAfterEnd()`: end a stream after a complete response while the peer still sends. The queued bytes, the trailers, and END_STREAM are sent first; the session then submits RST_STREAM with NO_ERROR (RFC 9113 §8.1), nghttp2 closes the stream, and `onClose` is raised. `markLocalClosed()` alone leaves such a stream in the session until the peer ends it, and `close()` discards the queued bytes. No reset is sent when the peer has finished by the time END_STREAM goes out. Set after END_STREAM was sent, the reset is submitted at once.
- `TH2Session::respond($stream, $headers, $endStream)` and `request($headers, $endStream)`: a third (second) argument, false by default. When true this side ends with the headers: the stream is local-closed at once, and with nothing queued and no trailers waiting the HEADERS frame carries END_STREAM. A message ended with `markLocalClosed()` ends on a DATA frame, and nghttp2 holds even an empty DATA frame back while the peer's flow-control window for the stream is zero: a client that advertised `SETTINGS_INITIAL_WINDOW_SIZE` 0 received a `403` and never its end, and a `GET` to such a server never completed. `respond()` on a stream whose local side is closed already ends the same way. An informational (1xx) response never ends the stream.
- A stream set to `ResetAfterEnd` discards the DATA that arrives once this side has finished writing, and raises no `onData` for it. Its END_STREAM frame can wait on the peer's window, and under automatic flow control the buffer grew without limit until then. With `NoAutoWindowUpdate` or `ConsumeOnRead` the session returns the discarded bytes to the connection window; the stream's own window stays closed and holds the peer.
- `TH2Stream::hasEndStreamSent()` and `markEndStreamSent()`: whether the frame that ends this side (DATA or trailing HEADERS with END_STREAM) has left `send()`.
- `TH2Stream::isRemoteClosed()`: whether the peer has finished sending. `eof()` also needs the buffer read.
- `TH2Session::DEFAULT_MAX_CONCURRENT_STREAMS` (100).

### Changed
- A server's `submitSettings()` advertises `SETTINGS_MAX_CONCURRENT_STREAMS => 100` unless the caller gives that id. nghttp2's default is no limit: a client could open any number of streams, and each one a server had answered and ended stayed in the session until the client ended it (20,000 such streams were observed in one session). nghttp2 enforces the advertised limit: a stream over it raises `onInvalidFrame` and no `onRequest`, is refused (RST_STREAM REFUSED_STREAM) until the client has acknowledged the SETTINGS, and ends the connection (GOAWAY PROTOCOL_ERROR) after that.

### Upgrading
- A class that extends `TH2Session` and overrides `respond()` or `request()` adds the new parameter and passes it to the parent. The signatures are `respond(TH2Stream $stream, array $headers, bool $endStream = false): void` and `request(array $headers, bool $endStream = false): TH2Stream`. An override with the 1.4.0 signature is a PHP fatal error when the class loads (`Declaration of ...::respond(...) must be compatible with Prado\IO\Http2\TH2Session::respond(...)`). Code that calls the two methods needs no change, and neither does a PHPUnit mock of `TH2Session`.
- `respond()` on a stream whose local side is closed already (`markLocalClosed()` before it) now puts END_STREAM on the HEADERS frame when nothing is queued and no trailers wait. An empty DATA frame carried it before. A response ended with `markLocalClosed()` after `respond()` is sent as before.
- A server that relied on more than 100 concurrent streams per connection passes its own `TNgHttp2::SETTINGS_MAX_CONCURRENT_STREAMS` to `submitSettings()`. A client that follows the limit queues the requests over it, so they wait where they used to run at once.

## [1.4.0] - 2026-11-10

### Security
- A received header block had no size limit. nghttp2 does not bound the decoded size of a header block and treats `SETTINGS_MAX_HEADER_LIST_SIZE` as advisory, and HPACK lets one 4000-byte table entry be referenced by 1-byte indexes: 147 KB on the wire decoded to a single 574 MB header value. Under a 128 MB `memory_limit` that was a fatal error inside the FFI callback, so one unauthenticated request ended a server process and every connection it held. The session now counts each block's header list size (name length + value length + 32 per field, RFC 9113 §6.5.2). A block over the limit is dropped, its stream is reset (RST_STREAM INTERNAL_ERROR), and `onInvalidFrame` is raised with `error` `TNgHttp2::ERR_TEMPORAL_CALLBACK_FAILURE`; the session stays usable. The limit is 64 KiB by default and applies to request headers, response headers, and trailers.

### Added
- `TH2Options::setMaxHeaderListSize($bytes)` / `getMaxHeaderListSize()`, `TH2Session::getMaxHeaderListSize()`, and `TH2Session::DEFAULT_MAX_HEADER_LIST_SIZE` (65536): the header list limit. Null is the default, `0` turns the limit off. `submitSettings()` advertises it as `SETTINGS_MAX_HEADER_LIST_SIZE` unless the caller gives that id.
- `TH2Options::setConsumeOnRead(true)`: receive backpressure. nghttp2's automatic window updates are off, and each `TH2Stream::read()`, `getContents()`, and `readAsync()` reports the bytes it returns, so the peer's window reopens as the application reads and a stream buffers at most the window. Bytes left unread when a stream closes, or when the application closes it, go back to the connection window. Under the default automatic flow control a stream still buffers whatever the peer sends until it is read; the README now says so ("Limits and flow control").
- `TH2Session::consumeReceived($streamId, $size)`: the session side of the above, called by `TH2Stream`. `nghttp2_session_consume_connection` in the FFI declaration.
- `TH2Stream::getIncomingLength()`: the received bytes buffered and not yet read.
- `TH2Stream::hasHeadersSubmitted()` and `markHeadersSubmitted()`: whether this side's HEADERS were submitted (a client request, or a server `respond()`).
- Error code `http2_header_invalid`: `request()`, `respond()`, and `submitTrailers()` reject a header name that is not a token (one leading colon marks a pseudo-header) and a value with a CR, LF, or NUL character (RFC 9113 §8.2.1). nghttp2 sent them as given, and a peer running nghttp2 dropped the field without notice.
- Composer scripts `coverage`, `coverage-path`, and `coverage-html`; phpunit.xml names `src/` as the coverage source.

### Fixed
- `TH2Stream::close()` on a request the server never answered sent nothing once the peer had finished (every `curl` GET): with no response submitted the stream has no data provider, so the resume was a no-op, the client waited forever, and the stream stayed in the session. Such a stream is now reset (RST_STREAM CANCEL).
- `TH2Session::close()` raised no `onClose` for the streams still open, so a handler never learned of a connection that dropped (the pump closes the session when the transport ends). `onClose` is now raised for each of them, after the session is closed; the first Throwable a handler raises is rethrown once every stream was reported. A session collected without `close()` raises none.
- A `TCancellationToken` cancelled between a wake that did not satisfy the wait and the fiber's resume (`awaitResponse()` after a 1xx response; `writeAsync()`/`waitWritable()` after a partial drain) surfaced as `Error: Must call suspend() before calling throw()`. The wait now throws the token's `TCancelledException`.
- An `onClose` handler that threw left the closed stream in the session until the session closed.
- `sendTrailers()` did not wake a fiber waiting in `writeAsync()`, as `markLocalClosed()` does.
- `send()` lost the bytes it had already drained when nghttp2 failed to produce output; they are kept for the next `send()`.

### Changed
- `pradosoft/prado` (`^4.4@dev`) is a requirement of the package, as it is of `prado-websocket`. The classes extend `TComponent`, implement PSR-7's `StreamInterface`, and use `Prado\IO\Async`; composer previously installed the package beside any framework version.
- CI installs the php-cs-fixer and PHPStan versions composer.json pins, fails a test step when any test is skipped, runs with `contents: read` permissions, and has a job on Ubuntu 24.04 (libnghttp2 1.59.0) that checks the library is reported as `http2_library_too_old` on PHP 8.2, 8.4, and 8.5.
- `Http2TlsAlpnTest` fails when a TLS handshake fails (it skipped), and the functional suite serves `curl --http2` over TLS through `pump()`.
- phpunit.xml sets `failOnWarning` and `failOnRisky`. php-cs-fixer skips `build/`.
- `@since` tags name the release each member first shipped in: the five classes from 0.9.0 said 1.0.0, and members added in 1.0.0 to 1.3.0 without a tag read as the class version.

### Upgrading
- A header block over 64 KiB now resets its stream. A session that must accept larger header lists sets `TH2Options::setMaxHeaderListSize()`; advertising a larger `SETTINGS_MAX_HEADER_LIST_SIZE` through `submitSettings()` does not raise the enforced limit.
- `onClose` handlers now also run from `TH2Session::close()`, with the session already closed: a handler that calls the session there gets `http2_session_closed`. Code that raised its own close events for the streams still open at shutdown can drop that.
- `request()`, `respond()`, and `submitTrailers()` throw `http2_header_invalid` for a name or a value HTTP/2 forbids, where the field used to be sent.
- `TH2Stream::close()` on an unanswered server stream sends RST_STREAM. To refuse a request with a status, `respond()` first.

## [1.3.0] - 2026-11-03

### Added
- Error code `http2_session_busy`: `receive()` throws it while any nghttp2 call on the session is in progress, and `send()` throws it while another `send()` is in progress (a `send()` from inside a `receive()` handler stays allowed). A nested `receive()` re-entered nghttp2's inbound state machine with a frame half processed, and a nested `send()` reported the frame in progress twice. PHP permits a fiber switch inside an FFI callback, so with PRADO 4.4's fibers on the event loop (`Prado\IO\Async`) a handler that waited on the loop (`TAsync::sleep()`, `TFuture::await()`) left nghttp2 mid-call while the loop ran, and the loop's next `receive()` on the session was such a re-entry. A handler that waits hands the work to `TAsync::run()` and returns (README, "Event loops and fibers").
- `TH2Stream::readAsync($length, $token = null)` and `waitReadable($token = null)`: the fiber-aware read, with the `TAsyncStream::read()` contract. Buffered bytes return at once; an empty buffer with the peer still sending suspends the current fiber on the PRADO 4.4 event loop until `receive()` delivers DATA or the remote side closes; `''` means end of stream. A `TCancellationToken` ends the wait with its `TCancelledException`; one fiber waits to read per stream, and a second concurrent read wait throws. A worker fiber started with `TAsync::run()` from `onRequest` consumes a request body as it arrives without polling `onData`. `read()` and `getContents()` are unchanged.
- `TH2Stream::writeAsync($bytes, $token = null)` and `waitWritable($token = null)`: the fiber-aware write with backpressure. The bytes are queued in full, then the fiber suspends while more than the high-water mark is queued; each drain into DATA frames resumes it to re-check. `WriteHighWaterMark` (`get`/`set`) defaults to the peer's remaining flow-control window for the stream; `getOutgoingLength()` is the queued byte count. A close while the fiber waits throws; a cancelled token throws and leaves the bytes queued.
- `TH2Stream::awaitResponse($token = null)` and `hasFinalResponse()`: a client fiber waits for the final response headers (a `:status` other than 1xx); a 1xx keeps the wait going, and a stream that ends first throws.
- `TH2Session::pump(TAsyncStream $transport, $token = null)`: drives a session over a transport on the event loop. Each round drains `send()`, writes what the non-blocking transport accepts and holds the rest, waits until the transport is readable, accepts more of the held output, or a submit queued output, and feeds what it reads to `receive()`. The pump keeps reading while its own output waits, so two pumped peers that both send more than the socket buffer holds (an RFC 8441 tunnel streaming both ways) make progress. It returns once nothing is held and the session wants no more I/O, and throws `TCancelledException` when the token is cancelled, with the session open and the held output kept for the next `send()`. End of stream on the transport, or a read or write that fails (a peer reset), closes the session. Error codes `http2_pump_in_progress` (a second pumper) and `http2_pump_transport` (a transport whose inner stream owns no open resource).
- `TH2Session::getStreamRemoteWindowSize($streamId)` and `getRemoteWindowSize()`: the peer's remaining flow-control windows; `nghttp2_session_get_stream_remote_window_size` and `nghttp2_session_get_remote_window_size` in the FFI declaration.

### Changed
- Validated against PRADO 4.4 master with fibers on the event loop: the extension uses none of the changed API. The framework now requires `revolt/event-loop`, which arrives through `pradosoft/prado`; a unit test drives the `TAsync::run()` hand-off on the default loop and skips when the async API is absent.
- Validated against PRADO 4.4 #1419 (`13f3602fd`): `TSocketServerModule::serve()` makes its `EventLoop` the `TAsync` loop while serving, so the fibers that session handlers start resume on a `TSocketReactor` server too, and `TRevoltEventLoop::stop()` outside a run does nothing. The extension's waits and the pump use `TAsync::getLoop()` and never call `stop()`; a unit test pumps a client and a server on a `TSocketReactor` loop.
- Validated against PRADO 4.4 #1437 (`9a1dfccc0`): a message from a message file is an ICU MessageFormat pattern. Every `http2_*` message parses as ICU and formats as before; `THttp2ExceptionTest` checks this.

### Upgrading
- `receive()` from inside any event handler, and `send()` from inside an `onFrameSent` handler, now throw `http2_session_busy`. A handler that needs the result of a nested call hands the work to `TAsync::run()` and returns; a `send()` from inside a `receive()` handler still works.

## [1.2.1] - 2026-10-07

### Fixed
- `TNgHttp2::isAvailable()` and `ffi()` crashed PHP 8.4 and 8.5 (a segmentation fault) when the only libnghttp2 found was older than 1.60.0, such as Ubuntu 24.04's 1.59.0, instead of reporting it as too old. PHP caches a struct field lookup per opline, keyed on the raw type pointer, and never invalidates it; the 1.2.0 version probe created and freed one FFI instance per candidate library, so a later instance's type could reuse a freed address and the stale field descriptor was read (a use-after-free in PHP's FFI extension, which on PHP 8.2 and 8.3 can misread the version silently). Every FFI instance the binding creates is now held for the life of the process, including the binding `setLibraryPath()` replaces, and each candidate is probed once with its result cached.

## [1.2.0] - 2026-10-07

### Added
- `TNgHttp2::MIN_VERSION` (`1.60.0`, where nghttp2's `nghttp2_ssize` API arrived). Each candidate library is probed for its version before the full declaration is bound; an older one is reported through the new error code `http2_library_too_old` (version found, path, version required) instead of a symbol-resolution failure.
- Error code `http2_header_duplicate`: `request()`, `respond()` and `submitTrailers()` reject a header name given twice in different letter case. Pseudo-headers are sent first whatever the given order (RFC 9113 §8.3); `request()` keeps the normalized order on the stream.
- `TNgHttp2::FRAME_PUSH_PROMISE`, `TNgHttp2::ERR_TEMPORAL_CALLBACK_FAILURE`, `TNgHttp2::ERR_PUSH_DISABLED`; `nghttp2_submit_push_promise` in the FFI declaration.
- `TH2Stream` tracks a consumed offset per buffer (`IncomingOffset`, `OutgoingOffset` self-encapsulated accessors) and compacts once the consumed prefix is large.

### Fixed
- A Throwable raised by an event handler (or by the extension) inside an nghttp2 callback was a PHP fatal error ("Throwing from FFI callbacks is not allowed") that ended the process. It is now held while nghttp2 finishes the `receive()`/`send()` call and rethrown from that call; the remaining frames are still processed and the session stays usable. Bytes a throwing `send()` produced are returned by the next `send()`. A Throwable inside the data provider resets only its stream (`NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE`).
- `TH2Session::close()` from inside an event handler freed the nghttp2 session while it was executing (a segmentation fault). The PHP side now closes at once and nghttp2 is freed when the call returns.
- A server PUSH_PROMISE polluted the client's request stream: its header block was kept as pending headers under the request stream's id and merged into the real response, so the request's `:path` became the pushed path. Push header blocks are ignored, `handleBeginHeaders()` resets the pending block, and `handleStreamClose()` drops the block of a stream reset mid-HEADERS.
- `TH2Stream::close()` and `detach()` never ended the stream on the wire: a headers-only response's deferred provider was never resumed, so the peer waited for END_STREAM forever. `close()` now cancels a peer that is still sending (RST_STREAM CANCEL) or ends the local side (END_STREAM) when the peer has finished, is idempotent, and `pushIncoming()` drops bytes for a detached stream instead of buffering them.
- Draining a large body was quadratic: `drainOutgoing()` rebuilt the remaining buffer for every 16 KiB frame (16 MiB took 0.78 s in-process; now 0.05 s). `read()` had the same shape.
- A regular header placed before the pseudo-headers passed submit and the peer reset the stream (the client saw only `onClose`, the server never raised `onRequest`).
- `mergeHeaders()` renumbered a digit-only header name (`array_merge`), so `getHeader('123')` returned null after a merge.
- `sendTrailers()` after the body had already ended was silently dropped; it now throws `RuntimeException`, as `write()` does.
- The package `homepage`, the `@link` tag in every class header, and the README install command named `pradosoft/prado-http2`; the package is `belisoful/prado-http2`.

### Changed
- A client session declines server push: `submitSettings()` adds `SETTINGS_ENABLE_PUSH => 0` unless the caller sets that id (pushed streams have no `TH2Stream` and are discarded in any case).
- CI runs on `ubuntu-26.04`: Ubuntu 24.04's libnghttp2 1.59.0 predates the API this binding declares, so FFI failed to load there and every nghttp2 test was skipped on every run while the workflow stayed green. A step now fails the run when the library or an HTTP/2 `curl` is unusable.
- PHP 8.2 is the minimum (`"php": ">=8.2.0"`), following PRADO 4.4, which dropped PHP 8.1 (pradosoft/prado#1290). CI covers PHP 8.2 to 8.5 and the Composer platform is 8.2.
- PHPStan runs at level 4 with `treatPhpDocTypesAsCertain: false`, matching the framework.
- CI uses `actions/checkout@v7` and `actions/cache@v6`; the dependency cache keys on `composer.json` per PHP version (the lock file is not committed) and the job times out after 30 minutes.
- Development dependencies pin `friendsofphp/php-cs-fixer` 3.95.27 and `phpstan/phpstan` 2.3.0, the versions PRADO pins.

### Upgrading
- Run on PHP 8.2 or later. PHP 8.1 is no longer supported: PRADO 4.4 does not install on it.
- libnghttp2 1.60.0 or newer is required (it always was; the failure is now named). Ubuntu 24.04 ships 1.59.0.
- An exception thrown by an event handler now surfaces from `receive()` or `send()` instead of ending the process; catch it there. A client that relies on server push must pass `SETTINGS_ENABLE_PUSH => 1` to `submitSettings()`. `TH2Stream::close()` now sends RST_STREAM or END_STREAM; use `markLocalClosed()` to finish a body gracefully, as before.

## [1.1.0] - 2026-09-22

### Added
- `TH2Stream::markClosed()`: marks both directions closed without touching the session. The session calls it when nghttp2 closes a stream (peer reset, completion) and when the session closes; buffered bytes stay readable, a write throws.
- Error code `http2_session_closed`: every nghttp2 call on a closed `TH2Session` throws it instead of touching freed memory. `resumeStream()` becomes a no-op and `wantsIo()` returns false on a closed session.
- Server-side trailers: a second HEADERS frame on a request stream merges into the stream's headers and raises `onTrailers` (it previously raised `onRequest` again and dropped the trailers).
- Repeated received header fields keep every value: `cookie` crumbs rejoin with `; ` (RFC 9113 §8.2.3), any other name combines with `, ` (RFC 9110 §5.3). Previously the last value won.
- Header names are lowercased on submit (RFC 9113 §8.2.1); nghttp2 rejected an uppercase name.
- `TH2Options` follows the self-encapsulation convention (`get*Direct()`/`set*Direct()`).
- CI matrix covers PHP 8.4 and 8.5 (8.1 through 8.5 in total), runs weekly against PRADO `master`, and can be dispatched manually.
- `CHANGELOG.md`.

### Fixed
- Sessions are held weakly in the callback routing registry, so an unreferenced `TH2Session` is collected and its nghttp2 session freed. Previously every session that was not closed explicitly stayed alive for the process.
- The FFI declaration of `nghttp2_ssize` is `ptrdiff_t` (a C `long` is 32-bit on Windows, so DATA-provider return values and `mem_send2` lengths were truncated there) and `nghttp2_info` keeps the header's field order (`version_num` was declared last).
- Callbacks resolve their session through the FFI instance they were built with; a `TNgHttp2::setLibraryPath()` re-bind (or a failed one) can no longer throw inside an FFI callback.
- A stream the peer reset or that completed reports `isWritable()` false and rejects a write, rather than queuing bytes nghttp2 never sends.

### Changed
- Development dependencies track the PRADO `master` branch through the sibling `../prado` path repository; PHPStan runs at level 3 with `phpVersion` 8.1 to 8.5, matching the framework.
- `friendsofphp/php-cs-fixer` constraint raised to `^3.95`.
- README, CLAUDE.md, and AGENTS.md describe the closed-state, trailer, and header rules and the wider CI matrix.

## [1.0.0] - 2026-06-24

### Added
- `TH2Alpn`: advertises the `h2` ALPN protocol in an `ssl` stream context and reads the negotiated protocol back (`negotiatedProtocol()`, `negotiatedH2()`, `requireH2()`), with error code `http2_alpn_not_negotiated`. A functional test completes a real in-process TLS handshake.
- Sending trailers: `TH2Stream::sendTrailers()` and `TH2Session::submitTrailers()` end a body with a trailing header block.
- Client-side HEADERS classification: `onResponse` (final), `onInformationalResponse` (1xx), and `onTrailers`.
- Full PSR-7 `StreamInterface` conformance for `TH2Stream` (detached state, `read()`/`getContents()`/`write()` throw when closed, `__toString()` never throws).
- Composer metadata under `extra.prado` (`error-messages`, `class-map`); the bootstrap module was removed.

### Fixed
- `TH2Stream::markLocalClosed()` resumes a deferred stream so an empty or finite body emits END_STREAM.
- The `error_callback2` closure accepts the `const char*` message FFI already converted to a PHP string.
- Each session captures the shared data provider and closures, so a `TNgHttp2::setLibraryPath()` re-bind cannot strand it.

## [0.9.0] - 2026-06-12

### Added
- Initial release: `TNgHttp2` FFI binding over the system `libnghttp2`, `TH2Session` (server and client, memory I/O, shared callbacks), `TH2Stream` (duplex PSR-7 stream), `TH2Options`, `THttp2Exception`, in-process unit tests, and a `curl --http2-prior-knowledge` interoperability test.

[1.5.0]: https://github.com/belisoful/prado-http2/compare/v1.4.0...v1.5.0
[1.4.0]: https://github.com/belisoful/prado-http2/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/belisoful/prado-http2/compare/v1.2.1...v1.3.0
[1.2.1]: https://github.com/belisoful/prado-http2/compare/v1.2.0...v1.2.1
[1.2.0]: https://github.com/belisoful/prado-http2/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/belisoful/prado-http2/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/belisoful/prado-http2/compare/v0.9.0...v1.0.0
[0.9.0]: https://github.com/belisoful/prado-http2/releases/tag/v0.9.0
