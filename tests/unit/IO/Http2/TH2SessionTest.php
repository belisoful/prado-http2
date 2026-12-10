<?php

use Prado\Exceptions\TCancelledException;
use Prado\Exceptions\TPhpErrorException;
use Prado\IO\Async\TAsync;
use Prado\IO\Async\TAsyncStream;
use Prado\IO\Async\TCancellationToken;
use Prado\IO\Http2\TH2Options;
use Prado\IO\Http2\TH2Session;
use Prado\IO\Http2\TH2Stream;
use Prado\IO\Http2\THttp2Exception;
use Prado\IO\Http2\TNgHttp2;
use Prado\IO\Socket\TSocketReactor;
use Prado\IO\Socket\TSocketStream;

/**
 * Drives a server and a client {@see TH2Session} against each other in-process (h2c, no sockets
 * or TLS), exercising the full RFC 8441 Extended CONNECT path and bidirectional DATA.
 * Skipped when libnghttp2 is unavailable.
 */
class TH2SessionTest extends PHPUnit\Framework\TestCase
{
	protected function setUp(): void
	{
		if (!TNgHttp2::isAvailable()) {
			$this->markTestSkipped('libnghttp2 is not available.');
		}
	}

	public function testExtendedConnectAndBidirectionalData()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL => 1]);
		$client->submitSettings([]);

		$serverIncoming = '';
		$clientIncoming = '';
		$status = null;
		$accepted = false;
		$serverStream = null;

		$server->attachEventHandler('onRequest', function ($session, $stream) use (&$accepted, &$serverStream, $server) {
			if ($stream->getHeader(':method') === 'CONNECT' && $stream->getHeader(':protocol') === 'websocket') {
				$server->respond($stream, [':status' => '200']);
				$serverStream = $stream;
				$accepted = true;
			}
		});
		$server->attachEventHandler('onData', function ($session, $stream) use (&$serverIncoming) {
			$serverIncoming .= $stream->getContents();
		});
		$client->attachEventHandler('onResponse', function ($session, $stream) use (&$status) {
			$status = $stream->getHeader(':status');
		});
		$client->attachEventHandler('onData', function ($session, $stream) use (&$clientIncoming) {
			$clientIncoming .= $stream->getContents();
		});

		$clientStream = $client->request([
			':method' => 'CONNECT',
			':protocol' => 'websocket',
			':scheme' => 'https',
			':path' => '/chat',
			':authority' => 'example.com',
			'sec-websocket-version' => '13',
		]);
		$clientStream->write('hello from client');

		$server->receive($client->send());        // CONNECT + DATA -> server accepts
		$client->receive($server->send());         // 200 -> client

		self::assertTrue($accepted, 'The server accepted the Extended CONNECT.');
		self::assertSame('200', $status, 'The client saw the 200 response.');
		self::assertSame('hello from client', $serverIncoming);
		self::assertInstanceOf(TH2Stream::class, $serverStream);

		$serverStream->write('world from server');
		$client->receive($server->send());         // DATA -> client
		self::assertSame('world from server', $clientIncoming);

		$server->close();
		$client->close();
	}

	public function testStreamIsADuplexStreamInterface()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL => 1]);
		$client->submitSettings([]);

		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server) {
			$server->respond($stream, [':status' => '200']);
		});

		$clientStream = $client->request([
			':method' => 'CONNECT',
			':protocol' => 'websocket',
			':scheme' => 'https',
			':path' => '/',
			':authority' => 'h',
		]);
		self::assertInstanceOf(\Psr\Http\Message\StreamInterface::class, $clientStream);
		self::assertTrue($clientStream->isWritable());
		self::assertFalse($clientStream->isSeekable());
		self::assertSame('CONNECT', $clientStream->getHeader(':method'));

		$server->receive($client->send());
		$client->receive($server->send());

		// Server writes; client reads via the StreamInterface read()/getContents().
		$serverStream = $server->getStream($clientStream->getStreamId());
		$serverStream->write('payload');
		$client->receive($server->send());
		self::assertSame('payload', $clientStream->read(4096));

		$server->close();
		$client->close();
	}

	public function testFiniteResponseBodyEndsTheStream()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server) {
			$server->respond($stream, [':status' => '200', 'content-type' => 'text/plain']);
			$stream->write('hello body');
			$stream->markLocalClosed();          // flush the body, then END_STREAM
		});

		$status = null;
		$body = '';
		$closed = false;
		$client->attachEventHandler('onResponse', function ($session, $stream) use (&$status) {
			$status = $stream->getHeader(':status');
		});
		$client->attachEventHandler('onData', function ($session, $stream) use (&$body) {
			$body .= $stream->getContents();
		});
		$client->attachEventHandler('onClose', function () use (&$closed) {
			$closed = true;
		});

		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$request->markLocalClosed();             // a GET has no body — end the request

		for ($i = 0; $i < 8 && !$closed; $i++) {
			$server->receive($client->send());
			$client->receive($server->send());
		}

		self::assertSame('200', $status);
		self::assertSame('hello body', $body);
		self::assertTrue($closed, 'The response stream ended (END_STREAM).');

		$server->close();
		$client->close();
	}

	public function testStreamCloseRaisesOnCloseBothSides()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$serverClosed = 0;
		$clientClosed = 0;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '200']);
			$stream->markLocalClosed();
		});
		$server->attachEventHandler('onClose', function () use (&$serverClosed) {
			$serverClosed++;
		});
		$client->attachEventHandler('onClose', function () use (&$clientClosed) {
			$clientClosed++;
		});

		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$request->markLocalClosed();
		for ($i = 0; $i < 8 && ($serverClosed === 0 || $clientClosed === 0); $i++) {
			$server->receive($client->send());
			$client->receive($server->send());
		}

		self::assertSame(1, $serverClosed, 'The server raised onClose once.');
		self::assertSame(1, $clientClosed, 'The client raised onClose once.');
		$server->close();
		$client->close();
	}

	public function testGetStreamReturnsRegisteredStreamAndNullOtherwise()
	{
		$client = new TH2Session(false);
		$client->submitSettings([]);
		self::assertNull($client->getStream(1), 'No stream yet.');
		$stream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		self::assertSame($stream, $client->getStream($stream->getStreamId()));
		self::assertNull($client->getStream(999), 'Unknown id is null.');
		$client->close();
	}

	public function testReceiveRejectsInvalidInput()
	{
		$server = new TH2Session(true);
		$server->submitSettings([]);
		$this->expectException(THttp2Exception::class);
		$server->receive('this is not a valid HTTP/2 client connection preface');
	}

	public function testMultiplexedStreamsAreIndependent()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '200']);
			$stream->write('reply' . $stream->getHeader(':path'));
			$stream->markLocalClosed();
		});
		$received = [];
		$client->attachEventHandler('onData', function ($s, $stream) use (&$received) {
			$received[$stream->getStreamId()] = ($received[$stream->getStreamId()] ?? '') . $stream->getContents();
		});

		$a = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/a']);
		$a->markLocalClosed();
		$b = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/b']);
		$b->markLocalClosed();
		self::assertNotSame($a->getStreamId(), $b->getStreamId(), 'Two streams, distinct ids.');

		for ($i = 0; $i < 8 && count($received) < 2; $i++) {
			$server->receive($client->send());
			$client->receive($server->send());
		}

		self::assertSame('reply/a', $received[$a->getStreamId()] ?? null);
		self::assertSame('reply/b', $received[$b->getStreamId()] ?? null);
		$server->close();
		$client->close();
	}

	public function testCloseIsIdempotent()
	{
		$session = new TH2Session(true);
		$session->submitSettings([]);
		$session->close();
		$session->close();             // no error on a second close
		self::assertNull($session->getStream(1));
	}

	public function testRequestHeaderBuffersAreFreedNotLeaked()
	{
		// Regression: FFI header buffers must be owned (auto-freed) after the submit, not leaked.
		// A 16 KB header padding widens the leak signal: leaking every buffer would add ~8 MB over
		// 500 iterations, so the 1 MB ceiling catches even a partial (>~12%) leak while tolerating
		// the interpreter's own steady-state noise.
		$pad = str_repeat('a', 16384);
		$once = function () use ($pad) {
			$client = new TH2Session(false);
			$client->submitSettings([]);
			$client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/', 'x-pad' => $pad]);
			$client->send();
			$client->close();
		};

		for ($i = 0; $i < 50; $i++) {  // warm up one-time allocations to steady state
			$once();
		}
		gc_collect_cycles();
		$before = memory_get_usage();
		for ($i = 0; $i < 500; $i++) {
			$once();
		}
		gc_collect_cycles();
		$growth = memory_get_usage() - $before;

		self::assertLessThan(1_000_000, $growth, 'Per-request FFI header buffers must be freed, not leaked.');
	}

	public function testGetRemoteSettingReadsPeerExtendedConnect()
	{
		// RFC 8441: a client confirms the server advertised ENABLE_CONNECT_PROTOCOL before CONNECT.
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL => 1]);
		$client->submitSettings([]);

		self::assertSame(0, $client->getRemoteSetting(TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL), 'Unknown before exchange.');
		$server->receive($client->send());
		$client->receive($server->send());
		self::assertSame(1, $client->getRemoteSetting(TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL), 'Learned after the server SETTINGS.');

		$server->close();
		$client->close();
	}

	public function testWantsIo()
	{
		$client = new TH2Session(false);
		$client->submitSettings([]);
		self::assertTrue($client->wantsIo(), 'A fresh session wants to send its preface/SETTINGS.');
		$client->close();
	}

	public function testGoawayStopsFurtherRequestsOnPeer()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		self::assertTrue($client->isRequestAllowed(), 'Requests allowed initially.');
		$server->goaway(TNgHttp2::NO_ERROR);
		$client->receive($server->send());
		$server->receive($client->send());
		self::assertFalse($client->isRequestAllowed(), 'A received GOAWAY forbids new requests.');

		$server->close();
		$client->close();
	}

	public function testResetStreamClosesItOnThePeer()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$closedStreamId = null;
		$server->attachEventHandler('onClose', function ($s, $stream) use (&$closedStreamId) {
			$closedStreamId = $stream->getStreamId();
		});

		$stream = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$server->receive($client->send());        // server opens the stream (onRequest)
		$stream->cancel(TNgHttp2::CANCEL);          // RST_STREAM via TH2Stream
		$server->receive($client->send());        // server sees the reset

		self::assertSame($stream->getStreamId(), $closedStreamId, 'The peer saw the stream close.');
		$server->close();
		$client->close();
	}

	public function testPingRoundTripAndOnFrameSent()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$serverSentPing = false;
		$server->attachEventHandler('onFrameSent', function ($s, $info) use (&$serverSentPing) {
			if ($info['type'] === TNgHttp2::FRAME_PING) {
				$serverSentPing = true;
			}
		});

		$client->ping('beat1234');
		$server->receive($client->send());         // server receives PING, queues a PING ACK
		$client->receive($server->send());          // ACK back to the client
		self::assertTrue($serverSentPing, 'The server sent a PING ACK (onFrameSent observed it).');

		$server->close();
		$client->close();
	}

	public function testSessionWithOptionsExchanges()
	{
		$options = new \Prado\IO\Http2\TH2Options();
		$options->setPeerMaxConcurrentStreams(10);
		$options->setNoAutoWindowUpdate(true);

		$server = new TH2Session(true, $options);     // exercises the *_new2 path
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$opened = false;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$opened) {
			$server->respond($stream, [':status' => '200']);
			$stream->markLocalClosed();
			$opened = true;
		});
		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$request->markLocalClosed();
		$server->receive($client->send());
		$client->receive($server->send());

		self::assertTrue($opened, 'A session created with options serves normally.');
		$server->close();
		$client->close();
	}

	public function testSeekThrows()
	{
		$client = new TH2Session(false);
		$stream = $client->request([':method' => 'CONNECT', ':protocol' => 'websocket', ':authority' => 'h', ':scheme' => 'https', ':path' => '/']);
		$this->expectException(\RuntimeException::class);
		try {
			$stream->seek(0);
		} finally {
			$client->close();
		}
	}

	public function testMarkLocalClosedResumesDeferredStream()
	{
		// Regression: respond() then send() defers the data provider (no body queued); a later
		// markLocalClosed() with no write() must resume the stream so END_STREAM is still emitted.
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream) {
			$server->respond($stream, [':status' => '204']);   // headers only; provider defers
			$serverStream = $stream;
		});
		$closed = false;
		$client->attachEventHandler('onClose', function () use (&$closed) {
			$closed = true;
		});

		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$request->markLocalClosed();

		$server->receive($client->send());        // server emits HEADERS, then provideData defers DATA
		$client->receive($server->send());

		self::assertInstanceOf(TH2Stream::class, $serverStream);
		self::assertFalse($request->eof(), 'The response has not ended while the provider is deferred.');

		$serverStream->markLocalClosed();           // finish an empty body with no preceding write()
		for ($i = 0; $i < 8 && !$closed; $i++) {
			$server->receive($client->send());
			$client->receive($server->send());
		}
		self::assertTrue($closed, 'markLocalClosed() resumed the deferred stream and ended it.');

		$server->close();
		$client->close();
	}

	public function testInformationalResponsePrecedesFinalResponse()
	{
		// RFC 9113: a 1xx informational response (e.g. 103 Early Hints) raises onInformationalResponse,
		// distinct from the final response's onResponse.
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '103', 'link' => '</style.css>; rel=preload']);
			$server->respond($stream, [':status' => '200']);
			$stream->markLocalClosed();
		});

		$sequence = [];
		$client->attachEventHandler('onInformationalResponse', function ($s, $stream) use (&$sequence) {
			$sequence[] = 'info:' . ($stream->getInformationalHeaders()[':status'] ?? '');
		});
		$client->attachEventHandler('onResponse', function ($s, $stream) use (&$sequence) {
			$sequence[] = 'final:' . $stream->getHeader(':status');
		});

		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$request->markLocalClosed();
		for ($i = 0; $i < 8; $i++) {
			$server->receive($client->send());
			$client->receive($server->send());
		}

		self::assertSame(['info:103', 'final:200'], $sequence, 'The 1xx arrived as informational, then the final 200.');
		$server->close();
		$client->close();
	}

	public function testServerSendsTrailersClientReceivesThem()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '200', 'content-type' => 'application/grpc']);
			$stream->write('payload');
			$stream->sendTrailers(['grpc-status' => '0', 'x-checksum' => 'abc123']);
		});

		$body = '';
		$trailerStatus = null;
		$sawTrailers = false;
		$sawResponse = false;
		$client->attachEventHandler('onResponse', function () use (&$sawResponse) {
			$sawResponse = true;
		});
		$client->attachEventHandler('onData', function ($s, $stream) use (&$body) {
			$body .= $stream->getContents();
		});
		$client->attachEventHandler('onTrailers', function ($s, $stream) use (&$sawTrailers, &$trailerStatus) {
			$sawTrailers = true;
			$trailerStatus = $stream->getTrailer('grpc-status');
		});

		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/rpc']);
		$request->markLocalClosed();
		for ($i = 0; $i < 8; $i++) {
			$server->receive($client->send());
			$client->receive($server->send());
		}

		self::assertTrue($sawResponse, 'The final response headers arrived.');
		self::assertSame('payload', $body, 'The body arrived before the trailers.');
		self::assertTrue($sawTrailers, 'The trailing header block raised onTrailers.');
		self::assertSame('0', $trailerStatus, 'The trailer value is in the received trailers.');
		$server->close();
		$client->close();
	}

	public function testGetLocalSettingReflectsAdvertisedSetting()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL => 1]);
		$client->submitSettings([]);

		self::assertSame(0, $server->getLocalSetting(TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL), 'Not yet in effect.');
		for ($i = 0; $i < 3; $i++) {
			$client->receive($server->send());
			$server->receive($client->send());
		}
		self::assertSame(1, $server->getLocalSetting(TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL), 'In effect after the SETTINGS flush.');

		$server->close();
		$client->close();
	}

	public function testSubmitWindowUpdateDoesNotThrow()
	{
		$client = new TH2Session(false);
		$client->submitSettings([]);
		$client->submitWindowUpdate(0, 65535);          // connection-level
		self::assertNotSame('', $client->send(), 'A WINDOW_UPDATE is queued for the transport.');
		$client->close();
	}

	public function testConsumeAdvancesManualFlowControl()
	{
		$options = new \Prado\IO\Http2\TH2Options();
		$options->setNoAutoWindowUpdate(true);
		$server = new TH2Session(true, $options);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$consumedBytes = 0;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '200']);
			$stream->markLocalClosed();
		});
		$server->attachEventHandler('onData', function ($s, $stream) use ($server, &$consumedBytes) {
			$bytes = strlen($stream->getContents());
			$server->consume($stream->getStreamId(), $bytes);   // manual flow-control accounting
			$consumedBytes += $bytes;
		});

		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$request->write('payload-bytes');
		$request->markLocalClosed();
		for ($i = 0; $i < 8; $i++) {
			$server->receive($client->send());
			$client->receive($server->send());
		}

		self::assertSame(strlen('payload-bytes'), $consumedBytes, 'The server consumed the received DATA under manual flow control.');
		$server->close();
		$client->close();
	}

	public function testPingWithEmptyPayloadRoundTrips()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$serverSentPing = false;
		$server->attachEventHandler('onFrameSent', function ($s, $info) use (&$serverSentPing) {
			if ($info['type'] === TNgHttp2::FRAME_PING) {
				$serverSentPing = true;
			}
		});

		$client->ping();                                  // the zero-payload default branch
		$server->receive($client->send());
		$client->receive($server->send());
		self::assertTrue($serverSentPing, 'A zero-payload PING is answered with a PING ACK.');

		$server->close();
		$client->close();
	}

	public function testGoawaySenderCannotRequest()
	{
		$client = new TH2Session(false);
		$client->submitSettings([]);
		self::assertTrue($client->isRequestAllowed(), 'Requests allowed initially.');
		$client->goaway(TNgHttp2::NO_ERROR);
		self::assertFalse($client->isRequestAllowed(), 'The GOAWAY sender opens no new requests.');
		$client->close();
	}

	public function testSubmitSettingsRejectsInvalidValue()
	{
		$server = new TH2Session(true);
		// ENABLE_PUSH must be 0 or 1; nghttp2 rejects 2 with INVALID_ARGUMENT.
		$this->expectException(THttp2Exception::class);
		try {
			$server->submitSettings([TNgHttp2::SETTINGS_ENABLE_PUSH => 2]);
		} finally {
			$server->close();
		}
	}

	public function testSessionErrorRaisedOnConnectionSpecificHeader()
	{
		// RFC 9113 forbids connection-specific headers in HTTP/2; the server reports a session error.
		$server = new TH2Session(true);
		$client = $this->unvalidatedClient();
		$server->submitSettings([]);
		$client->submitSettings([]);

		$errorMessage = null;
		$server->attachEventHandler('onSessionError', function ($s, $message) use (&$errorMessage) {
			$errorMessage = $message;
		});

		$client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/', 'connection' => 'keep-alive']);
		for ($i = 0; $i < 4; $i++) {
			$server->receive($client->send());
			$client->receive($server->send());
		}

		self::assertIsString($errorMessage, 'onSessionError delivered nghttp2 message string.');
		self::assertNotSame('', $errorMessage);
		$server->close();
		$client->close();
	}

	public function testFrameNotSentRaisedWhenRespondingAfterReset()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$serverStream) {
			$serverStream = $stream;
		});
		$notSent = null;
		$server->attachEventHandler('onFrameNotSent', function ($s, $info) use (&$notSent) {
			$notSent = $info;
		});

		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$server->receive($client->send());        // server opens the stream
		$request->cancel();                          // client RST_STREAM
		$server->receive($client->send());        // server sees the reset

		$server->respond($serverStream, [':status' => '200']);   // queued for a now-closed stream
		for ($i = 0; $i < 4; $i++) {
			$client->receive($server->send());
			$server->receive($client->send());
		}

		self::assertIsArray($notSent, 'onFrameNotSent fired for the response on the reset stream.');
		self::assertArrayHasKey('error', $notSent, 'The payload carries the nghttp2 error code.');
		$server->close();
		$client->close();
	}

	public function testInvalidFrameEventDispatchesToHandler()
	{
		// onInvalidFrame fires from the on_invalid_frame_recv callback; assert its event plumbing
		// and payload shape directly (a natural protocol trigger is version-dependent).
		$session = new TH2Session(true);
		$received = null;
		$session->attachEventHandler('onInvalidFrame', function ($s, $info) use (&$received) {
			$received = $info;
		});
		$session->onInvalidFrame(['type' => TNgHttp2::FRAME_HEADERS, 'streamId' => 3, 'flags' => 0, 'error' => -531]);
		self::assertSame(['type' => TNgHttp2::FRAME_HEADERS, 'streamId' => 3, 'flags' => 0, 'error' => -531], $received);
		$session->close();
	}


	public function testClosedSessionRejectsNghttp2Calls()
	{
		$client = new TH2Session(false);
		$client->submitSettings([]);
		$stream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$client->close();

		self::assertFalse($client->wantsIo(), 'A closed session wants no I/O.');
		$client->resumeStream($stream->getStreamId());   // a no-op on a closed session, not a use-after-free
		self::assertFalse($stream->isWritable(), 'Closing the session marks its streams closed.');
		self::assertTrue($stream->isLocalClosed());
		self::assertTrue($stream->eof());

		$calls = [
			'send' => fn () => $client->send(),
			'receive' => fn () => $client->receive('x'),
			'submitSettings' => fn () => $client->submitSettings([]),
			'request' => fn () => $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']),
			'respond' => fn () => $client->respond($stream, [':status' => '200']),
			'submitTrailers' => fn () => $client->submitTrailers($stream->getStreamId(), []),
			'resetStream' => fn () => $client->resetStream($stream->getStreamId()),
			'goaway' => fn () => $client->goaway(),
			'ping' => fn () => $client->ping(),
			'isRequestAllowed' => fn () => $client->isRequestAllowed(),
			'submitWindowUpdate' => fn () => $client->submitWindowUpdate(0, 1),
			'consume' => fn () => $client->consume($stream->getStreamId(), 1),
			'getRemoteSetting' => fn () => $client->getRemoteSetting(TNgHttp2::SETTINGS_MAX_CONCURRENT_STREAMS),
			'getLocalSetting' => fn () => $client->getLocalSetting(TNgHttp2::SETTINGS_MAX_CONCURRENT_STREAMS),
		];
		foreach ($calls as $name => $call) {
			try {
				$call();
				self::fail("$name() on a closed session did not throw.");
			} catch (THttp2Exception $e) {
				self::assertStringContainsString('closed', $e->getMessage(), "$name() reports the closed session.");
			}
		}
	}

	public function testSessionIsCollectedOnceUnreferenced()
	{
		$client = new TH2Session(false);
		$client->submitSettings([]);
		$client->send();
		$weak = \WeakReference::create($client);
		unset($client);
		gc_collect_cycles();
		self::assertNull($weak->get(), 'The registry holds sessions weakly, so an unreferenced session is collected and its nghttp2 session freed.');
	}

	public function testClientSendsTrailersServerReceivesThem()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$requests = 0;
		$body = '';
		$trailer = null;
		$eofOnTrailers = null;
		$server->attachEventHandler('onRequest', function () use (&$requests) {
			$requests++;
		});
		$server->attachEventHandler('onData', function ($s, $stream) use (&$body) {
			$body .= $stream->getContents();
		});
		$server->attachEventHandler('onTrailers', function ($s, $stream) use (&$trailer, &$eofOnTrailers) {
			$trailer = $stream->getTrailer('x-checksum');
			$eofOnTrailers = $stream->eof();
		});

		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/upload']);
		$request->write('payload');
		$request->sendTrailers(['x-checksum' => 'abc123']);
		for ($i = 0; $i < 8; $i++) {
			$server->receive($client->send());
			$client->receive($server->send());
		}

		self::assertSame(1, $requests, 'The trailing HEADERS did not raise a second onRequest.');
		self::assertSame('payload', $body, 'The body arrived before the trailers.');
		self::assertSame('abc123', $trailer, 'The server received the request trailers.');
		self::assertTrue($eofOnTrailers, 'The trailers carried END_STREAM.');
		$server->close();
		$client->close();
	}

	public function testRepeatedRequestHeadersAreJoined()
	{
		// Only a raw nghttp2 client can send a repeated field (TH2Session headers are a name => value
		// map); the TH2Session server keeps every value.
		$server = new TH2Session(true);
		$server->submitSettings([]);
		$headers = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$headers) {
			$headers = $stream->getHeaders();
		});

		$ffi = TNgHttp2::ffi();
		$cbs = $ffi->new('nghttp2_session_callbacks*');
		$ffi->nghttp2_session_callbacks_new(\FFI::addr($cbs));
		$client = $ffi->new('nghttp2_session*');
		$ffi->nghttp2_session_client_new(\FFI::addr($client), $cbs, null);
		$ffi->nghttp2_submit_settings($client, 0, null, 0);

		$pairs = [
			[':method', 'GET'], [':scheme', 'http'], [':authority', 'h'], [':path', '/'],
			['cookie', 'a=1'], ['cookie', 'b=2'], ['x-tag', 'one'], ['x-tag', 'two'],
		];
		$nva = $ffi->new('nghttp2_nv[' . count($pairs) . ']');
		$keep = [];
		foreach ($pairs as $i => [$name, $value]) {
			$nameBuf = $ffi->new('uint8_t[' . (strlen($name) + 1) . ']');
			$valueBuf = $ffi->new('uint8_t[' . (strlen($value) + 1) . ']');
			\FFI::memcpy($nameBuf, $name, strlen($name));
			\FFI::memcpy($valueBuf, $value, strlen($value));
			$nva[$i]->name = $ffi->cast('uint8_t*', $nameBuf);
			$nva[$i]->value = $ffi->cast('uint8_t*', $valueBuf);
			$nva[$i]->namelen = strlen($name);
			$nva[$i]->valuelen = strlen($value);
			$nva[$i]->flags = TNgHttp2::NV_FLAG_NONE;
			$keep[] = $nameBuf;
			$keep[] = $valueBuf;
		}
		self::assertGreaterThan(0, $ffi->nghttp2_submit_request2($client, null, $nva, count($pairs), null, null));

		while (true) {
			$dataPtr = $ffi->new('uint8_t*');
			$n = $ffi->nghttp2_session_mem_send2($client, \FFI::addr($dataPtr));
			if ($n <= 0) {
				break;
			}
			$server->receive(\FFI::string($dataPtr, $n));
		}
		$ffi->nghttp2_session_del($client);
		$ffi->nghttp2_session_callbacks_del($cbs);

		self::assertNotNull($headers, 'The server saw the request.');
		self::assertSame('a=1; b=2', $headers['cookie'], 'cookie crumbs rejoin with "; ".');
		self::assertSame('one, two', $headers['x-tag'], 'Other repeated fields combine with ", ".');
		$server->close();
	}

	public function testHeaderNamesAreLowercasedOnSubmit()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$seen = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$seen) {
			$seen = $stream->getHeaders();
			$server->respond($stream, [':status' => '200', 'Content-Type' => 'text/plain']);
			$stream->markLocalClosed();
		});
		$response = null;
		$client->attachEventHandler('onResponse', function ($s, $stream) use (&$response) {
			$response = $stream->getHeaders();
		});

		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/', 'X-Custom' => 'v']);
		$request->markLocalClosed();
		self::assertSame('v', $request->getHeader('x-custom'), 'The client stream carries the lowercased name.');
		self::assertNull($request->getHeader('X-Custom'));
		for ($i = 0; $i < 4; $i++) {
			$server->receive($client->send());
			$client->receive($server->send());
		}

		self::assertSame('v', $seen['x-custom'] ?? null, 'The server received the lowercased request header.');
		self::assertSame('text/plain', $response['content-type'] ?? null, 'The client received the lowercased response header.');
		$server->close();
		$client->close();
	}

	public function testPeerResetMakesStreamNonWritable()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);

		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$serverStream) {
			$serverStream = $stream;
		});
		$writableInOnClose = null;
		$server->attachEventHandler('onClose', function ($s, $stream) use (&$writableInOnClose) {
			$writableInOnClose = $stream->isWritable();
		});

		$stream = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$server->receive($client->send());
		self::assertTrue($serverStream->isWritable(), 'Open before the reset.');
		$stream->cancel();
		$server->receive($client->send());

		self::assertFalse($writableInOnClose, 'onClose sees the stream closed in both directions.');
		self::assertFalse($serverStream->isWritable());
		try {
			$serverStream->write('too late');
			self::fail('A write after the peer reset did not throw.');
		} catch (\RuntimeException $e) {
			self::assertStringContainsString('closed', $e->getMessage());
		}
		$server->close();
		$client->close();
	}

	public function testHandlerExceptionIsRethrownAfterReceiveAndTheSessionStaysUsable()
	{
		// PHP cannot throw out of an FFI callback (a fatal error). A handler's Throwable is held until
		// nghttp2 returns, every frame in the input is still processed, and receive() rethrows it.
		[$server, $client] = $this->newPair();
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream) {
			$server->respond($stream, [':status' => '200']);
			$serverStream = $stream;
		});
		$chunks = [];
		$server->attachEventHandler('onData', function ($s, $stream) use (&$chunks) {
			$chunks[] = $stream->getContents();
			if (count($chunks) === 1) {
				throw new \LogicException('handler boom');
			}
		});
		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$server->receive($client->send());
		$client->receive($server->send());
		$request->write('A');
		$bytes = $client->send();
		$request->write('B');
		$bytes .= $client->send();
		$request->markLocalClosed();
		$bytes .= $client->send();

		try {
			$server->receive($bytes);
			self::fail('receive() rethrows the handler exception.');
		} catch (\LogicException $e) {
			self::assertSame('handler boom', $e->getMessage());
		}
		self::assertSame(['A', 'B'], $chunks, 'The frames after the throwing handler were still delivered.');
		self::assertTrue($server->getStream(1)->eof(), 'END_STREAM after the throwing handler was processed.');

		$closed = false;
		$client->attachEventHandler('onClose', function () use (&$closed) {
			$closed = true;
		});
		$serverStream->markLocalClosed();
		$this->pump($server, $client);
		self::assertTrue($closed, 'The session stays usable: the response completed.');
		$server->close();
		$client->close();
	}

	public function testDataProviderFailureResetsOnlyItsStream()
	{
		// A Throwable inside the data provider returns NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE: nghttp2
		// resets that stream, send() rethrows, and the session serves the next request.
		[$server, $client] = $this->newPair();
		$requests = 0;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$requests) {
			$requests++;
			$server->respond($stream, [':status' => '200']);
			if ($requests === 1) {
				$stream->write('body');
				$stream->sendTrailers(['x-ok' => '1']);
				// sendTrailers() validates at once; an invalid block placed behind it makes
				// normalizeHeaders() throw inside the provider.
				(new \ReflectionProperty(TH2Stream::class, '_trailers'))->setValue($stream, ['X-Dup' => '1', 'x-dup' => '2']);
			} else {
				$stream->markLocalClosed();
			}
		});
		$closedStreams = [];
		$client->attachEventHandler('onClose', function ($s, $stream) use (&$closedStreams) {
			$closedStreams[] = $stream->getStreamId();
		});
		$first = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$first->markLocalClosed();

		$caught = null;
		try {
			$this->pump($server, $client);
		} catch (THttp2Exception $e) {
			$caught = $e;
		}
		self::assertNotNull($caught, 'send() rethrows the Throwable raised inside the data provider.');
		self::assertStringContainsString('x-dup', $caught->getMessage());
		$this->pump($server, $client);
		self::assertSame([1], $closedStreams, 'nghttp2 reset the failing stream.');

		$second = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/2']);
		$second->markLocalClosed();
		$this->pump($server, $client);
		self::assertSame(2, $requests, 'The session served the next request.');
		self::assertSame([1, 3], $closedStreams);
		$server->close();
		$client->close();
	}

	public function testCloseInsideAHandlerIsDeferredUntilNghttp2Returns()
	{
		// Freeing the nghttp2 session from inside one of its callbacks is a use-after-free (it
		// crashed the process). close() now takes effect for PHP at once and frees nghttp2 after.
		[$server, $client] = $this->newPair();
		$requests = 0;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$requests) {
			$requests++;
			$server->close();
			$server->close();   // idempotent inside the callback too
		});
		$client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/2']);

		$server->receive($client->send());
		self::assertSame(1, $requests, 'The second request reached a closed session and was dropped.');
		self::assertFalse($server->wantsIo(), 'The session is closed once receive() returns.');
		$this->expectException(THttp2Exception::class);
		$server->send();
	}

	public function testClientDeclinesServerPushByDefault()
	{
		$client = new TH2Session(false);
		$client->submitSettings([]);
		$client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);

		$ffi = TNgHttp2::ffi();
		$cbs = $ffi->new('nghttp2_session_callbacks*');
		$ffi->nghttp2_session_callbacks_new(\FFI::addr($cbs));
		$raw = $ffi->new('nghttp2_session*');
		$ffi->nghttp2_session_server_new(\FFI::addr($raw), $cbs, null);
		$ffi->nghttp2_submit_settings($raw, 0, null, 0);   // the server preface; the client applies its settings after it
		$this->rawFeed($ffi, $raw, $client->send());
		$client->receive($this->rawDrain($ffi, $raw));   // the peer's SETTINGS ACK puts the local settings in effect
		self::assertSame(0, $client->getLocalSetting(TNgHttp2::SETTINGS_ENABLE_PUSH), 'A client advertises SETTINGS_ENABLE_PUSH 0 unless told otherwise.');
		$keep = [];
		$nva = $this->rawNv($ffi, [[':method', 'GET'], [':scheme', 'http'], [':authority', 'h'], [':path', '/pushed.css']], $keep);
		self::assertGreaterThan(0, $ffi->nghttp2_submit_push_promise($raw, 0, 1, $nva, 4, null), 'nghttp2 queues the push and refuses it at send time.');
		self::assertNotContains(TNgHttp2::FRAME_PUSH_PROMISE, $this->frameTypes($this->rawDrain($ffi, $raw)), 'No PUSH_PROMISE reaches a client that declined push.');
		$ffi->nghttp2_session_del($raw);
		$ffi->nghttp2_session_callbacks_del($cbs);

		[$server, $opted] = $this->newPair();
		$opted->submitSettings([TNgHttp2::SETTINGS_ENABLE_PUSH => 1]);
		$this->pump($server, $opted, 2);
		self::assertSame(1, $opted->getLocalSetting(TNgHttp2::SETTINGS_ENABLE_PUSH), 'An explicit value is kept.');
		$opted->close();
		$server->close();
		$client->close();
	}

	public function testPushedStreamHeadersDoNotPolluteTheRequestStream()
	{
		// A PUSH_PROMISE header block arrives under the associated request stream's id. It used to be
		// kept as pending headers and merged into the real response (the request's :path became the
		// pushed path). Pushed streams have no TH2Stream; their headers are ignored.
		$client = new TH2Session(false);
		$client->submitSettings([TNgHttp2::SETTINGS_ENABLE_PUSH => 1]);
		$events = [];
		foreach (['onResponse', 'onTrailers', 'onInformationalResponse', 'onData', 'onClose'] as $event) {
			$client->attachEventHandler($event, function ($s, $stream) use (&$events, $event) {
				$events[] = $event . ':' . $stream->getStreamId();
			});
		}
		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$request->markLocalClosed();

		$ffi = TNgHttp2::ffi();
		$cbs = $ffi->new('nghttp2_session_callbacks*');
		$ffi->nghttp2_session_callbacks_new(\FFI::addr($cbs));
		$raw = $ffi->new('nghttp2_session*');
		$ffi->nghttp2_session_server_new(\FFI::addr($raw), $cbs, null);
		$ffi->nghttp2_submit_settings($raw, 0, null, 0);
		$this->rawFeed($ffi, $raw, $client->send());
		$client->receive($this->rawDrain($ffi, $raw));
		$this->rawFeed($ffi, $raw, $client->send());

		$keep = [];
		$promised = $ffi->nghttp2_submit_push_promise($raw, 0, 1, $this->rawNv($ffi, [[':method', 'GET'], [':scheme', 'http'], [':authority', 'h'], [':path', '/pushed.css']], $keep), 4, null);
		self::assertSame(2, $promised, 'The server pushed stream 2.');
		self::assertSame(0, $ffi->nghttp2_submit_response2($raw, 1, $this->rawNv($ffi, [[':status', '200'], ['x-main', 'yes']], $keep), 2, null));
		self::assertSame(0, $ffi->nghttp2_submit_response2($raw, $promised, $this->rawNv($ffi, [[':status', '200'], ['x-pushed', 'yes']], $keep), 2, null));
		for ($i = 0; $i < 4; $i++) {
			$client->receive($this->rawDrain($ffi, $raw));
			$this->rawFeed($ffi, $raw, $client->send());
		}
		$ffi->nghttp2_session_del($raw);
		$ffi->nghttp2_session_callbacks_del($cbs);

		self::assertSame('/', $request->getHeader(':path'), 'The request stream keeps its own :path.');
		self::assertSame('200', $request->getHeader(':status'));
		self::assertSame('yes', $request->getHeader('x-main'));
		self::assertNull($request->getHeader('x-pushed'), 'The pushed response went to no TH2Stream.');
		self::assertSame(['onResponse:1', 'onClose:1'], $events, 'Only the request stream raised events.');
		$client->close();
	}

	public function testStreamCloseEndsTheStreamWhenThePeerHasFinished()
	{
		// close() on a headers-only response used to leave the deferred provider parked forever: the
		// peer never got END_STREAM. It now resumes the stream so END_STREAM goes out.
		[$server, $client] = $this->newPair();
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream) {
			$server->respond($stream, [':status' => '204']);
			$serverStream = $stream;
		});
		$closed = false;
		$client->attachEventHandler('onClose', function () use (&$closed) {
			$closed = true;
		});
		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$request->markLocalClosed();
		$this->pump($server, $client, 2);
		self::assertFalse($request->eof(), 'The response has not ended before close().');

		$serverStream->close();
		$this->pump($server, $client);
		self::assertTrue($closed, 'The peer saw END_STREAM.');
		self::assertTrue($request->eof());
		self::assertSame('204', $request->getHeader(':status'));
		$server->close();
		$client->close();
	}

	public function testStreamCloseCancelsAPeerThatIsStillSending()
	{
		[$server, $client] = $this->newPair();
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream) {
			$server->respond($stream, [':status' => '200']);
			$serverStream = $stream;
		});
		$closed = false;
		$client->attachEventHandler('onClose', function () use (&$closed) {
			$closed = true;
		});
		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/upload']);
		$request->write('part one');
		$this->pump($server, $client, 2);
		self::assertTrue($request->isWritable(), 'The client is still uploading.');

		$serverStream->close();
		$this->pump($server, $client);
		self::assertTrue($closed, 'The server cancelled the stream (RST_STREAM) rather than sending a truncated response.');
		self::assertFalse($request->isWritable());
		$serverStream->close();   // idempotent: nothing more is submitted
		$server->close();
		$client->close();
	}

	public function testPseudoHeadersAreSentFirstWhateverTheGivenOrder()
	{
		// A pseudo-header after a regular field is malformed (RFC 9113 §8.3): nghttp2 submitted it as
		// given and the peer reset the stream with no onRequest. The headers are reordered on submit.
		[$server, $client] = $this->newPair();
		$headers = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$headers) {
			$headers = $stream->getHeaders();
		});
		$request = $client->request(['x-first' => '1', ':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', 'X-Second' => '2', ':path' => '/']);
		self::assertSame([':method', ':scheme', ':authority', ':path', 'x-first', 'x-second'], array_keys($request->getHeaders()), 'The stream keeps the normalized order.');
		$request->markLocalClosed();
		$this->pump($server, $client, 2);
		self::assertNotNull($headers, 'The server accepted the request.');
		self::assertSame('1', $headers['x-first']);
		self::assertSame('2', $headers['x-second']);
		$server->close();
		$client->close();
	}

	public function testHeaderNamesDifferingOnlyByCaseAreRejected()
	{
		$client = new TH2Session(false);
		$client->submitSettings([]);
		try {
			$client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/', 'X-Tag' => 'a', 'x-tag' => 'b']);
			self::fail('A repeated name throws.');
		} catch (THttp2Exception $e) {
			self::assertStringContainsString('x-tag', $e->getMessage());
		}
		self::assertNull($client->getStream(1), 'Nothing was submitted.');
		$client->close();
	}

	public function testPendingHeadersAreDroppedWhenAStreamIsResetMidBlock()
	{
		// nghttp2 resets a request with a connection-specific header while its block is still being
		// delivered: on_frame_recv never runs for it, so the pending entry has to go with the stream.
		$server = new class (true) extends TH2Session {
			public function pendingHeaderBlocks(): array
			{
				return $this->getPendingHeadersDirect();
			}
		};
		$client = $this->unvalidatedClient();
		$server->submitSettings([]);
		$client->submitSettings([]);
		$client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/', 'connection' => 'keep-alive']);
		$this->pump($server, $client, 2);
		if (!$server->wantsIo()) {
			// nghttp2 before 1.70 answers the malformed block with GOAWAY (a connection error) instead of
			// RST_STREAM, so no stream-level callback runs; the block goes with the session.
			$server->close();
		}
		self::assertSame([], $server->pendingHeaderBlocks(), 'No header block lingers for the reset stream.');
		$server->close();
		$client->close();
	}

	/**
	 * @return TH2Session A client session that sends header fields as given (lowercased, no
	 *   validation), to stand in for a peer that sends what HTTP/2 forbids.
	 */
	private function unvalidatedClient(): TH2Session
	{
		return new class (false) extends TH2Session {
			public static function normalizeHeaders(array $headers, bool $trailers = false): array
			{
				return array_change_key_case($headers, CASE_LOWER);
			}
		};
	}

	/**
	 * @return array{TH2Session, TH2Session} A server and a client session with settings submitted.
	 */
	private function newPair(): array
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		return [$server, $client];
	}

	private function pump(TH2Session $server, TH2Session $client, int $rounds = 8): void
	{
		for ($i = 0; $i < $rounds; $i++) {
			$server->receive($client->send());
			$client->receive($server->send());
		}
	}

	/**
	 * Builds an nghttp2_nv[] for a raw nghttp2 session; $keep holds the byte buffers alive.
	 * @param \FFI $ffi The bound nghttp2 FFI instance.
	 * @param array<int, array{string, string}> $pairs The name/value pairs.
	 * @param array<int, mixed> &$keep Receives the name/value buffers.
	 */
	private function rawNv(\FFI $ffi, array $pairs, array &$keep): \FFI\CData
	{
		$nva = $ffi->new('nghttp2_nv[' . count($pairs) . ']');
		foreach ($pairs as $i => [$name, $value]) {
			$nameBuf = $ffi->new('uint8_t[' . (strlen($name) + 1) . ']');
			$valueBuf = $ffi->new('uint8_t[' . (strlen($value) + 1) . ']');
			\FFI::memcpy($nameBuf, $name, strlen($name));
			\FFI::memcpy($valueBuf, $value, strlen($value));
			$nva[$i]->name = $ffi->cast('uint8_t*', $nameBuf);
			$nva[$i]->value = $ffi->cast('uint8_t*', $valueBuf);
			$nva[$i]->namelen = strlen($name);
			$nva[$i]->valuelen = strlen($value);
			$nva[$i]->flags = TNgHttp2::NV_FLAG_NONE;
			$keep[] = $nameBuf;
			$keep[] = $valueBuf;
		}
		return $nva;
	}

	private function rawFeed(\FFI $ffi, \FFI\CData $raw, string $bytes): void
	{
		if ($bytes === '') {
			return;
		}
		$buffer = $ffi->new('uint8_t[' . strlen($bytes) . ']');
		\FFI::memcpy($buffer, $bytes, strlen($bytes));
		self::assertGreaterThanOrEqual(0, $ffi->nghttp2_session_mem_recv2($raw, $ffi->cast('uint8_t*', $buffer), strlen($bytes)), 'The raw peer accepted the bytes.');
	}

	/**
	 * @param string $bytes
	 * @return int[] The frame types in a byte sequence of whole HTTP/2 frames.
	 */
	private function frameTypes(string $bytes): array
	{
		$types = [];
		for ($offset = 0; $offset + 9 <= strlen($bytes);) {
			$length = unpack('N', "\0" . substr($bytes, $offset, 3))[1];
			$types[] = ord($bytes[$offset + 3]);
			$offset += 9 + $length;
		}
		return $types;
	}

	private function rawDrain(\FFI $ffi, \FFI\CData $raw): string
	{
		$out = '';
		while (true) {
			$pointer = $ffi->new('uint8_t*');
			$n = $ffi->nghttp2_session_mem_send2($raw, \FFI::addr($pointer));
			if ($n <= 0) {
				break;
			}
			$out .= \FFI::string($pointer, $n);
		}
		return $out;
	}

	// =========================================================================
	// Re-entry: a busy session, and handlers under fibers
	// =========================================================================

	/** An empty SETTINGS frame: nine header bytes, type 4, no flags, stream 0. */
	private const EMPTY_SETTINGS_FRAME = "\0\0\0\x04\0\0\0\0\0";

	public function testReceiveInsideAHandlerThrowsSessionBusy()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server) {
			$server->receive(self::EMPTY_SETTINGS_FRAME);   // nghttp2 is mid-call: a nested mem_recv
		});
		$status = null;
		$client->attachEventHandler('onResponse', function ($session, $stream) use (&$status) {
			$status = $stream->getHeader(':status');
		});
		$clientStream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/']);
		$clientStream->markLocalClosed();

		try {
			$server->receive($client->send());
			self::fail('receive() inside a handler must throw http2_session_busy.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_session_busy', $e->getErrorCode());
		}

		// The frames of the outer call were still processed and the session stays usable.
		$serverStream = $server->getStream($clientStream->getStreamId());
		self::assertNotNull($serverStream, 'The request stream opened despite the handler failure.');
		$server->respond($serverStream, [':status' => '204']);
		$serverStream->markLocalClosed();
		$client->receive($server->send());
		self::assertSame('204', $status);
	}

	public function testSendInsideASendHandlerThrowsSessionBusy()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL => 1]);
		$client->submitSettings([]);
		$nested = 0;
		$server->attachEventHandler('onFrameSent', function ($session, $info) use ($server, &$nested) {
			$nested++;
			$server->send();                                   // nghttp2 is producing output: a nested mem_send
		});

		try {
			$server->send();
			self::fail('send() inside a send handler must throw http2_session_busy.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_session_busy', $e->getErrorCode());
		}
		self::assertGreaterThan(0, $nested, 'The handler ran for the SETTINGS frame.');

		// The bytes the throwing send() produced come out of the next send(), so the peer misses nothing.
		$server->detachEventHandler('onFrameSent', null);
		$client->receive($server->send());
		self::assertSame(1, $client->getRemoteSetting(TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL));
	}

	public function testSendWhileASendHandlerIsSuspendedInAFiberThrowsSessionBusy()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL => 1]);
		$client->submitSettings([]);
		$server->attachEventHandler('onFrameSent', function ($session, $info) {
			\Fiber::suspend();                                 // the handler waits; nghttp2 stays mid-send on this fiber
		});
		$output = null;
		$fiber = new \Fiber(function () use ($server, &$output) {
			$output = $server->send();
		});
		$fiber->start();
		self::assertTrue($fiber->isSuspended(), 'The send handler suspended inside the nghttp2 callback.');

		// The event loop (or any other fiber) reaching the session meanwhile is refused.
		try {
			$server->send();
			self::fail('send() while a send handler is suspended must throw http2_session_busy.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_session_busy', $e->getErrorCode());
		}
		try {
			$server->receive(self::EMPTY_SETTINGS_FRAME);
			self::fail('receive() while a send handler is suspended must throw http2_session_busy.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_session_busy', $e->getErrorCode());
		}

		$fiber->resume();
		self::assertTrue($fiber->isTerminated());
		self::assertIsString($output);
		$client->receive($output);
		self::assertSame(1, $client->getRemoteSetting(TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL), 'The suspended send() completed.');
	}

	public function testRemoteWindowSizesTrackDataSentAndAnUnknownStreamIsMinusOne()
	{
		[$server, $client] = $this->newPair();
		$this->pump($server, $client, 1);                      // SETTINGS exchanged: the default windows apply
		self::assertSame(65535, $client->getRemoteWindowSize());
		self::assertSame(-1, $client->getStreamRemoteWindowSize(99), 'A stream nghttp2 does not have.');
		$stream = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/window']);
		self::assertSame(-1, $client->getStreamRemoteWindowSize($stream->getStreamId()), 'nghttp2 opens the stream once the HEADERS is sent.');
		$server->receive($client->send());                     // HEADERS: the stream opens with the default window
		self::assertSame(65535, $client->getStreamRemoteWindowSize($stream->getStreamId()));
		$stream->write(str_repeat('w', 1000));
		$server->receive($client->send());                     // 1000 bytes of DATA
		self::assertSame(65535 - 1000, $client->getStreamRemoteWindowSize($stream->getStreamId()));
		self::assertSame(65535 - 1000, $client->getRemoteWindowSize());
		$stream->markLocalClosed();
		$server->attachEventHandler('onRequest', function () {
		});
		$serverStream = $server->getStream($stream->getStreamId());
		self::assertNotNull($serverStream);
		$server->respond($serverStream, [':status' => '204']);
		$serverStream->markLocalClosed();
		$this->pump($server, $client, 4);                      // the stream completes: nghttp2 forgets it
		self::assertSame(-1, $client->getStreamRemoteWindowSize($stream->getStreamId()));
		$client->close();
		try {
			$client->getRemoteWindowSize();
			self::fail('A closed session must throw.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_session_closed', $e->getErrorCode());
		}
		try {
			$client->getStreamRemoteWindowSize(1);
			self::fail('A closed session must throw.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_session_closed', $e->getErrorCode());
		}
		$server->close();
	}

	public function testSendInsideAReceiveHandlerIsAllowed()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$inner = null;
		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server, &$inner) {
			$server->respond($stream, [':status' => '204']);
			$stream->markLocalClosed();
			$inner = $server->send();                          // nested inside mem_recv: allowed
		});
		$status = null;
		$client->attachEventHandler('onResponse', function ($session, $stream) use (&$status) {
			$status = $stream->getHeader(':status');
		});
		$clientStream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/']);
		$clientStream->markLocalClosed();

		$server->receive($client->send());
		self::assertIsString($inner);
		self::assertContains(TNgHttp2::FRAME_HEADERS, $this->frameTypes($inner), 'The nested send() carried the response.');
		$client->receive($inner . $server->send());
		self::assertSame('204', $status);
	}

	public function testReceiveWhileAHandlerIsSuspendedInAFiberThrowsSessionBusy()
	{
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$resumed = false;
		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server, &$resumed) {
			\Fiber::suspend();                                 // the handler waits; nghttp2 stays mid-call on this fiber
			$resumed = true;
			$server->respond($stream, [':status' => '200']);
			$stream->write('after resume');
			$stream->markLocalClosed();
		});
		$status = null;
		$body = '';
		$client->attachEventHandler('onResponse', function ($session, $stream) use (&$status) {
			$status = $stream->getHeader(':status');
		});
		$client->attachEventHandler('onData', function ($session, $stream) use (&$body) {
			$body .= $stream->getContents();
		});
		$clientStream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/']);
		$clientStream->markLocalClosed();
		$request = $client->send();

		$fiber = new \Fiber(function () use ($server, $request) {
			$server->receive($request);
		});
		$fiber->start();
		self::assertTrue($fiber->isSuspended(), 'PHP switches fibers inside an FFI callback.');

		// The event loop (or any other fiber) reaching the session meanwhile is refused.
		try {
			$server->receive(self::EMPTY_SETTINGS_FRAME);
			self::fail('receive() while a handler is suspended must throw http2_session_busy.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_session_busy', $e->getErrorCode());
		}
		$client->receive($server->send());                     // a send() meanwhile is allowed: the server SETTINGS reach the client
		self::assertFalse($fiber->isTerminated(), 'The handler has not resumed.');
		self::assertNull($status);

		$fiber->resume();
		self::assertTrue($fiber->isTerminated());
		self::assertTrue($resumed);
		$client->receive($server->send());
		self::assertSame('200', $status);
		self::assertSame('after resume', $body);
	}

	public function testAHandlerHandsWaitingWorkToAFiber()
	{
		if (!class_exists(TAsync::class)) {
			$this->markTestSkipped('The PRADO async API (Prado\\IO\\Async\\TAsync) is not available.');
		}
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$future = null;
		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server, &$future) {
			// The fiber runs until its first wait, then the handler returns; the loop resumes the
			// fiber outside any nghttp2 call, where it responds and ends the stream.
			$future = TAsync::run(function () use ($server, $stream) {
				TAsync::sleep(0.01);
				$server->respond($stream, [':status' => '200']);
				$stream->write('late');
				$stream->markLocalClosed();
				return 'done';
			});
		});
		$status = null;
		$body = '';
		$client->attachEventHandler('onResponse', function ($session, $stream) use (&$status) {
			$status = $stream->getHeader(':status');
		});
		$client->attachEventHandler('onData', function ($session, $stream) use (&$body) {
			$body .= $stream->getContents();
		});
		$clientStream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/']);
		$clientStream->markLocalClosed();

		$server->receive($client->send());
		self::assertNotNull($future);
		self::assertFalse($future->isComplete(), 'The handler returned while the fiber waits.');
		$client->receive($server->send());                     // SETTINGS only: no response yet
		self::assertNull($status);

		self::assertSame('done', $future->await());            // the main fiber runs the loop until the timer fires
		$client->receive($server->send());
		self::assertSame('200', $status);
		self::assertSame('late', $body);
	}

	public function testAWorkerFiberReadsTheRequestBodyAsItArrives()
	{
		if (!class_exists(TAsync::class)) {
			$this->markTestSkipped('The PRADO async API (Prado\\IO\\Async\\TAsync) is not available.');
		}
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$future = null;
		$seen = [];
		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server, &$future, &$seen) {
			// The fiber consumes the body as DATA arrives: each readAsync() wait yields to the loop, which
			// resumes the fiber outside any nghttp2 call once receive() has buffered more bytes.
			$future = TAsync::run(function () use ($server, $stream, &$seen) {
				$body = '';
				while (($bytes = $stream->readAsync(1024)) !== '') {
					$seen[] = $bytes;
					$body .= $bytes;
				}
				$server->respond($stream, [':status' => '200']);
				$stream->write(strtoupper($body));
				$stream->markLocalClosed();
				return $body;
			});
		});
		$status = null;
		$echo = '';
		$client->attachEventHandler('onResponse', function ($session, $stream) use (&$status) {
			$status = $stream->getHeader(':status');
		});
		$client->attachEventHandler('onData', function ($session, $stream) use (&$echo) {
			$echo .= $stream->getContents();
		});
		$clientStream = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/upload']);

		$server->receive($client->send());                     // HEADERS: onRequest starts the fiber, which waits
		$client->receive($server->send());
		self::assertNotNull($future);
		self::assertFalse($future->isComplete());
		self::assertSame([], $seen);

		$clientStream->write('part one, ');
		$server->receive($client->send());                     // DATA: pushIncoming() wakes the fiber through the loop
		self::assertSame([], $seen, 'The fiber resumes from the loop, not inside the nghttp2 callback.');
		TAsync::sleep(0.001);                                  // the main fiber runs the loop: the fiber takes its step
		self::assertSame(['part one, '], $seen);
		self::assertFalse($future->isComplete(), 'The fiber waits for the rest of the body.');

		$clientStream->write('part two');
		$clientStream->markLocalClosed();
		$server->receive($client->send());                     // DATA with END_STREAM: the last piece, then end of stream
		self::assertSame('part one, part two', $future->await());
		self::assertSame(['part one, ', 'part two'], $seen);
		$client->receive($server->send());
		self::assertSame('200', $status);
		self::assertSame('PART ONE, PART TWO', $echo);
	}

	public function testAWorkerFiberReadWaitEndsWithTheCancelledToken()
	{
		if (!class_exists(TAsync::class)) {
			$this->markTestSkipped('The PRADO async API (Prado\\IO\\Async\\TAsync) is not available.');
		}
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$future = null;
		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server, &$future) {
			$future = TAsync::run(function () use ($server, $stream) {
				try {
					return $stream->readAsync(1024, new TCancellationToken(0.01));   // a body that never arrives
				} catch (TCancelledException $e) {
					$server->respond($stream, [':status' => '408']);
					$stream->markLocalClosed();
					throw $e;
				}
			});
		});
		$status = null;
		$client->attachEventHandler('onResponse', function ($session, $stream) use (&$status) {
			$status = $stream->getHeader(':status');
		});
		$client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/upload']);
		$server->receive($client->send());
		$client->receive($server->send());
		self::assertNotNull($future);
		self::assertFalse($future->isComplete());

		try {
			$future->await();                                  // the main fiber runs the loop until the timeout cancels the token
			self::fail('The cancelled token did not end the wait.');
		} catch (TCancelledException $e) {
			self::assertTrue($future->isRejected());
		}
		$client->receive($server->send());
		self::assertSame('408', $status, 'The session stays usable after the cancelled wait.');
	}

	// =========================================================================
	// writeAsync() backpressure and awaitResponse() against real nghttp2 sessions
	// =========================================================================

	public function testAWorkerFiberWritesALargeBodyUnderBackpressure()
	{
		$this->requireAsync();
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$chunk = str_repeat('x', 65536);
		$chunks = 16;                                          // 1 MiB, many flow-control windows
		$future = null;
		$serverStream = null;
		$afterReturn = [];
		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server, $chunk, $chunks, &$future, &$serverStream, &$afterReturn) {
			$serverStream = $stream;
			$future = TAsync::run(function () use ($server, $stream, $chunk, $chunks, &$afterReturn) {
				$server->respond($stream, [':status' => '200']);
				for ($i = 0; $i < $chunks; $i++) {
					$stream->writeAsync($chunk);               // waits while more than the peer's window is queued
					$afterReturn[] = $stream->getOutgoingLength();
				}
				$stream->markLocalClosed();
				return $chunks;
			});
		});
		$received = 0;
		$ended = false;
		$client->attachEventHandler('onData', function ($session, $stream) use (&$received) {
			$received += strlen($stream->getContents());
		});
		$client->attachEventHandler('onClose', function () use (&$ended) {
			$ended = true;
		});
		$clientStream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/large']);
		$clientStream->markLocalClosed();

		$rounds = 0;
		$maxQueued = 0;
		while (!$ended && $rounds++ < 2000) {
			$server->receive($client->send());
			if ($serverStream !== null) {
				$maxQueued = max($maxQueued, $serverStream->getOutgoingLength());
			}
			$client->receive($server->send());                 // the provider drains the queue and wakes the writer
			TAsync::sleep(0.0001);                             // the main fiber runs the loop: the writer takes a step
		}
		self::assertTrue($ended, 'The whole body was delivered.');
		self::assertSame($chunks, $future->await());
		self::assertSame($chunks * strlen($chunk), $received);
		self::assertCount($chunks, $afterReturn);
		self::assertLessThanOrEqual(65535, max($afterReturn), 'Each write returns once the queue is within the peer window.');
		self::assertGreaterThan(65535, $maxQueued, 'A write beyond the window is queued in full, then waits.');
		self::assertLessThanOrEqual(65535 + strlen($chunk), $maxQueued, 'The queue never exceeds the window plus one write.');
	}

	public function testAClientFiberAwaitsTheResponseAndReadsTheBody()
	{
		$this->requireAsync();
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server, &$serverStream) {
			$serverStream = $stream;
			$server->respond($stream, [':status' => '103', 'link' => '</style.css>; rel=preload']);
		});
		$clientStream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/ping']);
		$clientStream->markLocalClosed();
		$future = TAsync::run(function () use ($clientStream) {
			$headers = $clientStream->awaitResponse();         // waits for the final response headers
			$body = '';
			while (($bytes = $clientStream->readAsync(1024)) !== '') {
				$body .= $bytes;
			}
			return [$headers[':status'], $headers['content-type'], $headers['link'] ?? null, $body];
		});
		self::assertFalse($future->isComplete());

		$server->receive($client->send());
		$client->receive($server->send());                     // 103: an informational response
		TAsync::sleep(0.001);                                  // the loop resumes the fiber, which keeps waiting
		self::assertFalse($future->isComplete(), 'A 1xx response keeps the fiber waiting.');
		self::assertSame('103', $clientStream->getInformationalHeaders()[':status']);
		self::assertNull($clientStream->getHeader(':status'), 'A 1xx response stays out of the header section.');
		self::assertFalse($clientStream->hasFinalResponse());

		$server->respond($serverStream, [':status' => '200', 'content-type' => 'text/plain']);
		$serverStream->write('pong');
		$serverStream->markLocalClosed();
		$client->receive($server->send());
		self::assertSame(['200', 'text/plain', null, 'pong'], $future->await(), 'The 103 link field is not a field of the final response.');
	}

	public function testAwaitResponseThrowsWhenTheServerResetsTheStream()
	{
		$this->requireAsync();
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server) {
			$server->resetStream($stream->getStreamId(), TNgHttp2::REFUSED_STREAM);
		});
		$clientStream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/refused']);
		$clientStream->markLocalClosed();
		$future = TAsync::run(fn () => $clientStream->awaitResponse());

		$server->receive($client->send());
		$client->receive($server->send());                     // RST_STREAM: nghttp2 closes the stream, no response
		try {
			$future->await();                                  // the loop resumes the fiber, which re-checks and throws
			self::fail('The reset did not end the wait.');
		} catch (\RuntimeException $e) {
			self::assertStringContainsString('before a final response', $e->getMessage());
		}
		self::assertNull($client->getStream($clientStream->getStreamId()), 'nghttp2 closed the stream.');
		$server->close();
		$client->close();
	}

	// =========================================================================
	// pump(): a session driven over a socket on the event loop
	// =========================================================================

	public function testPumpDrivesAServerAndAClientOverASocketPair()
	{
		$this->requirePump();
		$this->assertPumpedEcho();
	}

	public function testPumpDrivesAServerAndAClientOnASocketReactorLoop()
	{
		$this->requirePump();
		// The TAsync loop a TSocketServerModule on a TSocketReactor serves with (PRADO 4.4 #1419).
		$prior = TAsync::getLoop();
		TAsync::setLoop(new TSocketReactor());
		try {
			$this->assertPumpedEcho();
		} finally {
			TAsync::setLoop($prior);
		}
	}

	/**
	 * Pumps a server and a client over a socket pair on the TAsync loop and asserts a 300 KB echo:
	 * worker fibers read and write under backpressure, and each pump returns after the GOAWAY.
	 */
	private function assertPumpedEcho(): void
	{
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		$serverTransport = new TAsyncStream($serverSocket);
		$clientTransport = new TAsyncStream($clientSocket);
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server) {
			TAsync::run(function () use ($server, $stream) {
				$body = '';
				while (($bytes = $stream->readAsync(65536)) !== '') {
					$body .= $bytes;
				}
				TAsync::sleep(0.005);                          // the response comes later: the pump must wake for it
				$server->respond($stream, [':status' => '200', 'x-echo-length' => (string) strlen($body)]);
				$stream->writeAsync(strrev($body));
				$stream->markLocalClosed();
			});
		});
		$serverPump = TAsync::run(fn () => $server->pump($serverTransport, new TCancellationToken(10.0)));
		$clientPump = TAsync::run(fn () => $client->pump($clientTransport, new TCancellationToken(10.0)));
		$exchange = TAsync::run(function () use ($client) {
			$stream = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/echo']);
			$stream->writeAsync(str_repeat('abc', 100000));    // 300 KB: several flow-control windows each way
			$stream->markLocalClosed();
			$headers = $stream->awaitResponse();
			$body = '';
			while (($bytes = $stream->readAsync(65536)) !== '') {
				$body .= $bytes;
			}
			$client->goaway();
			return [$headers[':status'], $headers['x-echo-length'], strlen($body), substr($body, 0, 6)];
		});

		self::assertSame(['200', '300000', 300000, 'cbacba'], $exchange->await());
		$clientPump->await();                                  // the GOAWAY is sent: the client wants no more I/O
		self::assertFalse($client->wantsIo());
		$serverPump->await();                                  // the GOAWAY arrived with no stream open: the server is done
		self::assertFalse($server->wantsIo());
		$clientTransport->close();
		$serverTransport->close();
	}

	public function testPumpClosesTheSessionAtEndOfStream()
	{
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		$transport = new TAsyncStream($serverSocket);
		$server = new TH2Session(true);
		$server->submitSettings([]);
		$pump = TAsync::run(fn () => $server->pump($transport, new TCancellationToken(10.0)));
		self::assertFalse($pump->isComplete(), 'The pump waits for the peer.');
		self::assertContains(TNgHttp2::FRAME_SETTINGS, $this->frameTypes($clientSocket->read(65536)), 'The pump wrote the SETTINGS.');
		$clientSocket->close();                                // the peer hangs up with nothing unread: end of stream, no reset
		$pump->await();
		try {
			$server->ping();
			self::fail('The session was not closed at end of stream.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_session_closed', $e->getErrorCode());
		}
		self::assertTrue($serverSocket->eof(), 'The transport reports end of stream.');
		$transport->close();
	}

	public function testPumpClosesTheSessionWhenTheTransportWriteFails()
	{
		$this->requirePump();
		// fwrite() on a socket the peer reset raises an E_NOTICE: TPhpErrorException under the PRADO
		// error handler, RuntimeException from TStream otherwise.  Both close the session.
		$failures = [
			new \RuntimeException('Unable to write to stream'),
			new TPhpErrorException(E_NOTICE, 'fwrite(): Send of 17 bytes failed with errno=32 Broken pipe', __FILE__, __LINE__),
		];
		foreach ($failures as $failure) {
			[$serverSocket, $clientSocket] = TSocketStream::pair();
			$failing = new class ($serverSocket->detach(), $failure) extends TSocketStream {
				public function __construct(mixed $resource, private \Throwable $failure)
				{
					parent::__construct($resource);
				}

				public function write(string $string): int
				{
					throw $this->failure;
				}
			};
			$transport = new TAsyncStream($failing);
			$server = new TH2Session(true);
			$server->submitSettings([]);                       // output to write on the first round
			$pump = TAsync::run(fn () => $server->pump($transport, new TCancellationToken(10.0)));
			$pump->await();
			try {
				$server->ping();
				self::fail('The session was not closed after the failed write (' . get_class($failure) . ').');
			} catch (THttp2Exception $e) {
				self::assertSame('http2_session_closed', $e->getErrorCode());
			}
			$clientSocket->close();
			$transport->close();
		}
	}

	public function testCloseFromAnotherFiberReturnsTheWaitingPump()
	{
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		$transport = new TAsyncStream($serverSocket);
		$server = new TH2Session(true);
		$server->submitSettings([]);
		$pump = TAsync::run(fn () => $server->pump($transport, new TCancellationToken(10.0)));
		self::assertFalse($pump->isComplete(), 'The pump waits for the peer.');
		$server->close();                                      // from the main fiber, outside any nghttp2 call
		$pump->await();                                        // returns: no TCancelledException, no error
		self::assertTrue($pump->isComplete());
		self::assertFalse($server->wantsIo());
		try {
			$server->ping();
			self::fail('The session is not closed.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_session_closed', $e->getErrorCode());
		}
		$clientSocket->close();
		$transport->close();
	}

	public function testPumpHoldsOutputTheTransportDoesNotAcceptAndWritesALaterSubmit()
	{
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		// A transport that accepts eight bytes per write: every frame is written in pieces, the rest
		// is held, and the pump waits for writability between the pieces.
		$throttled = new class ($serverSocket->detach()) extends TSocketStream {
			public string $written = '';
			public int $writes = 0;

			public function write(string $string): int
			{
				$count = parent::write(substr($string, 0, 8));
				$this->written .= substr($string, 0, $count);
				$this->writes++;
				return $count;
			}
		};
		$transport = new TAsyncStream($throttled);
		$server = new TH2Session(true);
		$server->submitSettings([]);
		$token = new TCancellationToken();
		$pump = TAsync::run(fn () => $server->pump($transport, $token));
		$server->ping('abcdefgh');                             // submitted while the SETTINGS are still held
		TAsync::sleep(0.05);                                   // the main fiber runs the loop: the pump writes piece by piece
		self::assertSame([TNgHttp2::FRAME_SETTINGS, TNgHttp2::FRAME_PING], $this->frameTypes($throttled->written));
		self::assertGreaterThan(2, $throttled->writes, 'The frames went out in pieces.');
		self::assertSame($throttled->written, $clientSocket->read(65536), 'The peer received every byte once, in order.');
		self::assertFalse($pump->isComplete(), 'Nothing is held: the pump waits for the peer.');
		$token->cancel();
		try {
			$pump->await();
			self::fail('The token did not end the pump.');
		} catch (TCancelledException $e) {
			self::assertSame('', $server->send(), 'No output was left behind.');
		}
		$clientSocket->close();
		$transport->close();
	}

	public function testPumpKeepsHeldOutputForTheNextSendWhenTheTokenCancelsIt()
	{
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		$refusing = new class ($serverSocket->detach()) extends TSocketStream {
			public function write(string $string): int
			{
				return 0;                                      // the socket buffer is full
			}
		};
		$transport = new TAsyncStream($refusing);
		$server = new TH2Session(true);
		$server->submitSettings([TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL => 1]);
		$pump = TAsync::run(fn () => $server->pump($transport, new TCancellationToken(0.02)));
		try {
			$pump->await();
			self::fail('The token did not end the pump.');
		} catch (TCancelledException $e) {
			self::assertTrue($server->wantsIo(), 'The session stays open.');
		}
		$held = $server->send();                               // the bytes the transport never accepted come first
		self::assertSame([TNgHttp2::FRAME_SETTINGS], $this->frameTypes($held));
		$client = new TH2Session(false);
		$client->submitSettings([]);
		$client->receive($held);
		self::assertSame(1, $client->getRemoteSetting(TNgHttp2::SETTINGS_ENABLE_CONNECT_PROTOCOL), 'The peer misses nothing.');
		$clientSocket->close();
		$transport->close();
	}

	public function testPumpWaitsAgainWhenTheTransportIsReadableWithoutBytes()
	{
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		// The first read yields nothing with the stream still open (TLS bookkeeping); the next read is real.
		$sparse = new class ($serverSocket->detach()) extends TSocketStream {
			public int $reads = 0;

			public function read(int $length): string
			{
				return ++$this->reads === 1 ? '' : parent::read($length);
			}
		};
		$transport = new TAsyncStream($sparse);
		$server = new TH2Session(true);
		$server->submitSettings([]);
		$requested = null;
		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server, &$requested) {
			$requested = $stream->getHeader(':path');
			$server->respond($stream, [':status' => '204']);
			$stream->markLocalClosed();
		});
		$pump = TAsync::run(fn () => $server->pump($transport, new TCancellationToken(10.0)));
		$client = new TH2Session(false);
		$client->submitSettings([]);
		$client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/sparse'])->markLocalClosed();
		$clientSocket->write($client->send());
		TAsync::sleep(0.05);                                   // the pump reads '' once, waits again, then reads the request
		self::assertSame('/sparse', $requested);
		self::assertGreaterThanOrEqual(2, $sparse->reads);
		self::assertFalse($pump->isComplete(), 'The empty read did not close the session.');
		self::assertTrue($server->wantsIo());
		$server->close();
		$pump->await();
		$clientSocket->close();
		$transport->close();
	}

	public function testPumpMovesDataBothWaysAtOnce()
	{
		$this->requirePump();
		// Both peers stream on one stream at the same time, with more in flight than any socket
		// buffer holds (1 MiB windows), so each pump must keep reading while its own output waits.
		$size = 1000000;
		$window = 1048576;
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		$serverTransport = new TAsyncStream($serverSocket);
		$clientTransport = new TAsyncStream($clientSocket);
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		foreach ([$server, $client] as $session) {
			$session->submitSettings([TNgHttp2::SETTINGS_INITIAL_WINDOW_SIZE => $window]);
			$session->submitWindowUpdate(0, $window - 65535);
		}
		$workers = [];
		$serverGot = 0;
		$server->attachEventHandler('onRequest', function ($session, $stream) use ($server, $size, &$workers, &$serverGot) {
			$server->respond($stream, [':status' => '200']);
			$workers[] = TAsync::run(function () use ($stream, $size) {
				$stream->writeAsync(str_repeat('s', $size));
				$stream->markLocalClosed();
			});
			$workers[] = TAsync::run(function () use ($stream, &$serverGot) {
				while (($bytes = $stream->readAsync(65536)) !== '') {
					$serverGot += strlen($bytes);
				}
			});
		});
		$token = new TCancellationToken(10.0);
		$serverPump = TAsync::run(fn () => $server->pump($serverTransport, $token));
		$clientPump = TAsync::run(fn () => $client->pump($clientTransport, $token));
		$exchange = TAsync::run(function () use ($client, $size, &$workers) {
			$stream = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/duplex']);
			$workers[] = TAsync::run(function () use ($stream, $size) {
				$stream->writeAsync(str_repeat('c', $size));
				$stream->markLocalClosed();
			});
			$stream->awaitResponse();
			$got = 0;
			while (($bytes = $stream->readAsync(65536)) !== '') {
				$got += strlen($bytes);
			}
			return $got;
		});
		self::assertSame($size, $exchange->await(), 'The client read the whole response while it was still sending.');
		foreach ($workers as $worker) {
			$worker->await();
		}
		self::assertSame($size, $serverGot, 'The server read the whole request while it was still sending.');
		$client->goaway();
		$clientPump->await();
		$serverPump->await();
		$clientTransport->close();
		$serverTransport->close();
	}

	public function testPumpClosesTheSessionWhenTheTransportReadFails()
	{
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		// A peer reset makes fread() fail on Linux; this stream fails every read the same way.
		$failing = new class ($serverSocket->detach()) extends TSocketStream {
			public function read(int $length): string
			{
				throw new \RuntimeException('Unable to read from stream');
			}
		};
		$transport = new TAsyncStream($failing);
		$server = new TH2Session(true);
		$server->submitSettings([]);
		$pump = TAsync::run(fn () => $server->pump($transport, new TCancellationToken(10.0)));
		$clientSocket->write('x');                             // the transport turns readable
		$pump->await();
		try {
			$server->ping();
			self::fail('The session was not closed after the failed read.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_session_closed', $e->getErrorCode());
		}
		$clientSocket->close();
		$transport->close();
	}

	public function testPumpEndsWithTheCancelledTokenAndLeavesTheSessionOpen()
	{
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		$transport = new TAsyncStream($serverSocket);
		$server = new TH2Session(true);
		$server->submitSettings([]);
		$pump = TAsync::run(fn () => $server->pump($transport, new TCancellationToken(0.02)));
		try {
			$pump->await();
			self::fail('The token did not end the pump.');
		} catch (TCancelledException $e) {
			self::assertTrue($server->wantsIo(), 'The session stays open.');
		}
		$again = TAsync::run(fn () => $server->pump($transport, new TCancellationToken(0.02)));
		self::assertFalse($again->isComplete(), 'The pump can be called again.');
		try {
			$again->await();
			self::fail('The second token did not end the pump.');
		} catch (TCancelledException $e) {
			self::assertTrue($server->wantsIo(), 'The session stays open.');
		}
		$clientSocket->close();
		$transport->close();
	}

	public function testPumpRefusesASecondFiberAndATransportWithoutAResource()
	{
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		$transport = new TAsyncStream($serverSocket);
		$server = new TH2Session(true);
		$server->submitSettings([]);
		$token = new TCancellationToken();
		$pump = TAsync::run(fn () => $server->pump($transport, $token));
		try {
			$server->pump($transport);
			self::fail('A second pump did not throw.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_pump_in_progress', $e->getErrorCode());
		}
		$token->cancel();
		try {
			$pump->await();
			self::fail('The cancelled token did not end the first pump.');
		} catch (TCancelledException $e) {
			self::assertTrue($pump->isRejected());
		}
		try {
			$server->pump(new TAsyncStream(new TH2Stream($server, 1)));   // a stream that owns no PHP resource
			self::fail('A transport without a resource did not throw.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_pump_transport', $e->getErrorCode());
		}
		$clientSocket->close();
		$transport->close();                                   // the socket stream's resource is gone
		try {
			$server->pump($transport);
			self::fail('A transport whose resource is closed did not throw.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_pump_transport', $e->getErrorCode());
		}
	}

	public function testPumpRethrowsAHandlerThrowableAndStaysUsable()
	{
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		$transport = new TAsyncStream($serverSocket);
		$server = new TH2Session(true);
		$server->submitSettings([]);
		$server->attachEventHandler('onRequest', function ($session, $stream) {
			throw new \LogicException('handler bug');
		});
		$pump = TAsync::run(fn () => $server->pump($transport, new TCancellationToken(10.0)));

		$client = new TH2Session(false);                       // driven by hand over the other socket
		$client->submitSettings([]);
		$stream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/']);
		$stream->markLocalClosed();
		$clientSocket->write($client->send());
		try {
			$pump->await();
			self::fail('The handler Throwable did not leave the pump.');
		} catch (\LogicException $e) {
			self::assertSame('handler bug', $e->getMessage());
		}
		self::assertTrue($server->wantsIo(), 'The session stays usable.');
		self::assertNotNull($server->getStream($stream->getStreamId()), 'The request stream opened.');
		$server->close();
		$clientSocket->close();
		$transport->close();
	}

	// =========================================================================
	// Header list limit
	// =========================================================================

	public function testHeaderListLimitDefaultsAndIsAdvertised()
	{
		[$server, $client] = $this->newPair();
		self::assertSame(65536, TH2Session::DEFAULT_MAX_HEADER_LIST_SIZE);
		self::assertSame(65536, $server->getMaxHeaderListSize(), 'A session with no options has the default limit.');
		$this->pump($server, $client, 2);
		self::assertSame(65536, $client->getRemoteSetting(TNgHttp2::SETTINGS_MAX_HEADER_LIST_SIZE), 'The server advertised its limit.');
		self::assertSame(65536, $server->getRemoteSetting(TNgHttp2::SETTINGS_MAX_HEADER_LIST_SIZE), 'So did the client.');
		$server->close();
		$client->close();

		$options = new TH2Options();
		$options->setMaxHeaderListSize(0);                     // no limit: nothing to advertise
		$server = new TH2Session(true, $options);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([TNgHttp2::SETTINGS_MAX_HEADER_LIST_SIZE => 1234]);   // the caller's value is sent as given
		$this->pump($server, $client, 2);
		self::assertSame(0, $server->getMaxHeaderListSize());
		self::assertSame(0xFFFFFFFF, $client->getRemoteSetting(TNgHttp2::SETTINGS_MAX_HEADER_LIST_SIZE), 'An unlimited session advertises none.');
		self::assertSame(1234, $server->getRemoteSetting(TNgHttp2::SETTINGS_MAX_HEADER_LIST_SIZE));
		self::assertSame(65536, $client->getMaxHeaderListSize(), 'The advertised value does not change the enforced limit.');
		$server->close();
		$client->close();
	}

	public function testHeaderListAtTheLimitIsAcceptedAndOneByteOverResetsTheStream()
	{
		$request = [':method' => 'GET', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/', 'x-fill' => str_repeat('a', 300)];
		$size = 0;
		foreach ($request as $name => $value) {
			$size += strlen($name) + strlen($value) + 32;      // RFC 9113 §6.5.2
		}
		foreach ([$size => true, $size - 1 => false] as $limit => $accepted) {
			$options = new TH2Options();
			$options->setMaxHeaderListSize($limit);
			$server = new TH2Session(true, $options);
			$client = new TH2Session(false);
			$server->submitSettings([]);
			$client->submitSettings([]);
			$requests = [];
			$invalid = [];
			$clientClosed = 0;
			$server->attachEventHandler('onRequest', function ($s, $stream) use (&$requests, $server) {
				$requests[] = $stream->getHeader(':path');
				$server->respond($stream, [':status' => '200']);
				$stream->markLocalClosed();
			});
			$server->attachEventHandler('onInvalidFrame', function ($s, $info) use (&$invalid) {
				$invalid[] = $info;
			});
			$client->attachEventHandler('onClose', function () use (&$clientClosed) {
				$clientClosed++;
			});
			$first = $client->request($request);
			$first->markLocalClosed();
			$server->receive($client->send());
			$reply = $server->send();
			$client->receive($reply);
			if ($accepted) {
				self::assertSame(['/'], $requests, "A header list of exactly $limit bytes is accepted.");
				self::assertSame([], $invalid);
				self::assertSame('200', $first->getHeader(':status'));
			} else {
				self::assertSame([], $requests, 'A header list one byte over the limit raises no request.');
				self::assertSame([['type' => TNgHttp2::FRAME_HEADERS, 'streamId' => $first->getStreamId(), 'flags' => 0, 'error' => TNgHttp2::ERR_TEMPORAL_CALLBACK_FAILURE]], $invalid);
				self::assertContains(TNgHttp2::FRAME_RST_STREAM, $this->frameTypes($reply), 'The stream is reset.');
				self::assertNull($first->getHeader(':status'));
				self::assertSame(1, $clientClosed, 'The client saw its stream end.');
				self::assertNull($server->getStream($first->getStreamId()), 'No stream was opened for it.');
				// The session stays usable: a request under the limit is served.
				$second = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'example.com', ':path' => '/small']);
				$second->markLocalClosed();
				$this->pump($server, $client, 2);
				self::assertSame(['/small'], $requests);
				self::assertSame('200', $second->getHeader(':status'));
			}
			$server->close();
			$client->close();
		}
	}

	public function testTheDefaultLimitRejectsWhatAnUnlimitedSessionAccepts()
	{
		// A 4000-byte field sent once and referenced 19 more times: 4 KB on the wire, an 80 KB header
		// list.  (nghttp2 refuses to send a header block that large, so the bytes are written raw.)
		$block = "\x82\x86\x84\x41\x01h" . "\x40\x06x-fill\x7f\xa1\x1e" . str_repeat('a', 4000) . str_repeat("\xbe", 19);
		$wire = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" . $this->rawFrame(TNgHttp2::FRAME_SETTINGS, 0, 0, '') . $this->rawFrame(TNgHttp2::FRAME_HEADERS, 0x5, 1, $block);
		foreach (['default' => [], 'off' => [20 * 4000 + 19 * 2]] as $limit => $expected) {
			$options = new TH2Options();
			$options->setMaxHeaderListSize($limit === 'off' ? 0 : null);
			$server = new class (true, $options) extends TH2Session {
				/** @return int[] The number of pending header blocks and of pending sizes. */
				public function pendingCounts(): array
				{
					return [count($this->getPendingHeadersDirect()), count($this->getPendingHeaderSizesDirect())];
				}
			};
			$server->submitSettings([]);
			$lengths = [];
			$server->attachEventHandler('onRequest', function ($s, $stream) use (&$lengths) {
				$lengths[] = strlen($stream->getHeader('x-fill'));   // the repeats are joined with ", "
			});
			$server->receive($wire);
			self::assertSame($expected, $lengths, "Limit $limit.");
			self::assertSame([0, 0], $server->pendingCounts(), 'No header block or size stays pending after the block ended.');
			$server->close();
		}
	}

	public function testAnHpackBombIsStoppedAtTheLimit()
	{
		// One 4000-byte dynamic-table entry referenced by 1-byte indexes: 16 KB on the wire decodes to
		// a 49 MB header list.  nghttp2 does not bound it; the session's limit does.
		$server = new TH2Session(true);
		$server->submitSettings([]);
		$requests = 0;
		$invalid = [];
		$server->attachEventHandler('onRequest', function () use (&$requests) {
			$requests++;
		});
		$server->attachEventHandler('onInvalidFrame', function ($s, $info) use (&$invalid) {
			$invalid[] = $info['error'];
		});
		$block = "\x82\x86\x84\x41\x01h" . "\x40\x06x-bomb\x7f\xa1\x1e" . str_repeat('a', 4000);
		$block .= str_repeat("\xbe", 16384 - strlen($block));  // index 62: the entry just added, 12,000 times
		$wire = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" . $this->rawFrame(TNgHttp2::FRAME_SETTINGS, 0, 0, '') . $this->rawFrame(TNgHttp2::FRAME_HEADERS, 0x5, 1, $block);
		memory_reset_peak_usage();
		$before = memory_get_usage();
		$server->receive($wire);
		self::assertLessThan(8 * 1048576, memory_get_peak_usage() - $before, 'The header list was not accumulated.');
		self::assertSame(0, $requests);
		self::assertSame([TNgHttp2::ERR_TEMPORAL_CALLBACK_FAILURE], $invalid, 'The overflow is reported once.');
		self::assertContains(TNgHttp2::FRAME_RST_STREAM, $this->frameTypes($server->send()));
		$server->ping();                                       // the session is still open
		$server->close();
	}

	public function testAResponseOverTheClientLimitResetsTheStream()
	{
		$options = new TH2Options();
		$options->setMaxHeaderListSize(200);
		$server = new TH2Session(true);
		$client = new TH2Session(false, $options);             // also the client *_new2 path
		$server->submitSettings([]);
		$client->submitSettings([]);
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '200', 'x-fill' => str_repeat('b', 400)]);
			$stream->markLocalClosed();
		});
		$responses = 0;
		$closed = 0;
		$client->attachEventHandler('onResponse', function () use (&$responses) {
			$responses++;
		});
		$client->attachEventHandler('onClose', function () use (&$closed) {
			$closed++;
		});
		$stream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$stream->markLocalClosed();
		$this->pump($server, $client, 3);
		self::assertSame(0, $responses, 'The oversized response is not delivered.');
		self::assertSame(1, $closed, 'The stream ended.');
		self::assertFalse($stream->hasFinalResponse());
		$server->close();
		$client->close();
	}

	// =========================================================================
	// Stream and session close
	// =========================================================================

	public function testClosingAnUnansweredRequestStreamResetsIt()
	{
		[$server, $client] = $this->newPair();
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$serverStream) {
			$serverStream = $stream;                           // no respond()
		});
		$clientClosed = 0;
		$client->attachEventHandler('onClose', function () use (&$clientClosed) {
			$clientClosed++;
		});
		$clientStream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$clientStream->markLocalClosed();                      // the request is complete: the peer has finished
		$this->pump($server, $client, 2);
		self::assertTrue($serverStream->eof());
		self::assertFalse($serverStream->hasHeadersSubmitted());
		self::assertTrue($clientStream->hasHeadersSubmitted(), 'A request is submitted when the stream is created.');

		$serverStream->close();
		$wire = $server->send();
		self::assertContains(TNgHttp2::FRAME_RST_STREAM, $this->frameTypes($wire), 'With no response to end, the stream is reset.');
		$client->receive($wire);
		self::assertSame(1, $clientClosed, 'The client is not left waiting for a response.');
		self::assertNull($server->getStream($clientStream->getStreamId()), 'nghttp2 closed the stream on the server.');
		$server->close();
		$client->close();
	}

	public function testClosingAnAnsweredStreamStillEndsItWithEndStream()
	{
		[$server, $client] = $this->newPair();
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream) {
			$server->respond($stream, [':status' => '204']);
			$serverStream = $stream;
		});
		$clientStream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$clientStream->markLocalClosed();
		$this->pump($server, $client, 2);
		self::assertTrue($serverStream->hasHeadersSubmitted());
		$serverStream->close();
		$wire = $server->send();
		self::assertNotContains(TNgHttp2::FRAME_RST_STREAM, $this->frameTypes($wire));
		$client->receive($wire);
		self::assertTrue($clientStream->eof(), 'The response ended with END_STREAM.');
		$server->close();
		$client->close();
	}

	public function testSessionCloseRaisesOnCloseForTheStreamsStillOpen()
	{
		[$server, $client] = $this->newPair();
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '200']);
		});
		$closed = [];
		$open = [];
		$server->attachEventHandler('onClose', function ($session, $stream) use (&$closed, &$open) {
			$closed[] = $stream->getStreamId();
			$open[] = $stream->isWritable();
			try {
				$session->ping();
			} catch (THttp2Exception $e) {
				$open[] = $e->getErrorCode();                  // the session is already closed in the handler
			}
		});
		$one = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/1']);
		$two = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/2']);
		$this->pump($server, $client, 2);
		self::assertSame([], $closed);

		$server->close();
		self::assertSame([$one->getStreamId(), $two->getStreamId()], $closed, 'Each open stream is reported once.');
		self::assertSame([false, 'http2_session_closed', false, 'http2_session_closed'], $open);
		$server->close();                                      // idempotent: no second report
		self::assertCount(2, $closed);
		$client->close();
	}

	public function testSessionCloseReportsEveryStreamBeforeRethrowingTheFirstHandlerThrowable()
	{
		[$server, $client] = $this->newPair();
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '200']);
		});
		$closed = 0;
		$server->attachEventHandler('onClose', function ($session, $stream) use (&$closed) {
			$closed++;
			throw new \RuntimeException('close handler ' . $closed);
		});
		$client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/1']);
		$client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/2']);
		$this->pump($server, $client, 2);
		try {
			$server->close();
			self::fail('The handler Throwable was not rethrown.');
		} catch (\RuntimeException $e) {
			self::assertSame('close handler 1', $e->getMessage(), 'The first one is rethrown.');
		}
		self::assertSame(2, $closed, 'The second stream was still reported.');
		self::assertFalse($server->wantsIo(), 'The session is closed.');
		$client->close();
	}

	public function testACollectedSessionRaisesNoOnClose()
	{
		[$server, $client] = $this->newPair();
		$closed = 0;
		$server->attachEventHandler('onRequest', function ($s, $stream) {
			// leave the stream open
		});
		$server->attachEventHandler('onClose', function () use (&$closed) {
			$closed++;
		});
		$client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$server->receive($client->send());
		unset($server);
		gc_collect_cycles();
		self::assertSame(0, $closed, 'The destructor closes without running handlers.');
		$client->close();
	}

	public function testAThrowingOnCloseHandlerStillForgetsTheStream()
	{
		[$server, $client] = $this->newPair();
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '200']);
			$stream->markLocalClosed();
		});
		$seen = null;
		$server->attachEventHandler('onClose', function ($session, $stream) use (&$seen) {
			$seen = $session->getStream($stream->getStreamId());   // still mapped while the handler runs
			throw new \RuntimeException('close handler');
		});
		$stream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$stream->markLocalClosed();
		$thrown = 0;
		for ($i = 0; $i < 3; $i++) {
			try {
				$server->receive($client->send());
				$client->receive($server->send());
			} catch (\RuntimeException $e) {
				self::assertSame('close handler', $e->getMessage());
				$thrown++;
			}
		}
		self::assertSame(1, $thrown);
		self::assertNotNull($seen);
		self::assertNull($server->getStream($stream->getStreamId()), 'The closed stream does not stay in the session.');
		$server->close();
		$client->close();
	}

	public function testTheFirstThrowableOfACallWins()
	{
		[$server, $client] = $this->newPair();
		$server->attachEventHandler('onRequest', function () {
			throw new \RuntimeException('first');
		});
		$dataSeen = 0;
		$server->attachEventHandler('onData', function () use (&$dataSeen) {
			$dataSeen++;
			throw new \LogicException('second');
		});
		$stream = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$stream->write('body');                                // HEADERS and DATA reach the server in one receive()
		try {
			$server->receive($client->send());
			self::fail('The handler Throwable was not rethrown.');
		} catch (\RuntimeException $e) {
			self::assertSame('first', $e->getMessage());
		}
		self::assertSame(1, $dataSeen, 'The later frame was still processed.');
		$server->receive('');                                  // nothing is left pending
		$server->send();
		$server->close();
		$client->close();
	}

	// =========================================================================
	// Receive flow control
	// =========================================================================

	public function testAutomaticFlowControlBuffersAnUnreadBody()
	{
		[$server, $client] = $this->newPair();
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream) {
			$server->respond($stream, [':status' => '200']);
			$serverStream = $stream;
		});
		$clientStream = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$clientStream->write(str_repeat('x', 300000));
		$this->pump($server, $client, 30);
		self::assertSame(300000, $serverStream->getIncomingLength(), 'nghttp2 reopens the window as DATA arrives: the stream buffers it all.');
		$server->close();
		$client->close();
	}

	public function testConsumeOnReadHoldsThePeerAtTheWindowUntilTheApplicationReads()
	{
		$options = new TH2Options();
		$options->setConsumeOnRead(true);
		$server = new TH2Session(true, $options);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream) {
			$server->respond($stream, [':status' => '200']);
			$serverStream = $stream;
		});
		$body = str_repeat('0123456789', 30000);
		$clientStream = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$clientStream->write($body);
		$clientStream->markLocalClosed();
		$this->pump($server, $client, 30);
		self::assertSame(65535, $serverStream->getIncomingLength(), 'The peer stopped at the window.');
		self::assertSame(300000 - 65535, $clientStream->getOutgoingLength(), 'The rest waits on the client.');

		$received = '';
		for ($i = 0; $i < 200 && !$serverStream->eof(); $i++) {
			$received .= $serverStream->read(16384);           // each read reopens the window by what it returned
			$this->pump($server, $client, 2);
			self::assertLessThanOrEqual(65535, $serverStream->getIncomingLength(), 'The buffer never exceeds the window.');
		}
		self::assertSame($body, $received);
		self::assertSame(0, $clientStream->getOutgoingLength());
		$server->close();
		$client->close();
	}

	public function testConsumeOnReadReturnsTheUnreadBytesOfAClosedStreamToTheConnection()
	{
		$options = new TH2Options();
		$options->setConsumeOnRead(true);
		$server = new TH2Session(true, $options);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '200']);
			$stream->markLocalClosed();                        // the body is never read
		});
		for ($n = 1; $n <= 10; $n++) {                         // 160 KB in all: more than two connection windows
			$stream = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => "/$n"]);
			$stream->write(str_repeat('y', 16000));
			$stream->markLocalClosed();
			$this->pump($server, $client, 4);
			self::assertSame(0, $stream->getOutgoingLength(), "Request $n was sent in full: the connection window did not run dry.");
			self::assertSame('200', $stream->getHeader(':status'));
		}
		$server->close();
		$client->close();
	}

	public function testDataBehindARefusedRequestDoesNotUseUpTheConnectionWindow()
	{
		// TH2Stream::close() resets a stream whose peer still sends.  nghttp2 keeps the DATA of a
		// stream being reset to itself and returns it to the connection window, in both manual modes.
		foreach (['setNoAutoWindowUpdate', 'setConsumeOnRead'] as $setter) {
			$options = new TH2Options();
			$options->$setter(true);
			$server = new TH2Session(true, $options);
			$client = new TH2Session(false);
			$server->submitSettings([]);
			$client->submitSettings([]);
			$server->attachEventHandler('onRequest', function ($s, $stream) {
				$stream->close();                              // refuse it: the DATA right behind the HEADERS is never delivered
			});
			for ($n = 1; $n <= 10; $n++) {
				$stream = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => "/$n"]);
				$stream->write(str_repeat('z', 16000));
				$this->pump($server, $client, 4);
			}
			self::assertGreaterThan(0, $client->getRemoteWindowSize(), "$setter: the refused bodies did not use up the connection window.");
			$server->close();
			$client->close();
		}
	}

	public function testConsumeReceivedDoesNothingOutsideItsModeOrOnAClosedSession()
	{
		[$server, $client] = $this->newPair();
		$sent = [];
		$server->attachEventHandler('onFrameSent', function ($s, $info) use (&$sent) {
			$sent[] = $info['type'];
		});
		$this->pump($server, $client, 2);
		$sent = [];
		$server->consumeReceived(1, 40000);                    // automatic flow control: nghttp2 does the accounting
		$server->consumeReceived(0, 40000);
		$server->send();
		self::assertNotContains(TNgHttp2::FRAME_WINDOW_UPDATE, $sent);
		$server->close();
		$server->consumeReceived(1, 10);                       // a closed session: no nghttp2 call, no throw
		$client->close();
	}

	// =========================================================================
	// Submitted header validation
	// =========================================================================

	public function testSubmittedHeadersMustBeValid()
	{
		[$server, $client] = $this->newPair();
		$base = [':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/'];
		$invalid = [
			'an empty name' => ['' => 'v'],
			'a name with a space' => ['x bad' => 'v'],
			'a name with a control character' => ["x-a\r\nx-b" => 'v'],
			'a name with a colon inside' => ['x:y' => 'v'],
			'a bare colon' => [':' => 'v'],
			'a value with CR LF' => ['x-a' => "v\r\nx-injected: 1"],
			'a value with a bare LF' => ['x-a' => "v\nw"],
			'a value with a NUL' => ['x-a' => "v\0w"],
		];
		foreach ($invalid as $what => $extra) {
			try {
				$client->request($base + $extra);
				self::fail("request() accepted $what.");
			} catch (THttp2Exception $e) {
				self::assertSame('http2_header_invalid', $e->getErrorCode(), $what);
				self::assertStringNotContainsString("\n", $e->getMessage(), 'The message escapes control characters.');
			}
		}
		$preface = $client->send();
		self::assertSame([TNgHttp2::FRAME_SETTINGS], $this->frameTypes(substr($preface, 24)), 'Nothing but the preface and the SETTINGS went out.');
		$server->receive($preface);

		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$serverStream) {
			$serverStream = $stream;
		});
		$valid = $client->request($base + ['X-Empty' => '', 'x-tab' => "a\tb", 'x_under.score~!' => 'ok', '123' => 'digits']);
		$valid->markLocalClosed();
		$server->receive($client->send());
		self::assertSame('', $serverStream->getHeader('x-empty'), 'An empty value is valid.');
		self::assertSame("a\tb", $serverStream->getHeader('x-tab'));
		self::assertSame('ok', $serverStream->getHeader('x_under.score~!'));
		self::assertSame('digits', $serverStream->getHeader('123'));
		try {
			$server->respond($serverStream, [':status' => '200', 'x-a' => "v\r\n"]);
			self::fail('respond() accepted a value with CR LF.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_header_invalid', $e->getErrorCode());
		}
		self::assertFalse($serverStream->hasHeadersSubmitted(), 'A rejected response is not submitted.');
		try {
			$server->submitTrailers($serverStream->getStreamId(), ['bad name' => 'v']);
			self::fail('submitTrailers() accepted a name with a space.');
		} catch (THttp2Exception $e) {
			self::assertSame('http2_header_invalid', $e->getErrorCode());
		}
		$server->close();
		$client->close();
	}

	// =========================================================================
	// Misuse errors, options, and the PING payload
	// =========================================================================

	public function testMisuseSurfacesAsSessionFailed()
	{
		[$server, $client] = $this->newPair();
		$stream = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$calls = [
			'request() on a server' => fn () => $server->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']),
			'respond() on a client' => fn () => $client->respond($stream, [':status' => '200']),
			'resetStream(0)' => fn () => $server->resetStream(0),
			'consume() under automatic flow control' => fn () => $server->consume(1, 10),
		];
		foreach ($calls as $what => $call) {
			try {
				$call();
				self::fail("$what did not throw.");
			} catch (THttp2Exception $e) {
				self::assertSame('http2_session_failed', $e->getErrorCode(), $what);
			}
		}
		$server->close();
		$client->close();
	}

	public function testAClientSessionTakesOptions()
	{
		$options = new TH2Options();
		$options->setPeerMaxConcurrentStreams(1);              // until the server's SETTINGS say otherwise
		$client = new TH2Session(false, $options);
		$client->submitSettings([]);
		$client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/1']);
		$client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/2']);
		$types = array_count_values($this->frameTypes(substr($client->send(), 24)));   // after the 24-byte preface
		self::assertSame(1, $types[TNgHttp2::FRAME_HEADERS], 'Only one request opens before the peer raises the limit.');
		$client->close();
	}

	public function testPingPayloadIsPaddedWithZerosAndCutAtEightBytes()
	{
		$server = new TH2Session(true);
		foreach (['ab' => "ab\0\0\0\0\0\0", '123456789' => '12345678', '' => "\0\0\0\0\0\0\0\0"] as $payload => $onTheWire) {
			$server->ping((string) $payload);
			$frame = $server->send();
			self::assertSame([TNgHttp2::FRAME_PING], $this->frameTypes($frame));
			self::assertSame($onTheWire, substr($frame, 9), "ping('$payload')");
		}
		$server->close();
	}

	// =========================================================================
	// pump(): wakes and held output
	// =========================================================================

	public function testPumpSendsARequestAndAStreamWriteSubmittedWhileItWaits()
	{
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		$serverTransport = new TAsyncStream($serverSocket);
		$clientTransport = new TAsyncStream($clientSocket);
		[$server, $client] = $this->newPair();
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$serverStream) {
			$serverStream = $stream;
		});
		$token = new TCancellationToken(10.0);
		$serverPump = TAsync::run(fn () => $server->pump($serverTransport, $token));
		$clientPump = TAsync::run(fn () => $client->pump($clientTransport, $token));
		TAsync::sleep(0.05);                                   // the SETTINGS exchange completes: both pumps wait with nothing to do

		$clientStream = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/chat']);
		TAsync::sleep(0.05);                                   // nothing else happens on the connection: only request() can wake the pump
		self::assertNotNull($serverStream, 'request() woke the client pump.');

		$server->respond($serverStream, [':status' => '200']);
		TAsync::sleep(0.05);
		self::assertTrue($clientStream->hasFinalResponse(), 'respond() woke the server pump.');

		$serverStream->write('late');                          // a tunnel write on an idle connection: resumeStream() wakes the pump
		$read = TAsync::run(fn () => $clientStream->readAsync(100, new TCancellationToken(2.0)));
		self::assertSame('late', $read->await());

		$token->cancel();
		foreach ([$serverPump, $clientPump] as $pump) {
			try {
				$pump->await();
				self::fail('The token did not end the pump.');
			} catch (TCancelledException $e) {
				// expected
			}
		}
		$server->close();
		$client->close();
		$clientTransport->close();
		$serverTransport->close();
	}

	public function testPumpReturnsOnlyAfterTheHeldGoawayIsWritten()
	{
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		$throttled = new class ($serverSocket->detach()) extends TSocketStream {
			public string $written = '';

			public function write(string $string): int
			{
				$count = parent::write(substr($string, 0, 8));  // eight bytes per write: a frame goes out in pieces
				$this->written .= substr($string, 0, $count);
				return $count;
			}
		};
		$transport = new TAsyncStream($throttled);
		$server = new TH2Session(true);
		$server->submitSettings([]);
		$pump = TAsync::run(fn () => $server->pump($transport, new TCancellationToken(10.0)));
		$server->goaway();                                     // the session wants no more I/O once the GOAWAY is drained
		$pump->await();
		self::assertSame([TNgHttp2::FRAME_SETTINGS, TNgHttp2::FRAME_GOAWAY], $this->frameTypes($throttled->written));
		self::assertSame(9 + 12 + 9 + 8, strlen($throttled->written), 'The pump wrote the whole GOAWAY before it returned.');
		self::assertSame($throttled->written, $clientSocket->read(65536));
		self::assertSame('', $server->send(), 'Nothing was left held.');
		$server->close();
		$clientSocket->close();
		$transport->close();
	}

	public function testServerAdvertisesADefaultConcurrentStreamLimit()
	{
		[$server, $client] = $this->newPair();
		self::assertSame(100, TH2Session::DEFAULT_MAX_CONCURRENT_STREAMS);
		$this->pump($server, $client, 2);
		self::assertSame(100, $client->getRemoteSetting(TNgHttp2::SETTINGS_MAX_CONCURRENT_STREAMS), 'The server advertised the default limit.');
		self::assertSame(0xFFFFFFFF, $server->getRemoteSetting(TNgHttp2::SETTINGS_MAX_CONCURRENT_STREAMS), 'A client advertises none: it declines push.');
		$server->close();
		$client->close();

		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([TNgHttp2::SETTINGS_MAX_CONCURRENT_STREAMS => 7]);   // the caller's value is sent as given
		$client->submitSettings([]);
		$this->pump($server, $client, 2);
		self::assertSame(7, $client->getRemoteSetting(TNgHttp2::SETTINGS_MAX_CONCURRENT_STREAMS));
		$server->close();
		$client->close();
	}

	public function testAClientHoldsRequestsOverTheServersDefaultLimit()
	{
		[$server, $client] = $this->newPair();
		$this->pump($server, $client, 2);                      // the client learns the limit
		$requests = 0;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$requests) {
			$requests++;
			$server->respond($stream, [':status' => '200']);
			$stream->markLocalClosed();                        // answered and ended; the client has not ended its side
		});
		$streams = [];
		for ($i = 0; $i < 150; $i++) {
			$streams[] = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/' . $i]);
		}
		$this->pump($server, $client);
		self::assertSame(100, $requests, 'The server holds 100 streams; the client keeps the other 50 back.');
		self::assertNotNull($server->getStream($streams[99]->getStreamId()));
		self::assertNull($server->getStream($streams[100]->getStreamId()));

		for ($i = 0; $i < 10; $i++) {
			$streams[$i]->markLocalClosed();                   // ten streams complete and leave the server
		}
		$this->pump($server, $client);
		self::assertSame(110, $requests, 'Each finished stream admits a waiting request.');
		self::assertNull($server->getStream($streams[0]->getStreamId()));
		$server->close();
		$client->close();
	}

	public function testAStreamOverTheLimitIsRefusedBeforeTheClientAcknowledgesIt()
	{
		$server = new TH2Session(true);
		$server->submitSettings([TNgHttp2::SETTINGS_MAX_CONCURRENT_STREAMS => 2]);
		$requests = [];
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$requests) {
			$requests[] = $stream->getStreamId();
		});
		$invalid = [];
		$server->attachEventHandler('onInvalidFrame', function ($s, $info) use (&$invalid) {
			$invalid[] = $info['streamId'];
		});
		// A client that has not read the SETTINGS yet opens three streams.
		$server->receive($this->rawClientPreface() . $this->rawRequests([1, 3, 5]));
		self::assertSame([1, 3], $requests, 'The third stream never reaches the application.');
		self::assertSame([5], $invalid);
		$resets = array_values(array_filter($this->frames($server->send()), fn ($frame) => $frame['type'] === TNgHttp2::FRAME_RST_STREAM));
		self::assertCount(1, $resets);
		self::assertSame(5, $resets[0]['streamId']);
		self::assertSame(pack('N', TNgHttp2::REFUSED_STREAM), $resets[0]['payload'], 'The client may retry a refused stream.');
		self::assertTrue($server->wantsIo(), 'The connection stays open.');
		$server->close();
	}

	public function testAStreamOverTheLimitEndsTheConnectionOnceTheClientAcknowledgedIt()
	{
		$server = new TH2Session(true);
		$server->submitSettings([TNgHttp2::SETTINGS_MAX_CONCURRENT_STREAMS => 2]);
		$requests = [];
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$requests) {
			$requests[] = $stream->getStreamId();
		});
		$invalid = [];
		$server->attachEventHandler('onInvalidFrame', function ($s, $info) use (&$invalid) {
			$invalid[] = $info['streamId'];
		});
		$server->receive($this->rawClientPreface());
		$server->send();
		$server->receive($this->rawFrame(TNgHttp2::FRAME_SETTINGS, 0x01, 0, ''));   // the client's SETTINGS ACK: it knows the limit
		$server->receive($this->rawRequests([1, 3, 5]));
		self::assertSame([1, 3], $requests);
		self::assertSame([5], $invalid);
		$frames = $this->frames($server->send());
		self::assertCount(1, $frames);
		self::assertSame(TNgHttp2::FRAME_GOAWAY, $frames[0]['type'], 'A client that ignores the acknowledged limit loses the connection.');
		self::assertSame(pack('NN', 3, TNgHttp2::PROTOCOL_ERROR), substr($frames[0]['payload'], 0, 8), 'Last stream 3, PROTOCOL_ERROR.');
		self::assertFalse($server->wantsIo());
		$server->close();
	}

	/**
	 * @return string The client connection preface and an empty SETTINGS frame.
	 */
	private function rawClientPreface(): string
	{
		return "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" . $this->rawFrame(TNgHttp2::FRAME_SETTINGS, 0, 0, '');
	}

	/**
	 * @param int[] $streamIds The stream ids to open.
	 * @return string One HEADERS frame per id (END_HEADERS, the request body open): indexed
	 *   `:method GET`, `:scheme http`, `:path /`, and a literal `:authority`.
	 */
	private function rawRequests(array $streamIds): string
	{
		$bytes = '';
		foreach ($streamIds as $id) {
			$bytes .= $this->rawFrame(TNgHttp2::FRAME_HEADERS, 0x04, $id, "\x82\x86\x84\x41\x01h");
		}
		return $bytes;
	}

	public function testResetAfterEndSendsTheWholeResponseThenStopsThePeer()
	{
		[$server, $client] = $this->newPair();
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream) {
			$serverStream = $stream;
			$server->respond($stream, [':status' => '413']);
			$stream->write('too large');
			$stream->setResetAfterEnd(true);
			$stream->markLocalClosed();
		});
		$serverClosed = 0;
		$server->attachEventHandler('onClose', function () use (&$serverClosed) {
			$serverClosed++;
		});
		$status = null;
		$body = '';
		$clientClosed = 0;
		$client->attachEventHandler('onResponse', function ($s, $stream) use (&$status) {
			$status = $stream->getHeader(':status');
		});
		$client->attachEventHandler('onData', function ($s, $stream) use (&$body) {
			$body .= $stream->getContents();
		});
		$client->attachEventHandler('onClose', function () use (&$clientClosed) {
			$clientClosed++;
		});
		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/upload']);
		$id = $request->getStreamId();
		$request->write('part one');                           // the upload goes on: no END_STREAM from the client
		$server->receive($client->send());
		self::assertFalse($serverStream->isRemoteClosed());
		self::assertTrue($serverStream->isLocalClosed());
		self::assertFalse($serverStream->hasEndStreamSent(), 'Nothing left the session yet.');

		$wire = $server->send();
		$frames = array_values(array_filter($this->frames($wire), fn ($frame) => $frame['streamId'] === $id));
		self::assertSame(TNgHttp2::FRAME_HEADERS, $frames[0]['type']);
		$last = array_pop($frames);
		self::assertSame(TNgHttp2::FRAME_RST_STREAM, $last['type'], 'The reset follows the response.');
		self::assertSame(pack('N', TNgHttp2::NO_ERROR), $last['payload'], 'RFC 9113 §8.1: NO_ERROR asks the client to stop.');
		$data = array_values(array_filter($frames, fn ($frame) => $frame['type'] === TNgHttp2::FRAME_DATA));
		self::assertSame('too large', implode('', array_column($data, 'payload')), 'The queued body was sent in full.');
		self::assertSame(TNgHttp2::FLAG_END_STREAM, end($data)['flags'] & TNgHttp2::FLAG_END_STREAM, 'The response ended before the reset.');
		self::assertTrue($serverStream->hasEndStreamSent());
		self::assertSame(1, $serverClosed, 'nghttp2 closed the stream once the reset was sent.');
		self::assertNull($server->getStream($id), 'The session does not wait for the client to end it.');
		self::assertTrue($serverStream->isRemoteClosed(), 'A closed stream receives nothing more.');

		$client->receive($wire);
		self::assertSame('413', $status);
		self::assertSame('too large', $body);
		self::assertSame(1, $clientClosed);
		self::assertFalse($request->isWritable(), 'The client stops sending.');

		// DATA the client had in flight when the reset reached it: the session takes it and carries on.
		$server->receive($this->rawFrame(TNgHttp2::FRAME_DATA, 0, $id, 'in flight'));
		$next = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/next']);
		$next->markLocalClosed();
		$this->pump($server, $client);
		self::assertSame(2, $serverClosed, 'A later request on the connection completes.');
		$server->close();
		$client->close();
	}

	public function testResetAfterEndSendsNoResetWhenThePeerHasFinished()
	{
		[$server, $client] = $this->newPair();
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream) {
			$serverStream = $stream;
			$server->respond($stream, [':status' => '200']);
			$stream->write('ok');
			$stream->setResetAfterEnd(true);
			$stream->markLocalClosed();
		});
		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$request->markLocalClosed();                           // a complete request
		$server->receive($client->send());
		self::assertTrue($serverStream->isRemoteClosed());
		$wire = $server->send();
		self::assertNotContains(TNgHttp2::FRAME_RST_STREAM, $this->frameTypes($wire), 'Both sides ended: the stream closes without a reset.');
		self::assertTrue($serverStream->hasEndStreamSent());
		self::assertTrue($serverStream->getResetAfterEnd());
		self::assertNull($server->getStream($request->getStreamId()));
		$server->close();
		$client->close();
	}

	public function testResetAfterEndWaitsForABodyLargerThanTheWindow()
	{
		[$server, $client] = $this->newPair();
		$payload = str_repeat('0123456789', 20000);            // 200,000 bytes: three windows
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, $payload) {
			$server->respond($stream, [':status' => '200']);
			$stream->write($payload);
			$stream->setResetAfterEnd(true);
			$stream->markLocalClosed();
		});
		$body = '';
		$closed = 0;
		$client->attachEventHandler('onData', function ($s, $stream) use (&$body) {
			$body .= $stream->getContents();
		});
		$client->attachEventHandler('onClose', function () use (&$closed) {
			$closed++;
		});
		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/upload']);
		$request->write('part one');
		$server->receive($client->send());
		$first = $server->send();
		self::assertNotContains(TNgHttp2::FRAME_RST_STREAM, $this->frameTypes($first), 'The window holds the body back, and the reset with it.');
		$client->receive($first);
		self::assertSame(0, $closed);
		$this->pump($server, $client, 16);
		self::assertSame($payload, $body, 'The client received every byte before the reset.');
		self::assertSame(1, $closed);
		$server->close();
		$client->close();
	}

	public function testResetAfterEndFollowsTheTrailers()
	{
		[$server, $client] = $this->newPair();
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '200']);
			$stream->write('body');
			$stream->setResetAfterEnd(true);
			$stream->sendTrailers(['grpc-status' => '0']);
		});
		$trailer = null;
		$client->attachEventHandler('onTrailers', function ($s, $stream) use (&$trailer) {
			$trailer = $stream->getTrailer('grpc-status');
		});
		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/rpc']);
		$id = $request->getStreamId();
		$request->write('part one');
		$server->receive($client->send());
		$wire = $server->send();
		$frames = array_values(array_filter($this->frames($wire), fn ($frame) => $frame['streamId'] === $id));
		self::assertSame(
			[TNgHttp2::FRAME_HEADERS, TNgHttp2::FRAME_DATA, TNgHttp2::FRAME_HEADERS, TNgHttp2::FRAME_RST_STREAM],
			array_column($frames, 'type'),
			'The trailers carry END_STREAM and the reset follows them.'
		);
		self::assertSame(pack('N', TNgHttp2::NO_ERROR), $frames[3]['payload']);
		$client->receive($wire);
		self::assertSame('0', $trailer);
		self::assertFalse($request->isWritable());
		$server->close();
		$client->close();
	}

	public function testResetAfterEndSetOnceTheEndWasSentResetsAtOnce()
	{
		[$server, $client] = $this->newPair();
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream) {
			$serverStream = $stream;
			$server->respond($stream, [':status' => '200']);
			$stream->markLocalClosed();
		});
		$closed = 0;
		$client->attachEventHandler('onClose', function () use (&$closed) {
			$closed++;
		});
		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/upload']);
		$id = $request->getStreamId();
		$this->pump($server, $client, 2);
		self::assertTrue($serverStream->hasEndStreamSent());
		self::assertFalse($serverStream->isRemoteClosed());
		self::assertSame($serverStream, $server->getStream($id), 'An ended response leaves the stream open while the client sends.');
		self::assertSame(0, $closed);

		$serverStream->setResetAfterEnd(true);
		$wire = $server->send();
		$frames = $this->frames($wire);
		self::assertCount(1, $frames);
		self::assertSame(TNgHttp2::FRAME_RST_STREAM, $frames[0]['type']);
		self::assertSame($id, $frames[0]['streamId']);
		self::assertSame(pack('N', TNgHttp2::NO_ERROR), $frames[0]['payload']);
		self::assertNull($server->getStream($id));
		$client->receive($wire);
		self::assertSame(1, $closed);
		$serverStream->setResetAfterEnd(true);                 // the stream closed: nothing more is submitted
		self::assertSame('', $server->send());
		$server->close();
		$client->close();
	}

	public function testResetAfterEndReturnsUnreadBytesToTheConnectionWindow()
	{
		$options = new TH2Options();
		$options->setConsumeOnRead(true);
		$server = new TH2Session(true, $options);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$serverStream) {
			$serverStream = $stream;
		});
		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/upload']);
		$request->write(str_repeat('x', 60000));
		$this->pump($server, $client, 4);
		self::assertSame(60000, $serverStream->getIncomingLength(), 'The upload sits unread.');
		self::assertSame(65535 - 60000, $client->getRemoteWindowSize());

		$server->respond($serverStream, [':status' => '200']);
		$serverStream->setResetAfterEnd(true);
		$serverStream->markLocalClosed();
		$this->pump($server, $client, 4);
		self::assertNull($server->getStream($request->getStreamId()));
		self::assertSame(65535, $client->getRemoteWindowSize(), 'The unread bytes of the reset stream reopened the connection window.');
		$server->close();
		$client->close();
	}

	public function testEndStreamSentIsTrackedOnAClientStream()
	{
		[$server, $client] = $this->newPair();
		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$request->write('body');
		$client->send();
		self::assertFalse($request->hasEndStreamSent(), 'DATA without END_STREAM does not end the side.');
		$request->markLocalClosed();
		self::assertFalse($request->hasEndStreamSent(), 'Local-closed, and the frame is not out yet.');
		$client->send();
		self::assertTrue($request->hasEndStreamSent());
		$server->close();
		$client->close();
	}

	public function testRespondWithEndStreamEndsOnTheHeadersFrameAndNeedsNoWindow()
	{
		foreach ([true, false] as $endStream) {
			$server = new TH2Session(true);
			$client = new TH2Session(false);
			$server->submitSettings([]);
			$client->submitSettings([TNgHttp2::SETTINGS_INITIAL_WINDOW_SIZE => 0]);   // the server may send no DATA on a stream
			$this->pump($server, $client, 2);
			$serverStream = null;
			$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream, $endStream) {
				$serverStream = $stream;
				$stream->setResetAfterEnd(true);
				$server->respond($stream, [':status' => '403'], $endStream);
				if (!$endStream) {
					$stream->markLocalClosed();                // END_STREAM on a DATA frame, as before 1.5.0
				}
			});
			$closed = 0;
			$client->attachEventHandler('onClose', function () use (&$closed) {
				$closed++;
			});
			$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/upload']);
			$id = $request->getStreamId();
			$request->write('part one');
			$server->receive($client->send());
			self::assertTrue($serverStream->isLocalClosed());
			$wire = $server->send();
			$frames = array_values(array_filter($this->frames($wire), fn ($frame) => $frame['streamId'] === $id));
			$client->receive($wire);
			self::assertSame('403', $request->getHeader(':status'));
			if ($endStream) {
				self::assertSame([TNgHttp2::FRAME_HEADERS, TNgHttp2::FRAME_RST_STREAM], array_column($frames, 'type'), 'No DATA frame: the HEADERS frame ends the response.');
				self::assertSame(TNgHttp2::FLAG_END_STREAM, $frames[0]['flags'] & TNgHttp2::FLAG_END_STREAM);
				self::assertSame(pack('N', TNgHttp2::NO_ERROR), $frames[1]['payload']);
				self::assertTrue($serverStream->hasEndStreamSent());
				self::assertNull($server->getStream($id));
				self::assertSame(1, $closed, 'The client saw the response end with a closed window.');
			} else {
				self::assertSame([TNgHttp2::FRAME_HEADERS], array_column($frames, 'type'), 'nghttp2 holds even an empty DATA frame back while the window is zero.');
				self::assertSame(0, $frames[0]['flags'] & TNgHttp2::FLAG_END_STREAM);
				self::assertFalse($serverStream->hasEndStreamSent());
				self::assertSame($serverStream, $server->getStream($id), 'The stream waits for the client to open its window.');
				self::assertSame(0, $closed);
			}
			try {
				$serverStream->write('more');
				self::fail('A write after the response ended was accepted.');
			} catch (\RuntimeException $e) {
				// expected: the local side is closed
			}
			$server->close();
			$client->close();
		}
	}

	public function testRespondWithEndStreamSendsTheQueuedBytesFirst()
	{
		[$server, $client] = $this->newPair();
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$stream->write('queued');
			$server->respond($stream, [':status' => '200'], true);
		});
		$body = '';
		$closed = 0;
		$client->attachEventHandler('onData', function ($s, $stream) use (&$body) {
			$body .= $stream->getContents();
		});
		$client->attachEventHandler('onClose', function () use (&$closed) {
			$closed++;
		});
		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/'], true);
		$server->receive($client->send());
		$wire = $server->send();
		$frames = array_values(array_filter($this->frames($wire), fn ($frame) => $frame['streamId'] === $request->getStreamId()));
		self::assertSame(TNgHttp2::FRAME_HEADERS, $frames[0]['type']);
		self::assertSame(0, $frames[0]['flags'] & TNgHttp2::FLAG_END_STREAM, 'Bytes are queued: END_STREAM follows them.');
		self::assertSame(TNgHttp2::FLAG_END_STREAM, end($frames)['flags'] & TNgHttp2::FLAG_END_STREAM);
		$client->receive($wire);
		self::assertSame('queued', $body);
		self::assertSame(1, $closed);
		$server->close();
		$client->close();
	}

	public function testRespondAfterTheLocalSideClosedEndsOnTheHeadersFrameAndTrailersStillFollow()
	{
		[$server, $client] = $this->newPair();
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			if ($stream->getHeader(':path') === '/trailers') {
				$stream->sendTrailers(['grpc-status' => '0']);  // closes the local side; the trailers end the stream
			} else {
				$stream->markLocalClosed();
			}
			$server->respond($stream, [':status' => '200']);     // no $endStream: the stream has ended already
		});
		$trailer = null;
		$closed = 0;
		$client->attachEventHandler('onTrailers', function ($s, $stream) use (&$trailer) {
			$trailer = $stream->getTrailer('grpc-status');
		});
		$client->attachEventHandler('onClose', function () use (&$closed) {
			$closed++;
		});
		$plain = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/'], true);
		$server->receive($client->send());
		$wire = $server->send();
		$frames = array_values(array_filter($this->frames($wire), fn ($frame) => $frame['streamId'] === $plain->getStreamId()));
		self::assertSame([TNgHttp2::FRAME_HEADERS], array_column($frames, 'type'));
		self::assertSame(TNgHttp2::FLAG_END_STREAM, $frames[0]['flags'] & TNgHttp2::FLAG_END_STREAM);
		$client->receive($wire);
		self::assertSame(1, $closed);

		$withTrailers = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/trailers'], true);
		$server->receive($client->send());
		$wire = $server->send();
		$frames = array_values(array_filter($this->frames($wire), fn ($frame) => $frame['streamId'] === $withTrailers->getStreamId()));
		self::assertSame(0, $frames[0]['flags'] & TNgHttp2::FLAG_END_STREAM, 'The trailers carry END_STREAM, not the response headers.');
		self::assertSame(TNgHttp2::FRAME_HEADERS, end($frames)['type']);
		self::assertSame(TNgHttp2::FLAG_END_STREAM, end($frames)['flags'] & TNgHttp2::FLAG_END_STREAM);
		$client->receive($wire);
		self::assertSame('0', $trailer);
		self::assertSame(2, $closed);
		$server->close();
		$client->close();
	}

	public function testAnInformationalResponseNeverEndsTheStream()
	{
		[$server, $client] = $this->newPair();
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream) {
			$serverStream = $stream;
			$server->respond($stream, [':status' => '103', 'link' => '</style.css>; rel=preload'], true);
		});
		$sequence = [];
		$client->attachEventHandler('onInformationalResponse', function ($s, $stream) use (&$sequence) {
			$sequence[] = 'info:' . ($stream->getInformationalHeaders()[':status'] ?? '');
		});
		$client->attachEventHandler('onResponse', function ($s, $stream) use (&$sequence) {
			$sequence[] = 'final:' . $stream->getHeader(':status');
		});
		$client->attachEventHandler('onClose', function () use (&$sequence) {
			$sequence[] = 'close';
		});
		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/'], true);
		$this->pump($server, $client, 2);
		self::assertSame(['info:103'], $sequence);
		self::assertFalse($serverStream->isLocalClosed(), 'A 1xx response is not the end of this side.');
		self::assertNotNull($server->getStream($request->getStreamId()));

		$server->respond($serverStream, [':status' => '200'], true);
		$this->pump($server, $client, 2);
		self::assertSame(['info:103', 'final:200', 'close'], $sequence);
		$server->close();
		$client->close();
	}

	public function testRequestWithEndStreamEndsOnTheHeadersFrameAndNeedsNoWindow()
	{
		foreach ([true, false] as $endStream) {
			$server = new TH2Session(true);
			$client = new TH2Session(false);
			$server->submitSettings([TNgHttp2::SETTINGS_INITIAL_WINDOW_SIZE => 0]);   // the client may send no DATA on a stream
			$client->submitSettings([]);
			$this->pump($server, $client, 2);
			$serverStream = null;
			$server->attachEventHandler('onRequest', function ($s, $stream) use (&$serverStream) {
				$serverStream = $stream;
			});
			$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/'], $endStream);
			if (!$endStream) {
				$request->markLocalClosed();                   // END_STREAM on a DATA frame, as before 1.5.0
			}
			self::assertTrue($request->isLocalClosed());
			self::assertTrue($request->hasHeadersSubmitted());
			self::assertSame($request, $client->getStream($request->getStreamId()));
			$wire = $client->send();
			$frames = $this->frames($wire);
			self::assertSame([TNgHttp2::FRAME_HEADERS], array_column($frames, 'type'));
			$server->receive($wire);
			if ($endStream) {
				self::assertSame(TNgHttp2::FLAG_END_STREAM, $frames[0]['flags'] & TNgHttp2::FLAG_END_STREAM);
				self::assertTrue($request->hasEndStreamSent());
				self::assertTrue($serverStream->isRemoteClosed(), 'The server has the whole request with a closed window.');
				self::assertTrue($serverStream->eof());
			} else {
				self::assertSame(0, $frames[0]['flags'] & TNgHttp2::FLAG_END_STREAM);
				self::assertFalse($request->hasEndStreamSent());
				self::assertFalse($serverStream->isRemoteClosed(), 'nghttp2 holds the empty DATA frame back while the window is zero.');
			}
			try {
				$request->write('body');
				self::fail('A write after the request ended was accepted.');
			} catch (\RuntimeException $e) {
				// expected: the local side is closed
			}
			$server->close();
			$client->close();
		}
	}

	public function testDataForAFinishedResetAfterEndStreamIsDiscardedInEveryFlowControlMode()
	{
		foreach ([null, 'setNoAutoWindowUpdate', 'setConsumeOnRead'] as $setter) {
			$options = new TH2Options();
			if ($setter !== null) {
				$options->$setter(true);
			}
			$server = new TH2Session(true, $options);
			$client = new TH2Session(false);
			$server->submitSettings([]);
			$client->submitSettings([TNgHttp2::SETTINGS_INITIAL_WINDOW_SIZE => 0]);   // the response body waits for window
			$this->pump($server, $client, 2);
			$serverStream = null;
			$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream) {
				$serverStream = $stream;
				$stream->setResetAfterEnd(true);
				$server->respond($stream, [':status' => '200']);
			});
			$chunks = 0;
			$server->attachEventHandler('onData', function () use (&$chunks) {
				$chunks++;
			});
			$body = '';
			$closed = 0;
			$client->attachEventHandler('onData', function ($s, $stream) use (&$body) {
				$body .= $stream->getContents();
			});
			$client->attachEventHandler('onClose', function () use (&$closed) {
				$closed++;
			});
			$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/upload']);
			$id = $request->getStreamId();
			$request->write('0123456789');
			$this->pump($server, $client, 2);
			self::assertSame(10, $serverStream->getIncomingLength(), "$setter: this side still writes, so the upload is kept.");
			self::assertSame(1, $chunks);

			$serverStream->write('bye');
			$serverStream->markLocalClosed();                  // finished, and the body is stuck behind the zero window
			$request->write(str_repeat('x', 50000));
			$this->pump($server, $client, 4);
			self::assertFalse($serverStream->hasEndStreamSent(), "$setter: the END_STREAM frame waits for window.");
			self::assertSame(10, $serverStream->getIncomingLength(), "$setter: nothing more is buffered.");
			self::assertSame(1, $chunks, "$setter: no onData for discarded bytes.");
			if ($setter === null) {
				// nghttp2 counts the bytes itself and reopens both windows in steps of half a window.
				self::assertGreaterThan(65535 - 10 - 50000, $client->getRemoteWindowSize());
			} else {
				// nghttp2 sends the connection WINDOW_UPDATE once half a window is consumed, so less than that is outstanding.
				self::assertGreaterThan(65535 - 10 - 32768, $client->getRemoteWindowSize(), "$setter: the discarded bytes went back to the connection window.");
				self::assertSame(65535 - 10 - 50000, $client->getStreamRemoteWindowSize($id), "$setter: the stream window holds the peer.");
			}

			$client->submitWindowUpdate($id, 1000);            // the client opens its window: the response completes
			$this->pump($server, $client, 4);
			self::assertSame('bye', $body);
			self::assertSame(1, $closed, "$setter: the reset followed the END_STREAM frame.");
			self::assertNull($server->getStream($id));
			$server->close();
			$client->close();
		}
	}

	public function testPumpEndsAPingFloodFromAPeerThatNeverReads()
	{
		// A peer that sends PINGs and never reads: the pump holds at most about 64 KiB of ACKs, the
		// rest wait in nghttp2's queue, and nghttp2's flood guard ends the session.  The pump used to
		// drain every ACK into its own buffer, which grew with the input until memory ran out.
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		$transport = new TAsyncStream($serverSocket);
		$server = new class (true) extends TH2Session {
			public function unsentLength(): int
			{
				return strlen($this->getUnsentOutputDirect());
			}
		};
		$server->submitSettings([]);
		$pump = TAsync::run(function () use ($server, $transport) {
			try {
				$server->pump($transport, new TCancellationToken(20.0));
				return 'returned';
			} catch (\Throwable $e) {
				return $e;
			} finally {
				$transport->close();                           // the attacker's next write fails
			}
		});
		$attacker = new TAsyncStream($clientSocket);
		$flood = str_repeat($this->rawFrame(TNgHttp2::FRAME_PING, 0, 0, 'abcdefgh'), 1000);
		$sent = 0;
		try {
			$attacker->write($this->rawClientPreface());
			for ($i = 0; $i < 30 && !$pump->isComplete(); $i++) {   // up to 30,000 PINGs, 510 KB
				$sent += $attacker->write($flood);
			}
		} catch (\Exception $e) {
			// the server closed the connection
		}
		$result = $pump->await();
		self::assertInstanceOf(THttp2Exception::class, $result, 'The pump ended with nghttp2\'s flood error.');
		self::assertStringContainsString('Flooding', $result->getMessage());
		self::assertLessThan(30 * strlen($flood), $sent, 'The flood was stopped before the attacker finished.');
		self::assertLessThanOrEqual(65536 + 16384, $server->unsentLength(), 'The held output stayed bounded.');
		$server->close();
		$attacker->close();
	}

	public function testPumpLeavesStreamDataQueuedWhileThePeerDoesNotRead()
	{
		// A peer that grants the largest window and never reads: the pump holds about 64 KiB and the
		// rest of the body stays in the stream's queue, where writeAsync() sees it.
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		$transport = new TAsyncStream($serverSocket);
		$server = new class (true) extends TH2Session {
			public function unsentLength(): int
			{
				return strlen($this->getUnsentOutputDirect());
			}
		};
		$server->submitSettings([]);
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, &$serverStream) {
			$serverStream = $stream;
			$server->respond($stream, [':status' => '200']);
			$stream->write(str_repeat('R', 4 * 1048576));
		});
		$token = new TCancellationToken();
		$pump = TAsync::run(fn () => $server->pump($transport, $token));
		$clientSocket->write($this->rawClientPreface()
			. $this->rawFrame(TNgHttp2::FRAME_SETTINGS, 0, 0, pack('nN', TNgHttp2::SETTINGS_INITIAL_WINDOW_SIZE, 0x7FFFFFFF))
			. $this->rawFrame(TNgHttp2::FRAME_WINDOW_UPDATE, 0, 0, pack('N', 0x7FFFFFFF - 65535))
			. $this->rawRequests([1]));
		TAsync::sleep(0.2);
		self::assertNotNull($serverStream);
		self::assertGreaterThan(3 * 1048576, $serverStream->getOutgoingLength(), 'The body waits in the stream.');
		self::assertTrue($server->getStreamRemoteWindowSize(1) > 3 * 1048576, 'The peer window was not the limit.');
		$token->cancel();
		try {
			$pump->await();
		} catch (TCancelledException $e) {
		}
		self::assertLessThanOrEqual(65536 + 16384, $server->unsentLength(), 'The held output stayed bounded.');
		$server->close();
		$transport->close();
		$clientSocket->close();
	}

	public function testPumpMovesALargeBodyToAPeerThatReads()
	{
		// The held limit paces the output: a body far larger than it still arrives in full and in order.
		$this->requirePump();
		[$serverSocket, $clientSocket] = TSocketStream::pair();
		$serverTransport = new TAsyncStream($serverSocket);
		$clientTransport = new TAsyncStream($clientSocket);
		$server = new TH2Session(true);
		$client = new TH2Session(false);
		$server->submitSettings([TNgHttp2::SETTINGS_INITIAL_WINDOW_SIZE => 1048576]);
		$client->submitSettings([TNgHttp2::SETTINGS_INITIAL_WINDOW_SIZE => 1048576]);
		$body = str_repeat('0123456789abcdef', 65536);         // 1 MiB
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server, $body) {
			$server->respond($stream, [':status' => '200']);
			$stream->write($body);
			$stream->markLocalClosed();
		});
		$received = '';
		$client->attachEventHandler('onData', function ($s, $stream) use (&$received) {
			$received .= $stream->getContents();
		});
		$client->attachEventHandler('onClose', function () use ($client) {
			$client->goaway();
		});
		$token = new TCancellationToken(10.0);
		$serverPump = TAsync::run(fn () => $server->pump($serverTransport, $token));
		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/'], true);
		$clientPump = TAsync::run(fn () => $client->pump($clientTransport, $token));
		while (!$request->eof() && !$token->isCancelled()) {
			TAsync::sleep(0.01);
		}
		self::assertSame(strlen($body), strlen($received));
		self::assertSame($body, $received, 'Every byte arrived once, in order.');
		$token->cancel();
		foreach ([$serverPump, $clientPump] as $pump) {
			try {
				$pump->await();
			} catch (TCancelledException $e) {
			}
		}
		$server->close();
		$client->close();
		$serverTransport->close();
		$clientTransport->close();
	}

	public function testIncomingBufferLimitResetsTheStreamThatPassesIt()
	{
		$options = new TH2Options();
		$options->setMaxIncomingBufferSize(100000);
		$server = new TH2Session(true, $options);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		self::assertSame(100000, $server->getMaxIncomingBufferSize());
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$serverStream) {
			$serverStream = $stream;                           // the body is never read
		});
		$invalid = [];
		$server->attachEventHandler('onInvalidFrame', function ($s, $info) use (&$invalid) {
			$invalid[] = $info;
		});
		$clientClosed = false;
		$client->attachEventHandler('onClose', function () use (&$clientClosed) {
			$clientClosed = true;
		});
		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/upload']);
		$request->write(str_repeat('u', 300000));
		$request->markLocalClosed();
		$wire = '';
		for ($i = 0; $i < 12; $i++) {
			$server->receive($client->send());
			$out = $server->send();
			$wire .= $out;
			$client->receive($out);
		}
		self::assertNotNull($serverStream);
		self::assertLessThanOrEqual(100000, $serverStream->getIncomingLength(), 'The buffer stopped at the limit.');
		self::assertCount(1, $invalid, 'onInvalidFrame was raised once.');
		self::assertSame(['type' => TNgHttp2::FRAME_DATA, 'streamId' => 1, 'flags' => 0, 'error' => TNgHttp2::ERR_FLOW_CONTROL], $invalid[0]);
		$resets = array_values(array_filter($this->frames($wire), fn ($frame) => $frame['type'] === TNgHttp2::FRAME_RST_STREAM));
		self::assertCount(1, $resets, 'One RST_STREAM.');
		self::assertSame(pack('N', TNgHttp2::ENHANCE_YOUR_CALM), $resets[0]['payload']);
		self::assertTrue($clientClosed, 'The client saw the reset.');
		self::assertNull($server->getStream(1), 'The server forgot the stream.');
		$buffered = $serverStream->getIncomingLength();
		self::assertGreaterThan(0, $buffered);
		self::assertSame($buffered, strlen($serverStream->getContents()), 'The bytes received before the limit stay readable.');

		// The session serves the next request.
		$second = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/'], true);
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '204'], true);
		});
		$this->pump($server, $client);
		self::assertSame('204', $second->getHeader(':status'));
		$server->close();
		$client->close();
	}

	public function testIncomingBufferLimitDefaultsAndTurnsOff()
	{
		self::assertSame(16777216, TH2Session::DEFAULT_MAX_INCOMING_BUFFER_SIZE);
		$server = new TH2Session(true);
		self::assertSame(TH2Session::DEFAULT_MAX_INCOMING_BUFFER_SIZE, $server->getMaxIncomingBufferSize());
		$server->close();

		$options = new TH2Options();
		$options->setMaxIncomingBufferSize(0);
		$server = new TH2Session(true, $options);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		self::assertSame(0, $server->getMaxIncomingBufferSize());
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$serverStream) {
			$serverStream = $stream;
		});
		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		$request->write(str_repeat('u', 300000));
		$request->markLocalClosed();
		$this->pump($server, $client, 12);
		self::assertSame(300000, $serverStream->getIncomingLength(), 'With no limit the whole body is buffered.');
		self::assertTrue($serverStream->isRemoteClosed());
		$server->close();
		$client->close();
	}

	public function testIncomingBufferLimitCountsEveryStream()
	{
		$options = new TH2Options();
		$options->setMaxIncomingBufferSize(50000);
		$server = new TH2Session(true, $options);
		$client = new TH2Session(false);
		$server->submitSettings([]);
		$client->submitSettings([]);
		$streams = [];
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$streams) {
			$streams[$stream->getStreamId()] = $stream;
		});
		$first = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/1']);
		$first->write(str_repeat('a', 40000));
		$this->pump($server, $client);
		$second = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/2']);
		$second->write(str_repeat('b', 20000));
		$this->pump($server, $client);
		self::assertSame(40000, $streams[1]->getIncomingLength(), 'The first stream is under the limit.');
		self::assertNull($server->getStream(3), 'The stream that passed the limit was reset.');
		self::assertNotNull($server->getStream(1));
		$streams[1]->getContents();                             // reading frees room
		$third = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/3']);
		$third->write(str_repeat('c', 20000));
		$this->pump($server, $client);
		self::assertSame(20000, $streams[5]->getIncomingLength());
		$server->close();
		$client->close();
	}

	public function testInformationalResponsesStayApartFromTheFinalResponse()
	{
		[$server, $client] = $this->newPair();
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '103', 'link' => '</a.css>; rel=preload', 'set-cookie' => 'from103=1']);
			$server->respond($stream, [':status' => '103', 'x-early' => 'second']);
			$server->respond($stream, [':status' => '200', 'content-type' => 'text/plain'], true);
		});
		$seen = [];
		$client->attachEventHandler('onInformationalResponse', function ($s, $stream) use (&$seen) {
			$seen[] = ['info', $stream->getInformationalHeaders(), $stream->getHeader(':status')];
		});
		$client->attachEventHandler('onResponse', function ($s, $stream) use (&$seen) {
			$seen[] = ['final', $stream->getHeaders(), $stream->getInformationalHeaders()];
		});
		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/'], true);
		$this->pump($server, $client);
		self::assertSame([
			['info', [':status' => '103', 'link' => '</a.css>; rel=preload', 'set-cookie' => 'from103=1'], null],
			['info', [':status' => '103', 'x-early' => 'second'], null],
			['final', [':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/', ':status' => '200', 'content-type' => 'text/plain'], [':status' => '103', 'x-early' => 'second']],
		], $seen, 'Each 1xx is reported alone, and no 1xx field reaches the final response.');
		self::assertNull($request->getHeader('set-cookie'));
		$server->close();
		$client->close();
	}

	public function testManyInformationalResponsesDoNotAccumulate()
	{
		[$server, $client] = $this->newPair();
		$serverStream = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$serverStream) {
			$serverStream = $stream;
		});
		$informational = 0;
		$client->attachEventHandler('onInformationalResponse', function () use (&$informational) {
			$informational++;
		});
		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/'], true);
		$this->pump($server, $client, 2);
		for ($block = 0; $block < 50; $block++) {
			$fields = [':status' => '103'];
			for ($f = 0; $f < 100; $f++) {
				$fields["x-b$block-f$f"] = str_repeat('v', 20);
			}
			$server->respond($serverStream, $fields);
			$this->pump($server, $client, 1);
		}
		self::assertSame(50, $informational);
		self::assertCount(101, $request->getInformationalHeaders(), 'Only the latest 1xx block is kept.');
		self::assertArrayHasKey('x-b49-f0', $request->getInformationalHeaders());
		self::assertCount(4, $request->getHeaders(), 'The header section holds the request alone.');
		$server->close();
		$client->close();
	}

	public function testRequestTrailersNeverReplaceRequestHeaders()
	{
		[$server, $client] = $this->newPair();
		$seen = [];
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$seen) {
			$seen['request'] = [$stream->getHeader('authorization'), $stream->getHeader('content-type'), $stream->getHeader('x-user')];
		});
		$server->attachEventHandler('onTrailers', function ($s, $stream) use (&$seen) {
			$seen['afterTrailers'] = [$stream->getHeader('authorization'), $stream->getHeader('content-type'), $stream->getHeader('x-user')];
			$seen['trailers'] = $stream->getTrailers();
		});
		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/', 'authorization' => 'Bearer good', 'content-type' => 'text/plain', 'x-user' => 'alice']);
		$request->write('body');
		$request->sendTrailers(['authorization' => 'Bearer evil', 'content-type' => 'application/x-evil', 'x-user' => 'mallory', 'x-checksum' => 'abc']);
		$this->pump($server, $client);
		self::assertSame(['Bearer good', 'text/plain', 'alice'], $seen['request']);
		self::assertSame($seen['request'], $seen['afterTrailers'], 'The trailers replaced no request header.');
		self::assertSame(['authorization' => 'Bearer evil', 'content-type' => 'application/x-evil', 'x-user' => 'mallory', 'x-checksum' => 'abc'], $seen['trailers']);
		$server->close();
		$client->close();
	}

	public function testResponseTrailersStayApartOnTheClient()
	{
		[$server, $client] = $this->newPair();
		$server->attachEventHandler('onRequest', function ($s, $stream) use ($server) {
			$server->respond($stream, [':status' => '200', 'content-type' => 'application/grpc']);
			$stream->write('payload');
			$stream->sendTrailers(['grpc-status' => '0', 'content-type' => 'text/evil']);
		});
		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/rpc'], true);
		$this->pump($server, $client);
		self::assertSame('application/grpc', $request->getHeader('content-type'));
		self::assertNull($request->getHeader('grpc-status'));
		self::assertSame(['grpc-status' => '0', 'content-type' => 'text/evil'], $request->getTrailers());
		self::assertSame('payload', $request->getContents());
		$server->close();
		$client->close();
	}

	public function testRepeatedSetCookieKeepsEachValue()
	{
		// Only a raw nghttp2 server can send a repeated field.
		$client = new TH2Session(false);
		$client->submitSettings([]);
		$request = $client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/'], true);
		$ffi = TNgHttp2::ffi();
		$cbs = $ffi->new('nghttp2_session_callbacks*');
		$ffi->nghttp2_session_callbacks_new(\FFI::addr($cbs));
		$raw = $ffi->new('nghttp2_session*');
		$ffi->nghttp2_session_server_new(\FFI::addr($raw), $cbs, null);
		$ffi->nghttp2_submit_settings($raw, 0, null, 0);
		$this->rawFeed($ffi, $raw, $client->send());
		$keep = [];
		$pairs = [[':status', '200'], ['set-cookie', 'a=1; Expires=Wed, 21 Oct 2026 07:28:00 GMT'], ['set-cookie', 'b=2; Path=/'], ['x-tag', 'one'], ['x-tag', 'two'], ['cookie', 'c=3'], ['cookie', 'd=4']];
		self::assertSame(0, $ffi->nghttp2_submit_response2($raw, 1, $this->rawNv($ffi, $pairs, $keep), count($pairs), null));
		$client->receive($this->rawDrain($ffi, $raw));
		$ffi->nghttp2_session_del($raw);
		$ffi->nghttp2_session_callbacks_del($cbs);

		self::assertSame(['a=1; Expires=Wed, 21 Oct 2026 07:28:00 GMT', 'b=2; Path=/'], $request->getHeaderValues('set-cookie'));
		self::assertSame('a=1; Expires=Wed, 21 Oct 2026 07:28:00 GMT, b=2; Path=/', $request->getHeader('set-cookie'), 'getHeader() keeps the joined form.');
		self::assertSame(['one', 'two'], $request->getHeaderValues('x-tag'));
		self::assertSame(['c=3', 'd=4'], $request->getHeaderValues('cookie'));
		self::assertSame('c=3; d=4', $request->getHeader('cookie'));
		self::assertSame(['200'], $request->getHeaderValues(':status'));
		self::assertSame(['GET'], $request->getHeaderValues(':method'), 'A request field is one value.');
		$client->close();
	}

	public function testRepeatedRequestFieldsKeepEachValueOnTheServer()
	{
		$server = new TH2Session(true);
		$server->submitSettings([]);
		$values = null;
		$server->attachEventHandler('onRequest', function ($s, $stream) use (&$values) {
			$values = [$stream->getHeaderValues('x-tag'), $stream->getHeaderValues('accept')];
		});
		$ffi = TNgHttp2::ffi();
		$cbs = $ffi->new('nghttp2_session_callbacks*');
		$ffi->nghttp2_session_callbacks_new(\FFI::addr($cbs));
		$raw = $ffi->new('nghttp2_session*');
		$ffi->nghttp2_session_client_new(\FFI::addr($raw), $cbs, null);
		$ffi->nghttp2_submit_settings($raw, 0, null, 0);
		$keep = [];
		$pairs = [[':method', 'GET'], [':scheme', 'http'], [':authority', 'h'], [':path', '/'], ['x-tag', 'one'], ['x-tag', 'two, three'], ['accept', '*/*']];
		self::assertSame(1, $ffi->nghttp2_submit_request2($raw, null, $this->rawNv($ffi, $pairs, $keep), count($pairs), null, null));
		$server->receive($this->rawDrain($ffi, $raw));
		$ffi->nghttp2_session_del($raw);
		$ffi->nghttp2_session_callbacks_del($cbs);
		self::assertSame([['one', 'two, three'], ['*/*']], $values, 'A value that holds ", " stays one value.');
		$server->close();
	}

	/**
	 * @return array<string, array{array<string, string>, string}>
	 */
	public static function forbiddenOutgoingFields(): array
	{
		return [
			'connection' => [['connection' => 'keep-alive'], 'connection-specific'],
			'keep-alive' => [['keep-alive' => 'timeout=5'], 'connection-specific'],
			'proxy-connection' => [['proxy-connection' => 'close'], 'connection-specific'],
			'transfer-encoding' => [['transfer-encoding' => 'chunked'], 'connection-specific'],
			'upgrade' => [['upgrade' => 'websocket'], 'connection-specific'],
			'te other than trailers' => [['te' => 'gzip'], 'connection-specific'],
			'undefined pseudo-header' => [[':evil' => 'x'], 'not defined'],
			'leading space' => [['x-pad' => ' value'], 'space or tab'],
			'trailing tab' => [['x-pad' => "value\t"], 'space or tab'],
			'only a space' => [['x-pad' => ' '], 'space or tab'],
		];
	}

	/**
	 * @dataProvider forbiddenOutgoingFields
	 * @param array<string, string> $field The forbidden field.
	 * @param string $reason Part of the expected message.
	 */
	public function testRequestRejectsAFieldHttp2Forbids(array $field, string $reason)
	{
		$client = new TH2Session(false);
		$client->submitSettings([]);
		try {
			$client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/'] + $field);
			self::fail('The field was accepted.');
		} catch (THttp2Exception $e) {
			self::assertStringContainsString($reason, $e->getMessage());
		}
		self::assertSame([TNgHttp2::FRAME_SETTINGS], $this->frameTypes(substr($client->send(), 24)), 'No request was submitted (after the 24-byte preface).');
		$client->close();
	}

	public function testNormalizeHeadersAcceptsTheFieldsHttp2Allows()
	{
		self::assertSame(
			[':method' => 'CONNECT', ':protocol' => 'websocket', 'te' => 'Trailers', 'x-inner' => 'a b', 'x-empty' => ''],
			TH2Session::normalizeHeaders(['te' => 'Trailers', ':method' => 'CONNECT', 'x-inner' => 'a b', ':protocol' => 'websocket', 'X-Empty' => ''])
		);
		self::assertSame(['grpc-status' => '0'], TH2Session::normalizeHeaders(['Grpc-Status' => '0'], true));
		try {
			TH2Session::normalizeHeaders([':status' => '200'], true);
			self::fail('A pseudo-header was accepted in trailers.');
		} catch (THttp2Exception $e) {
			self::assertStringContainsString('trailers carry no pseudo-header', $e->getMessage());
		}
	}

	public function testSubmitTrailersRejectsAPseudoHeader()
	{
		[$server, $client] = $this->newPair();
		$request = $client->request([':method' => 'POST', ':scheme' => 'http', ':authority' => 'h', ':path' => '/']);
		try {
			$client->submitTrailers($request->getStreamId(), [':status' => '200']);
			self::fail('A pseudo-header was accepted in trailers.');
		} catch (THttp2Exception $e) {
			self::assertStringContainsString('trailers carry no pseudo-header', $e->getMessage());
		}
		$server->close();
		$client->close();
	}

	public function testPushedDataReturnsToTheConnectionWindowUnderConsumeOnRead()
	{
		// Push is enabled explicitly; a pushed stream has no TH2Stream, so its DATA is discarded and,
		// with automatic window updates off, returned to the connection window by the session.
		$options = new TH2Options();
		$options->setConsumeOnRead(true);
		$client = new TH2Session(false, $options);
		$client->submitSettings([TNgHttp2::SETTINGS_ENABLE_PUSH => 1]);
		$client->request([':method' => 'GET', ':scheme' => 'http', ':authority' => 'h', ':path' => '/'], true);
		$client->send();
		$data = str_repeat('p', 16000);
		$client->receive($this->rawFrame(TNgHttp2::FRAME_SETTINGS, 0, 0, '')
			. $this->rawFrame(TNgHttp2::FRAME_SETTINGS, 0x01, 0, '')
			. $this->rawFrame(TNgHttp2::FRAME_PUSH_PROMISE, 0x04, 1, pack('N', 2) . "\x82\x86\x84\x41\x01h")
			. $this->rawFrame(TNgHttp2::FRAME_HEADERS, 0x04, 2, "\x88")
			. str_repeat($this->rawFrame(TNgHttp2::FRAME_DATA, 0, 2, $data), 4));
		$updates = array_values(array_filter($this->frames($client->send()), fn ($frame) => $frame['type'] === TNgHttp2::FRAME_WINDOW_UPDATE && $frame['streamId'] === 0));
		self::assertNotEmpty($updates, 'The pushed bytes went back to the connection window.');
		$client->close();
	}

	/**
	 * @param string $bytes A byte sequence of whole HTTP/2 frames.
	 * @return array<int, array{type: int, flags: int, streamId: int, payload: string}> The frames.
	 */
	private function frames(string $bytes): array
	{
		$frames = [];
		for ($offset = 0; $offset + 9 <= strlen($bytes);) {
			$length = unpack('N', "\0" . substr($bytes, $offset, 3))[1];
			$frames[] = [
				'type' => ord($bytes[$offset + 3]),
				'flags' => ord($bytes[$offset + 4]),
				'streamId' => unpack('N', substr($bytes, $offset + 5, 4))[1] & 0x7FFFFFFF,
				'payload' => substr($bytes, $offset + 9, $length),
			];
			$offset += 9 + $length;
		}
		return $frames;
	}

	/**
	 * @param int $type The frame type.
	 * @param int $flags The frame flags.
	 * @param int $streamId The stream identifier.
	 * @param string $payload The frame payload.
	 * @return string One HTTP/2 frame.
	 */
	private function rawFrame(int $type, int $flags, int $streamId, string $payload): string
	{
		return substr(pack('N', strlen($payload)), 1) . chr($type) . chr($flags) . pack('N', $streamId) . $payload;
	}

	/** Skips the test when the PRADO 4.4 async API is absent. */
	private function requireAsync(): void
	{
		if (!class_exists(TAsync::class)) {
			$this->markTestSkipped('The PRADO async API (Prado\\IO\\Async\\TAsync) is not available.');
		}
	}

	/** Skips the test when the async API or a socket pair is unavailable. */
	private function requirePump(): void
	{
		$this->requireAsync();
		if (!function_exists('stream_socket_pair')) {
			$this->markTestSkipped('stream_socket_pair() is not available.');
		}
	}
}
