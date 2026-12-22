//===----------------------------------------------------------------------===//
//
// This source file is part of the SwiftNIO open source project
//
// Copyright (c) 2026 Apple Inc. and the SwiftNIO project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of SwiftNIO project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import NIOConcurrencyHelpers
import NIOCore
import NIOPosix
import NIOQUICHelpers
import Testing

@testable import NIOQUIC

/// QUIC datagrams (RFC 9221) on the connection channel of connections that serve a stream consumer,
/// on every pairing of drivers.
@Suite(.timeLimit(.minutes(1)))
struct StreamTableDatagramTests {
    enum Side: CaseIterable, CustomTestStringConvertible {
        case client
        case server

        var testDescription: String {
            switch self {
            case .client: return "the client"
            case .server: return "the server"
            }
        }
    }

    /// A datagram written on the client's connection channel arrives on the server's, and back.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func aDatagramIsEchoed(drivers: DriverPairing) async throws {
        let echoed = makePromise(of: ByteBuffer.self, timeout: .seconds(10))
        let addEcho: @Sendable (QUICStreamConnection<EchoConsumer>) -> Void = { connection in
            try! connection.channel.pipeline.syncOperations.addHandler(DatagramEcho())
        }

        try await withConsumerPair(
            drivers: drivers,
            client: RecordConsumer(recording: StreamRecording()),
            server: EchoConsumer(),
            onServerConnection: addEcho
        ) { pair in
            let channel = pair.clientConnection.channel
            try await channel.eventLoop.submit {
                try channel.pipeline.syncOperations.addHandler(DatagramCapture(onDatagram: { echoed.succeed($0) }))
            }.get()

            try await channel.writeAndFlush(ByteBuffer(string: "ping"))
            #expect(try await echoed.futureResult.get() == ByteBuffer(string: "ping"))
        }
    }

    /// A stream opened from a datagram's `channelRead` gets its ID straight away and is answered:
    /// the read runs once the driver has taken the connection's events, not while it takes them.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func aStreamOpenedFromADatagramReadIsAnswered(drivers: DriverPairing) async throws {
        let recording = StreamRecording()
        let addEcho: @Sendable (QUICStreamConnection<EchoConsumer>) -> Void = { connection in
            try! connection.channel.pipeline.syncOperations.addHandler(DatagramEcho())
        }

        try await withConsumerPair(
            drivers: drivers,
            client: RecordConsumer(recording: recording),
            server: EchoConsumer(),
            onServerConnection: addEcho
        ) { pair in
            let connection = pair.clientConnection
            let opened = makePromise(of: Void.self, timeout: .seconds(10))
            try await connection.eventLoop.submit {
                try connection.channel.pipeline.syncOperations.addHandler(
                    StreamOpeningDatagramReader(
                        connection: connection,
                        request: ByteBuffer(string: "GET"),
                        opened: opened
                    )
                )
            }.get()

            // The server echoes the datagram, and the client opens the stream as the echo arrives.
            try await connection.channel.writeAndFlush(ByteBuffer(string: "open a stream"))
            try await opened.futureResult.get()
            let visits = await recording.visits(until: { visit in
                if case .endOfStream = visit.readOutcome { return true }
                return false
            })
            #expect(visits.last.map { String(buffer: $0.bytesReadSoFar) } == "GET")
        }
    }

    /// A datagram written before the handshake completes goes out once it has.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func aDatagramWrittenBeforeTheHandshakeIsSent(drivers: DriverPairing) async throws {
        let received = makePromise(of: ByteBuffer.self, timeout: .seconds(10))
        let written = makePromise(of: Void.self, timeout: .seconds(10))
        let wasActiveWhenWritten = NIOLockedValueBox<Bool?>(nil)

        let pair = try await makeConsumerPair(
            drivers: drivers,
            makeClientConsumer: { (connection: QUICStreamConnection<RecordConsumer>) -> RecordConsumer in
                try! connection.channel.pipeline.syncOperations.addHandler(
                    DatagramCapture(onDatagram: { received.succeed($0) })
                )
                return RecordConsumer(recording: StreamRecording())
            },
            makeServerConsumer: { (connection: QUICStreamConnection<EchoConsumer>) -> EchoConsumer in
                // The connection is only being made: the server has yet to answer the client.
                let channel = connection.channel
                channel.eventLoop.execute {
                    wasActiveWhenWritten.withLockedValue { $0 = channel.isActive }
                    channel.writeAndFlush(ByteBuffer(string: "server speaks first"), promise: written)
                }
                return EchoConsumer()
            }
        )

        do {
            try await written.futureResult.get()
            #expect(try await received.futureResult.get() == ByteBuffer(string: "server speaks first"))
            #expect(wasActiveWhenWritten.withLockedValue { $0 } == false)
            try await pair.close()
        } catch {
            try? await pair.close()
            throw error
        }
    }

    /// A side whose `maxDatagramFrameSize` is zero is sent no datagrams, but sends them to a peer
    /// that accepts them, and the connection stays open.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all, Side.allCases)
    func aSideThatAcceptsNoDatagramsSendsButIsSentNone(drivers: DriverPairing, refuser: Side) async throws {
        // What the accepting side received, and anything the refusing side did.
        let received = makePromise(of: ByteBuffer.self, timeout: .seconds(10))
        let refuserReceived = NIOLockedValueBox<[ByteBuffer]>([])
        let onDatagram: @Sendable (Side, ByteBuffer) -> Void = { side, datagram in
            if side == refuser {
                refuserReceived.withLockedValue { $0.append(datagram) }
            } else {
                received.succeed(datagram)
            }
        }
        let serverConnection = NIOLockedValueBox<QUICStreamConnection<EchoConsumer>?>(nil)
        let configureClient: (inout QUICConfiguration) -> Void = {
            if refuser == .client { $0.maxDatagramFrameSize = 0 }
        }
        let configureServer: (inout QUICConfiguration) -> Void = {
            if refuser == .server { $0.maxDatagramFrameSize = 0 }
        }
        let captureServerDatagrams: @Sendable (QUICStreamConnection<EchoConsumer>) -> Void = { connection in
            try! connection.channel.pipeline.syncOperations.addHandler(
                DatagramCapture(onDatagram: { onDatagram(.server, $0) })
            )
            serverConnection.withLockedValue { $0 = connection }
        }

        try await withConsumerPair(
            drivers: drivers,
            configureClient: configureClient,
            configureServer: configureServer,
            client: RecordConsumer(recording: StreamRecording()),
            server: EchoConsumer(),
            onServerConnection: captureServerDatagrams
        ) { pair in
            let client = pair.clientConnection.channel
            try await client.eventLoop.submit {
                try client.pipeline.syncOperations.addHandler(
                    DatagramCapture(onDatagram: { onDatagram(.client, $0) })
                )
            }.get()
            let server = try #require(serverConnection.withLockedValue { $0 }).channel

            let (sender, receiver) = refuser == .client ? (client, server) : (server, client)

            // A write completes once the handshake has told the writer the peer's limit.
            await #expect(throws: QUICError.peerDoesNotAcceptDatagrams) {
                try await receiver.writeAndFlush(ByteBuffer(string: "refused"))
            }
            try await sender.writeAndFlush(ByteBuffer(string: "accepted"))
            #expect(try await received.futureResult.get() == ByteBuffer(string: "accepted"))

            #expect(client.isActive)
            #expect(server.isActive)
        }

        #expect(refuserReceived.withLockedValue { $0 }.isEmpty)
    }

    /// A side writes only datagrams that fit the peer's `maxDatagramFrameSize`, as the peer
    /// advertised it.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func aDatagramLargerThanThePeerAcceptsIsRefused(drivers: DriverPairing) async throws {
        let echoed = makePromise(of: ByteBuffer.self, timeout: .seconds(10))
        let configureServer: (inout QUICConfiguration) -> Void = { $0.maxDatagramFrameSize = 256 }
        let addEcho: @Sendable (QUICStreamConnection<EchoConsumer>) -> Void = { connection in
            try! connection.channel.pipeline.syncOperations.addHandler(DatagramEcho())
        }

        try await withConsumerPair(
            drivers: drivers,
            configureServer: configureServer,
            client: RecordConsumer(recording: StreamRecording()),
            server: EchoConsumer(),
            onServerConnection: addEcho
        ) { pair in
            let channel = pair.clientConnection.channel
            try await channel.eventLoop.submit {
                try channel.pipeline.syncOperations.addHandler(DatagramCapture(onDatagram: { echoed.succeed($0) }))
            }.get()

            await #expect(throws: QUICError.datagramTooLarge) {
                try await channel.writeAndFlush(ByteBuffer(repeating: 1, count: 300))
            }
            let fits = ByteBuffer(repeating: 2, count: 100)
            try await channel.writeAndFlush(fits)
            #expect(try await echoed.futureResult.get() == fits)
        }
    }

    /// Datagrams that arrive together are read one after the other, even when a read writes and
    /// flushes: a flush delivers only what it caused before it returns.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func datagramsReadTogetherAreReadOneAfterTheOther(drivers: DriverPairing) async throws {
        let count = 20
        let allEchoed = makePromise(of: Void.self, timeout: .seconds(10))
        let echoedCount = NIOLockedValueBox(0)
        let deepestRead = NIOLockedValueBox(0)
        let addEcho: @Sendable (QUICStreamConnection<EchoConsumer>) -> Void = { connection in
            try! connection.channel.pipeline.syncOperations.addHandler(FlushingDatagramEcho(deepestRead: deepestRead))
        }
        let onEcho: @Sendable (ByteBuffer) -> Void = { _ in
            let echoed = echoedCount.withLockedValue { count in
                count += 1
                return count
            }
            if echoed == count {
                allEchoed.succeed()
            }
        }

        try await withConsumerPair(
            drivers: drivers,
            client: RecordConsumer(recording: StreamRecording()),
            server: EchoConsumer(),
            onServerConnection: addEcho
        ) { pair in
            let channel = pair.clientConnection.channel
            try await channel.eventLoop.submit {
                try channel.pipeline.syncOperations.addHandler(DatagramCapture(onDatagram: onEcho))
            }.get()

            // Written together, flushed once: they share a packet.
            try await channel.eventLoop.submit {
                for index in 0..<count {
                    channel.write(ByteBuffer(string: "datagram \(index)"), promise: nil)
                }
                channel.flush()
            }.get()
            try await allEchoed.futureResult.get()
        }

        #expect(deepestRead.withLockedValue { $0 } == 1)
    }

    /// A datagram that was written but never flushed isn't sent, not even as the connection
    /// closes.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func aDatagramThatIsNeverFlushedIsNotSent(drivers: DriverPairing) async throws {
        let recording = StreamRecording()
        let serverReceived = NIOLockedValueBox<[ByteBuffer]>([])
        let serverConnection = NIOLockedValueBox<QUICStreamConnection<EchoConsumer>?>(nil)
        let captureServerDatagrams: @Sendable (QUICStreamConnection<EchoConsumer>) -> Void = { connection in
            try! connection.channel.pipeline.syncOperations.addHandler(
                DatagramCapture(onDatagram: { datagram in serverReceived.withLockedValue { $0.append(datagram) } })
            )
            serverConnection.withLockedValue { $0 = connection }
        }

        try await withConsumerPair(
            drivers: drivers,
            client: RecordConsumer(recording: recording),
            server: EchoConsumer(),
            onServerConnection: captureServerDatagrams
        ) { pair in
            let client = pair.clientConnection.channel
            let server = try #require(serverConnection.withLockedValue { $0 }).channel
            // The write completes as the connection takes the datagram, not as it sends it.
            try await client.write(ByteBuffer(string: "never flushed")).get()

            // A datagram sent as it was written would arrive before the stream's echo.
            _ = try await pair.openClientStream(writing: ByteBuffer(string: "ping"), fin: true)
            _ = await recording.visits(until: { visit in
                if case .endOfStream = visit.readOutcome { return true }
                return false
            })
            #expect(serverReceived.withLockedValue { $0 }.isEmpty)

            // Closing drops it.
            try await client.close()
            let closed = try await trackChannelClose(of: server, within: .seconds(10))
            #expect(closed)
        }

        #expect(serverReceived.withLockedValue { $0 }.isEmpty)
    }
}

/// Opens a stream from inside the `channelRead` of the first datagram, and writes `request` on it.
/// Completes `opened` with the outcome.
@available(anyAppleOS 27, *)
private final class StreamOpeningDatagramReader: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer

    private let connection: QUICStreamConnection<RecordConsumer>
    private let request: ByteBuffer
    private let opened: EventLoopPromise<Void>
    private var hasOpened = false

    init(connection: QUICStreamConnection<RecordConsumer>, request: ByteBuffer, opened: EventLoopPromise<Void>) {
        self.connection = connection
        self.request = request
        self.opened = opened
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        if self.hasOpened {
            return
        }
        self.hasOpened = true
        let request = self.request
        do {
            try self.connection.assumeIsolated().withStreams { streams in
                let handle = try streams.open(.clientInitiatedBidirectional, state: ByteBuffer())
                try streams.withStream(handle: handle) { stream, _ in
                    stream.write(request)
                    try stream.flush(fin: true)
                }
            }
            self.opened.succeed()
        } catch {
            self.opened.fail(error)
        }
    }
}

/// Writes and flushes every datagram it reads back to the peer, from inside the `channelRead`, and
/// records how deeply reads nested.
@available(anyAppleOS 27, *)
private final class FlushingDatagramEcho: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer
    typealias OutboundOut = ByteBuffer

    private let deepestRead: NIOLockedValueBox<Int>
    private var depth = 0

    init(deepestRead: NIOLockedValueBox<Int>) {
        self.deepestRead = deepestRead
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        self.depth += 1
        defer { self.depth -= 1 }
        let depth = self.depth
        self.deepestRead.withLockedValue { $0 = max($0, depth) }
        context.writeAndFlush(data, promise: nil)
    }
}

/// Writes every datagram it reads back to the peer.
@available(anyAppleOS 27, *)
private final class DatagramEcho: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer
    typealias OutboundOut = ByteBuffer

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        context.write(data, promise: nil)
    }

    func channelReadComplete(context: ChannelHandlerContext) {
        context.flush()
        context.fireChannelReadComplete()
    }
}
