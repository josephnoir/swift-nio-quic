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

import Logging
import NIOCore
import NIOPosix
import Testing

import struct NIOQUICHelpers.QUICStreamInitializerParameters

@testable import NIOQUIC

/// Stream channels on every pairing of drivers.
@Suite(.timeLimit(.minutes(1)))
struct StreamChannelTests {
    /// The server answers a request with a write and the close of its output, both from inside
    /// `channelRead`, and the client closes the stream as it reads its end. The stream channels call
    /// into the connection while the connection tells them what they read: the answer must still
    /// arrive whole, followed by the end of the stream, and the stream must close on both sides.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func writeAndCloseFromChannelRead(drivers: DriverPairing) async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let host = "127.0.0.1"
        let serverStreamClosed = makePromise(of: Void.self, timeout: .seconds(10))
        let response = makePromise(of: ByteBuffer.self, timeout: .seconds(10))

        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: Logger(label: "Server"),
            driver: drivers.server,
            inboundConnectionInitializer: { connectionChannel, _ in
                connectionChannel.eventLoop.makeSucceededVoidFuture()
            },
            inboundStreamInitializer: { streamChannel in
                streamChannel.eventLoop.makeCompletedFuture {
                    try streamChannel.pipeline.syncOperations.addHandler(
                        AnswerAndCloseHandler(streamClosed: serverStreamClosed)
                    )
                }
            },
            noMoreConnections: {}
        ).get()
        let clientChannel = try await createClientChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: Logger(label: "Client"),
            driver: drivers.client
        ).get()

        let (_, streamCreator) = try await connectOutbound(
            clientChannel,
            host: host,
            port: serverChannel.localAddress!.port!
        )
        let stream = try await streamCreator.createBidirectionalStream { streamInitializer in
            streamInitializer.channel.eventLoop.makeCompletedFuture {
                try streamInitializer.channel.pipeline.syncOperations.addHandler(
                    ResponseCollector(response: response)
                )
                return streamInitializer.channel
            }
        }.get()
        stream.writeAndFlush(ByteBuffer(string: "request"), promise: nil)

        #expect(try await response.futureResult.get() == ByteBuffer(string: "response to request"))
        try await serverStreamClosed.futureResult.get()
        try await stream.closeFuture.get()

        try await clientChannel.close()
        try await serverChannel.close()
    }

    /// Both sides end their output, and neither closes its stream: the stream closes on both sides
    /// once both directions are done, as each side reads the other's end.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func streamClosesOnceBothDirectionsEnd(drivers: DriverPairing) async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let host = "127.0.0.1"
        let serverStreamClosed = makePromise(of: Void.self, timeout: .seconds(10))
        let clientStreamClosed = makePromise(of: Void.self, timeout: .seconds(10))
        let response = makePromise(of: ByteBuffer.self, timeout: .seconds(10))

        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: Logger(label: "Server"),
            driver: drivers.server,
            inboundConnectionInitializer: { connectionChannel, _ in
                connectionChannel.eventLoop.makeSucceededVoidFuture()
            },
            inboundStreamInitializer: { streamChannel in
                streamChannel.eventLoop.makeCompletedFuture {
                    try streamChannel.pipeline.syncOperations.addHandler(
                        AnswerAtEndHandler(streamClosed: serverStreamClosed)
                    )
                }
            },
            noMoreConnections: {}
        ).get()
        let clientChannel = try await createClientChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: Logger(label: "Client"),
            driver: drivers.client
        ).get()

        let (_, streamCreator) = try await connectOutbound(
            clientChannel,
            host: host,
            port: serverChannel.localAddress!.port!
        )
        let stream = try await streamCreator.createBidirectionalStream { streamInitializer in
            streamInitializer.channel.eventLoop.makeCompletedFuture {
                try streamInitializer.channel.pipeline.syncOperations.addHandler(
                    ResponseCollector(response: response, closesAtEnd: false)
                )
                return streamInitializer.channel
            }
        }.get()
        stream.closeFuture.cascade(to: clientStreamClosed)
        stream.write(ByteBuffer(string: "request"), promise: nil)
        try await stream.close(mode: .output)

        #expect(try await response.futureResult.get() == ByteBuffer(string: "response to request"))
        try await serverStreamClosed.futureResult.get()
        try await clientStreamClosed.futureResult.get()

        try await clientChannel.close()
        try await serverChannel.close()
    }

    /// The peer's unidirectional stream closes as its end is read, without the application closing
    /// it.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func receiveOnlyStreamClosesAtItsEnd(drivers: DriverPairing) async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let host = "127.0.0.1"
        let serverStreamClosed = makePromise(of: Void.self, timeout: .seconds(10))
        let received = makePromise(of: ByteBuffer.self, timeout: .seconds(10))

        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: Logger(label: "Server"),
            driver: drivers.server,
            inboundConnectionInitializer: { connectionChannel, _ in
                connectionChannel.eventLoop.makeSucceededVoidFuture()
            },
            inboundStreamInitializer: { streamChannel in
                streamChannel.closeFuture.cascade(to: serverStreamClosed)
                return streamChannel.eventLoop.makeCompletedFuture {
                    try streamChannel.pipeline.syncOperations.addHandler(
                        ResponseCollector(response: received, closesAtEnd: false)
                    )
                }
            },
            noMoreConnections: {}
        ).get()
        let clientChannel = try await createClientChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: Logger(label: "Client"),
            driver: drivers.client
        ).get()

        let (_, streamCreator) = try await connectOutbound(
            clientChannel,
            host: host,
            port: serverChannel.localAddress!.port!
        )
        let stream = try await streamCreator.createUnidirectionalStream { streamInitializer in
            streamInitializer.channel.eventLoop.makeSucceededFuture(streamInitializer.channel)
        }.get()
        stream.write(ByteBuffer(string: "data"), promise: nil)
        try await stream.close(mode: .output)

        #expect(try await received.futureResult.get() == ByteBuffer(string: "data"))
        try await serverStreamClosed.futureResult.get()

        try await clientChannel.close()
        try await serverChannel.close()
    }

    /// A connection closed before its handshake completed fails the stream it was opening, and a
    /// stream opened from its `channelInactive`.
    @available(anyAppleOS 27, *)
    @Test(arguments: [QUICConnectionDriver.swiftNetwork, .standalone])
    func closeBeforeTheHandshakeFailsTheStreamsOpening(driver: QUICConnectionDriver) async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let host = "127.0.0.1"
        let connectionCreated = makePromise(of: (any Channel).self, timeout: .seconds(10))
        let streamOpened = makePromise(of: (any Channel).self, timeout: .seconds(10))
        let streamOpenedFromInactive = makePromise(of: (any Channel).self, timeout: .seconds(10))

        // A peer that never answers, so that the handshake never completes.
        let silentPeer = try await DatagramBootstrap(group: eventLoopGroup).bind(host: host, port: 0).get()
        let clientChannel = try await createClientChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: Logger(label: "Client"),
            driver: driver
        ).get()

        let connected = try await clientChannel.pipeline.handler(type: QUICHandler<QUICStreamChannels>.self)
            .map { quicHandler in
                quicHandler.createOutboundConnection(
                    serverName: "\(host):\(silentPeer.localAddress!.port!)",
                    remoteAddress: silentPeer.localAddress!,
                    connectionInitializer: { connectionChannel, streamCreator in
                        connectionChannel.eventLoop.makeCompletedFuture {
                            try connectionChannel.pipeline.syncOperations.addHandler(
                                StreamOpeningInactiveHandler(
                                    streamCreator: streamCreator,
                                    streamOpened: streamOpenedFromInactive
                                )
                            )
                            streamCreator.assumeIsolated().createBidirectionalStream { parameters in
                                parameters.channel.eventLoop.makeSucceededFuture(parameters.channel)
                            }.cascade(to: streamOpened)
                            connectionCreated.succeed(connectionChannel)
                        }
                    },
                    inboundStreamInitializer: { streamChannel in
                        streamChannel.eventLoop.makeSucceededVoidFuture()
                    }
                )
            }.get()
        let connectionChannel = try await connectionCreated.futureResult.get()
        #if DEBUG
        // A connection that fell back to another driver would test the wrong thing.
        #expect((connectionChannel as? QUICConnectionChannel<QUICStreamChannels>)?._forTesting_driver == driver)
        #endif

        try await connectionChannel.close()

        await #expect(throws: ChannelError.ioOnClosedChannel) {
            try await streamOpened.futureResult.get()
        }
        await #expect(throws: ChannelError.ioOnClosedChannel) {
            try await streamOpenedFromInactive.futureResult.get()
        }
        await #expect(throws: (any Error).self) {
            try await connected.get()
        }

        try await clientChannel.close()
        try await silentPeer.close()
    }

    /// A forced close fails the stream still waiting for the peer to allow it, and a stream opened
    /// from the connection's `channelInactive`.
    ///
    /// Only on standalone clients: a SwiftNetwork connection leaves both streams waiting.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all.filter { $0.client == .standalone })
    func forceCloseFailsTheStreamsOpening(drivers: DriverPairing) async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let host = "127.0.0.1"
        let streamOpenedFromInactive = makePromise(of: (any Channel).self, timeout: .seconds(10))
        let blockedStreamOpened = makePromise(of: (any Channel).self, timeout: .seconds(10))

        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: Logger(label: "Server"),
            driver: drivers.server,
            initialMaxStreamsBidi: 1,
            inboundConnectionInitializer: { connectionChannel, _ in
                connectionChannel.eventLoop.makeSucceededVoidFuture()
            },
            noMoreConnections: {}
        ).get()
        let clientChannel = try await createClientChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: Logger(label: "Client"),
            driver: drivers.client
        ).get()

        let (connectionChannel, streamCreator) = try await connectOutbound(
            clientChannel,
            host: host,
            port: serverChannel.localAddress!.port!,
            connectionInitializer: { connectionChannel, streamCreator in
                connectionChannel.eventLoop.makeCompletedFuture {
                    try connectionChannel.pipeline.syncOperations.addHandler(
                        StreamOpeningInactiveHandler(
                            streamCreator: streamCreator,
                            streamOpened: streamOpenedFromInactive
                        )
                    )
                }
            }
        )
        // Takes the one stream the server allows, and stays open.
        let stream = try await streamCreator.createBidirectionalStream { streamInitializer in
            streamInitializer.channel.eventLoop.makeSucceededFuture(streamInitializer.channel)
        }.get()

        try await connectionChannel.eventLoop.submit {
            streamCreator.assumeIsolated().createBidirectionalStream { parameters in
                parameters.channel.eventLoop.makeSucceededFuture(parameters.channel)
            }.cascade(to: blockedStreamOpened)
            let channel = try #require(connectionChannel as? QUICConnectionChannel<QUICStreamChannels>)
            channel.transportView.forceClose()
        }.get()

        await #expect(throws: ChannelError.ioOnClosedChannel) {
            try await blockedStreamOpened.futureResult.get()
        }
        await #expect(throws: ChannelError.ioOnClosedChannel) {
            try await streamOpenedFromInactive.futureResult.get()
        }
        try await stream.closeFuture.get()
        try await connectionChannel.closeFuture.get()

        try await clientChannel.close()
        try await serverChannel.close()
    }
}

/// Answers a stream's request, then closes the stream's output, from inside `channelRead`.
private final class AnswerAndCloseHandler: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer
    typealias OutboundOut = ByteBuffer

    private let streamClosed: EventLoopPromise<Void>

    init(streamClosed: EventLoopPromise<Void>) {
        self.streamClosed = streamClosed
    }

    func handlerAdded(context: ChannelHandlerContext) {
        context.channel.closeFuture.cascade(to: self.streamClosed)
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        var request = self.unwrapInboundIn(data)
        var answer = ByteBuffer(string: "response to ")
        answer.writeBuffer(&request)
        context.writeAndFlush(self.wrapOutboundOut(answer), promise: nil)
        context.close(mode: .output, promise: nil)
    }
}

/// Collects what a stream reads until its end, then closes the stream from inside the event if
/// asked to.
private final class ResponseCollector: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer

    private let response: EventLoopPromise<ByteBuffer>
    private let closesAtEnd: Bool
    private var received = ByteBuffer()

    init(response: EventLoopPromise<ByteBuffer>, closesAtEnd: Bool = true) {
        self.response = response
        self.closesAtEnd = closesAtEnd
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        var buffer = self.unwrapInboundIn(data)
        self.received.writeBuffer(&buffer)
    }

    func userInboundEventTriggered(context: ChannelHandlerContext, event: Any) {
        if case .some(.inputClosed) = event as? ChannelEvent {
            self.response.succeed(self.received)
            if self.closesAtEnd {
                context.close(promise: nil)
            }
        }
        context.fireUserInboundEventTriggered(event)
    }
}

/// Answers a stream's request once the request has ended, then ends the stream's output.
private final class AnswerAtEndHandler: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer
    typealias OutboundOut = ByteBuffer

    private let streamClosed: EventLoopPromise<Void>
    private var request = ByteBuffer()

    init(streamClosed: EventLoopPromise<Void>) {
        self.streamClosed = streamClosed
    }

    func handlerAdded(context: ChannelHandlerContext) {
        context.channel.closeFuture.cascade(to: self.streamClosed)
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        var buffer = self.unwrapInboundIn(data)
        self.request.writeBuffer(&buffer)
    }

    func userInboundEventTriggered(context: ChannelHandlerContext, event: Any) {
        if case .some(.inputClosed) = event as? ChannelEvent {
            var answer = ByteBuffer(string: "response to ")
            answer.writeBuffer(&self.request)
            context.writeAndFlush(self.wrapOutboundOut(answer), promise: nil)
            context.close(mode: .output, promise: nil)
        }
        context.fireUserInboundEventTriggered(event)
    }
}
