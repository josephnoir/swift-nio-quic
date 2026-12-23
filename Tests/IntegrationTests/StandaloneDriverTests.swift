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

#if DEBUG  // These tests rely on debug only API.

import Logging
import NIOConcurrencyHelpers
import NIOCore
import NIOPosix
import Testing

import struct NIOQUICHelpers.QUICStreamInitializerParameters

@testable import NIOQUIC

@Suite(.timeLimit(.minutes(1)))
struct StandaloneDriverTests {
    enum Closer: CaseIterable, CustomTestStringConvertible {
        case client
        case server

        var testDescription: String {
            switch self {
            case .client: return "closed by the client"
            case .server: return "closed by the server"
            }
        }
    }

    /// Nothing keeps a closed connection's driver alive: not its stream table, its timer, its
    /// wake-up or its channel.
    @available(anyAppleOS 27, *)
    @Test(arguments: Closer.allCases)
    func aClosedConnectionIsReleased(closer: Closer) async throws {
        let clientReleased = makePromise(of: Void.self, timeout: .seconds(10))
        let serverReleased = makePromise(of: Void.self, timeout: .seconds(10))
        let serverConnection = NIOLockedValueBox<QUICStreamConnection<EchoConsumer>?>(nil)
        let captureConnection: @Sendable (QUICStreamConnection<EchoConsumer>) -> Void = { connection in
            serverConnection.withLockedValue { $0 = connection }
        }

        try await withConsumerPair(
            drivers: DriverPairing(client: .standalone, server: .standalone),
            client: RecordConsumer(recording: StreamRecording()),
            server: EchoConsumer(),
            onServerConnection: captureConnection
        ) { pair in
            // Both tables run a stream before the close.
            _ = try await pair.openClientStream(writing: ByteBuffer(string: "GET"), fin: true)

            let server = try #require(serverConnection.withLockedValue { $0.take() })
            try await Self.onRelease(of: pair.clientConnection.channel, RecordConsumer.self, succeed: clientReleased)
            try await Self.onRelease(of: server.channel, EchoConsumer.self, succeed: serverReleased)

            switch closer {
            case .client:
                try await pair.clientConnection.channel.close()
            case .server:
                try await server.channel.close()
            }
        }

        try await clientReleased.futureResult.get()
        try await serverReleased.futureResult.get()
    }

    /// Nothing keeps a closed connection's driver alive once it has run stream channels: not its
    /// stream channels, its timer, its wake-up or its channel.
    @available(anyAppleOS 27, *)
    @Test(arguments: Closer.allCases)
    func aClosedConnectionWithStreamChannelsIsReleased(closer: Closer) async throws {
        let clientReleased = makePromise(of: Void.self, timeout: .seconds(10))
        let serverReleased = makePromise(of: Void.self, timeout: .seconds(10))

        // In a function of its own, so that the test holds none of the channels as it waits.
        try await Self.runStreamAndClose(closer: closer, clientReleased: clientReleased, serverReleased: serverReleased)

        try await clientReleased.futureResult.get()
        try await serverReleased.futureResult.get()
    }

    /// Runs a stream on a pair of standalone connections, then closes them from `closer`'s side.
    @available(anyAppleOS 27, *)
    private static func runStreamAndClose(
        closer: Closer,
        clientReleased: EventLoopPromise<Void>,
        serverReleased: EventLoopPromise<Void>
    ) async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let host = "127.0.0.1"
        // Not a promise: its future would keep the channel.
        let serverConnectionBox = NIOLockedValueBox<(any Channel)?>(nil)

        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: Logger(label: "Server"),
            driver: .standalone,
            inboundConnectionInitializer: { connectionChannel, _ in
                serverConnectionBox.withLockedValue { $0 = connectionChannel }
                return connectionChannel.eventLoop.makeSucceededVoidFuture()
            },
            noMoreConnections: {}
        ).get()
        let clientChannel = try await createClientChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: Logger(label: "Client"),
            driver: .standalone
        ).get()

        let (clientConnection, streamCreator) = try await connectOutbound(
            clientChannel,
            host: host,
            port: serverChannel.localAddress!.port!
        )

        // Both connections run a stream channel before the close.
        let stream = try await streamCreator.createBidirectionalStream { streamInitializer in
            streamInitializer.channel.eventLoop.makeSucceededFuture(streamInitializer.channel)
        }.get()
        try await stream.writeAndFlush(ByteBuffer(string: "GET"))
        try await stream.close()
        let serverConnection = try #require(serverConnectionBox.withLockedValue { $0.take() })

        try await Self.onRelease(of: clientConnection, QUICStreamChannels.self, succeed: clientReleased)
        try await Self.onRelease(of: serverConnection, QUICStreamChannels.self, succeed: serverReleased)

        switch closer {
        case .client:
            try await clientConnection.close()
        case .server:
            try await serverConnection.close()
        }
        try await clientConnection.closeFuture.get()
        try await serverConnection.closeFuture.get()

        try await clientChannel.close()
        try await serverChannel.close()
    }

    /// Succeeds `promise` once the driver behind `channel` is released.
    @available(anyAppleOS 27, *)
    private static func onRelease<Consumer: QUICStreamConsumer & ~Copyable>(
        of channel: any Channel,
        _ consumer: Consumer.Type,
        succeed promise: EventLoopPromise<Void>
    ) async throws {
        try await channel.eventLoop.submit {
            let connectionChannel = try #require(channel as? QUICConnectionChannel<Consumer>)
            let driver = try #require(connectionChannel._forTesting_standaloneDriver)
            driver._forTesting_onDeinit = { promise.succeed() }
        }.get()
    }

    @available(anyAppleOS 27, *)
    @Test
    func standaloneServesOnlyConnectionsWithoutRetryOrQlog() {
        let configuration = QUICConfiguration.forClient(
            verificationConfiguration: .x509Certificates(trustRootsFilePath: nil),
            applicationProtocols: []
        )
        #expect(QUICConnectionDriver.standalone.resolved(for: configuration) == .standalone)
        #expect(QUICConnectionDriver.swiftNetwork.resolved(for: configuration) == .swiftNetwork)

        var retry = configuration
        retry.sendRetry = true
        #expect(QUICConnectionDriver.standalone.resolved(for: retry) == .swiftNetwork)

        var qlog = configuration
        qlog.qLogConfiguration = QLogConfiguration(path: "/tmp")
        #expect(QUICConnectionDriver.standalone.resolved(for: qlog) == .swiftNetwork)
    }
}

#endif  // DEBUG
