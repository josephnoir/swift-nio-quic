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
import NIOEmbedded
import NIOPosix
import XCTest

@testable import NIOQUIC

/// Bind a UDP datagram channel and add a QUIC server `QUICHandler` to its pipeline.
///
/// - Parameters:
///   - udpChannelInitializer: Called once the UDP channel is bound, before
///     the `QUICHandler` is added. Use this to install handlers on the
///     UDP channel pipeline.
///   - inboundConnectionInitializer: Called for each accepted QUIC
///     connection. Use this to install handlers on the connection channel
///     pipeline.
///   - inboundStreamInitializer: Called for each inbound QUIC stream on
///     accepted connections. Defaults to a no-op.
///   - noMoreConnections: Called when the handler becomes inactive and no
///     further connections will be accepted.
///   - driver: The driver of the server's connections.
///   - initialMaxStreamsBidi: How many bidirectional streams the server lets a client open.
@available(anyAppleOS 27, *)
func createServerChannel(
    eventLoopGroup: any EventLoopGroup,
    host: String,
    port: Int,
    logger: Logger,
    driver: QUICConnectionDriver = .default,
    initialMaxStreamsBidi: Int = 8,
    maxDatagramFrameSize: Int = 65535,
    initialPacketSize: InitialPacketSize = .fixed(1200),
    udpChannelInitializer: @Sendable @escaping (any Channel) throws -> Void = { _ in },
    inboundConnectionInitializer:
        @Sendable @escaping (any Channel, NIOQUIC.QUICStreamCreator) -> EventLoopFuture<Void>,
    inboundStreamInitializer:
        @Sendable @escaping (any Channel) -> EventLoopFuture<Void> = { $0.eventLoop.makeSucceededVoidFuture() },
    noMoreConnections: @Sendable @escaping () -> Void
) -> EventLoopFuture<any Channel> {
    var quicConfiguration = QUICConfiguration.forServer(
        serverName: "quic-test.local",
        authenticationConfiguration: .rawPublicKeys(
            publicKeyFilePath: Bundle.module.url(forResource: "publicKey", withExtension: "der")!.path,
            privateKeyFilePath: Bundle.module.url(forResource: "privateKey", withExtension: "der")!.path
        ),
        applicationProtocols: ["http/0.9"]
    )
    quicConfiguration.keyLogPath = "/tmp/quic-sync-integration-tests-keylogs"
    quicConfiguration.initialMaxStreamsBidi = initialMaxStreamsBidi
    quicConfiguration.maxDatagramFrameSize = maxDatagramFrameSize
    quicConfiguration.initialPacketSize = initialPacketSize
    return createQUICChannel(
        eventLoopGroup: eventLoopGroup,
        host: host,
        port: port,
        quicConfiguration: quicConfiguration,
        logger: logger,
        driver: driver,
        udpChannelInitializer: udpChannelInitializer,
        inboundConnectionInitializer: inboundConnectionInitializer,
        inboundStreamInitializer: inboundStreamInitializer,
        noMoreConnections: noMoreConnections
    )
}

/// Bind a UDP datagram channel and add a QUIC client `QUICHandler` to its pipeline.
///
/// - Parameters:
///   - driver: The driver of the client's connections.
///   - udpChannelInitializer: Called once the UDP channel is bound,
///     before the `QUICHandler` is added. Use this to install handlers on
///     the UDP channel pipeline.
@available(anyAppleOS 27, *)
func createClientChannel(
    eventLoopGroup: any EventLoopGroup,
    host: String,
    port: Int,
    logger: Logger,
    driver: QUICConnectionDriver = .default,
    maxDatagramFrameSize: Int = 65535,
    initialPacketSize: Int = 1200,
    udpChannelInitializer: @Sendable @escaping (any Channel) throws -> Void = { _ in }
) -> EventLoopFuture<any Channel> {
    var quicConfiguration = QUICConfiguration.forClient(
        verificationConfiguration: .rawPublicKeys(
            publicKeyFilePath: Bundle.module.url(forResource: "publicKey", withExtension: "der")!.path
        ),
        applicationProtocols: ["http/0.9"]
    )
    quicConfiguration.maxDatagramFrameSize = maxDatagramFrameSize
    quicConfiguration.initialPacketSize = .fixed(initialPacketSize)

    return createQUICChannel(
        eventLoopGroup: eventLoopGroup,
        host: host,
        port: port,
        quicConfiguration: quicConfiguration,
        logger: logger,
        driver: driver,
        udpChannelInitializer: udpChannelInitializer,
        inboundConnectionInitializer: { _, _ in fatalError() },
        inboundStreamInitializer: { $0.eventLoop.makeSucceededVoidFuture() },
        noMoreConnections: {}
    )
}

@available(anyAppleOS 27, *)
private func createQUICChannel(
    eventLoopGroup: any EventLoopGroup,
    host: String,
    port: Int,
    quicConfiguration: QUICConfiguration,
    logger: Logger,
    driver: QUICConnectionDriver,
    udpChannelInitializer: @Sendable @escaping (any Channel) throws -> Void,
    inboundConnectionInitializer:
        @Sendable @escaping (any Channel, NIOQUIC.QUICStreamCreator) -> EventLoopFuture<Void>,
    inboundStreamInitializer: @Sendable @escaping (any Channel) -> EventLoopFuture<Void>,
    noMoreConnections: @Sendable @escaping () -> Void
) -> EventLoopFuture<any Channel> {
    DatagramBootstrap(group: eventLoopGroup)
        .channelOption(ChannelOptions.maxMessagesPerRead, value: 32)
        .bind(host: host, port: port)
        .flatMapThrowing { channel in
            try udpChannelInitializer(channel)
            let quicHandler = QUICHandler(
                channel: channel,
                quicConfiguration: quicConfiguration,
                asyncVerifier: nil,
                authenticator: nil,
                logger: logger,
                inboundConnectionInitializer: { connectionChannel, streamCreator in
                    #if DEBUG
                    // A connection that fell back to another driver would test the wrong thing.
                    let connectionDriver = (connectionChannel as? QUICConnectionChannel<QUICStreamChannels>)?
                        ._forTesting_driver
                    assert(connectionDriver == driver, "Connection runs on \(String(describing: connectionDriver))")
                    #endif
                    return inboundConnectionInitializer(connectionChannel, streamCreator)
                },
                inboundStreamInitializer: inboundStreamInitializer,
                noMoreConnections: noMoreConnections
            )
            quicHandler.connectionDriver = driver
            try channel.pipeline.syncOperations.addHandler(quicHandler)
            return channel
        }
}
