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
import Testing

@testable import NIOQUIC

/// `QUICConfiguration` settings on connections that serve a stream consumer, on every pairing of
/// drivers.
@Suite(.timeLimit(.minutes(1)))
struct ConsumerConnectionConfigurationTests {
    /// Keep-alives from either side keep a connection open past its idle timeout.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all, [Role.client, .server])
    func keepalivesHoldAnIdleConnectionOpen(drivers: DriverPairing, sender: Role) async throws {
        try await withKnownIssue("The standalone driver sets no keep-alive interval yet") {
            try await Self.keepalivesHoldAnIdleConnectionOpen(drivers: drivers, sender: sender)
        } when: {
            switch sender {
            case .client: drivers.client == .standalone
            case .server: drivers.server == .standalone
            }
        }
    }

    @available(anyAppleOS 27, *)
    private static func keepalivesHoldAnIdleConnectionOpen(drivers: DriverPairing, sender: Role) async throws {
        let recording = StreamRecording()
        let failures = NIOLockedValueBox<[String]>([])
        // Below a second, which the SwiftNetwork stack once truncated to zero, turning keep-alives off.
        let interval = Duration.milliseconds(500)
        let configureClient: (inout QUICConfiguration) -> Void = { configuration in
            if sender == .client { configuration.keepAliveInterval = interval }
        }
        let configureServer: (inout QUICConfiguration) -> Void = { configuration in
            if sender == .server { configuration.keepAliveInterval = interval }
        }

        try await withConsumerPair(
            maxIdleTimeout: .seconds(3),
            drivers: drivers,
            configureClient: configureClient,
            configureServer: configureServer,
            client: RecordConsumer(recording: recording),
            server: EchoConsumer(failures: failures)
        ) { pair in
            // Idle for longer than the idle timeout.
            try await Task.sleep(for: .seconds(5))
            try #require(pair.clientConnection.channel.isActive)

            // The connection still carries streams.
            _ = try await pair.openClientStream(writing: ByteBuffer(string: "ping"), fin: true)
            let visits = await recording.visits(until: { visit in
                if case .endOfStream = visit.readOutcome { return true }
                return false
            })
            #expect(visits.last.map { String(buffer: $0.bytesReadSoFar) } == "ping")
        }

        #expect(failures.withLockedValue { $0 }.isEmpty)
    }

    /// A client that starts with a version no one speaks gets Version Negotiation and connects in
    /// QUIC version 1.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func aClientForcingVersionNegotiationConnects(drivers: DriverPairing) async throws {
        let recording = StreamRecording()
        let failures = NIOLockedValueBox<[String]>([])
        let versionNegotiations = NIOLockedValueBox(0)
        let configureClient: (inout QUICConfiguration) -> Void = { $0.forceVersionNegotiation = true }
        let prepareClientChannel: @Sendable (any Channel) throws -> Void = { channel in
            try channel.pipeline.syncOperations.addHandler(VersionNegotiationCounter(count: versionNegotiations))
        }

        try await withConsumerPair(
            drivers: drivers,
            configureClient: configureClient,
            prepareClientChannel: prepareClientChannel,
            client: RecordConsumer(recording: recording),
            server: EchoConsumer(failures: failures)
        ) { pair in
            _ = try await pair.openClientStream(writing: ByteBuffer(string: "ping"), fin: true)
            let visits = await recording.visits(until: { visit in
                if case .endOfStream = visit.readOutcome { return true }
                return false
            })
            #expect(visits.last.map { String(buffer: $0.bytesReadSoFar) } == "ping")
        }

        // The client was answered with Version Negotiation: it didn't start in a version the server
        // speaks. A lost Initial may be answered more than once.
        #expect(versionNegotiations.withLockedValue { $0 } > 0)
        #expect(failures.withLockedValue { $0 }.isEmpty)
    }
}

/// Counts the Version Negotiation packets a channel reads, and passes every datagram on.
private final class VersionNegotiationCounter: ChannelInboundHandler {
    typealias InboundIn = AddressedEnvelope<ByteBuffer>
    typealias InboundOut = AddressedEnvelope<ByteBuffer>

    private let count: NIOLockedValueBox<Int>

    init(count: NIOLockedValueBox<Int>) {
        self.count = count
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        let datagram = self.unwrapInboundIn(data).data
        // A long header with version 0 (RFC 9000, Section 17.2.1).
        if let firstByte = datagram.getInteger(at: datagram.readerIndex, as: UInt8.self), firstByte & 0x80 != 0,
            datagram.getInteger(at: datagram.readerIndex + 1, as: UInt32.self) == 0
        {
            self.count.withLockedValue { $0 += 1 }
        }
        context.fireChannelRead(data)
    }
}
