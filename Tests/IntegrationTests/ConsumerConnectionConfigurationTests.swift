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

    /// A negative keep-alive interval turns keep-alives off, so the connection idles out.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all, [Role.client, .server])
    func aNegativeKeepAliveIntervalSendsNoKeepalives(drivers: DriverPairing, sender: Role) async throws {
        let recording = StreamRecording()
        let failures = NIOLockedValueBox<[String]>([])
        let interval = Duration.milliseconds(-500)
        let configureClient: (inout QUICConfiguration) -> Void = { configuration in
            if sender == .client { configuration.keepAliveInterval = interval }
        }
        let configureServer: (inout QUICConfiguration) -> Void = { configuration in
            if sender == .server { configuration.keepAliveInterval = interval }
        }

        try await withConsumerPair(
            maxIdleTimeout: .seconds(1),
            drivers: drivers,
            configureClient: configureClient,
            configureServer: configureServer,
            client: RecordConsumer(recording: recording),
            server: EchoConsumer(failures: failures)
        ) { pair in
            // The connection works until it idles out.
            _ = try await pair.openClientStream(writing: ByteBuffer(string: "ping"), fin: true)
            let visits = await recording.visits(until: { visit in
                if case .endOfStream = visit.readOutcome { return true }
                return false
            })
            #expect(visits.last.map { String(buffer: $0.bytesReadSoFar) } == "ping")

            let closed = try await trackChannelClose(of: pair.clientConnection.channel, within: .seconds(10))
            #expect(closed)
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
        let recorder = PacketHeaderRecorderHandler()
        let configureClient: (inout QUICConfiguration) -> Void = { $0.forceVersionNegotiation = true }
        let prepareClientChannel: @Sendable (any Channel) throws -> Void = { channel in
            try channel.pipeline.syncOperations.addHandler(recorder)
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
        // speaks.
        #expect(recorder.headers.withLockedValue { $0 }.contains { $0.type == .versionNegotiation })
        #expect(failures.withLockedValue { $0 }.isEmpty)
    }
}
