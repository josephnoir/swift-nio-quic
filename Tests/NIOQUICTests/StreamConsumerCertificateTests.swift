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
import NIOConcurrencyHelpers
import NIOCore
import NIOPosix
import NIOQUICHelpers
import Testing
import X509

@testable import NIOQUIC

/// The drivers of the client's and the server's connections in a test. A copy of the integration
/// tests' `DriverPairing`: the certificate fixtures are in this target.
@available(anyAppleOS 27, *)
struct DriverPairing: Hashable, Sendable, CustomTestStringConvertible {
    var client: QUICConnectionDriver
    var server: QUICConnectionDriver

    /// Every pairing to run a test on, the mixed ones included: they check that the drivers interoperate.
    static var all: [Self] {
        [
            Self(client: .swiftNetwork, server: .swiftNetwork),
            Self(client: .standalone, server: .standalone),
            Self(client: .swiftNetwork, server: .standalone),
            Self(client: .standalone, server: .swiftNetwork),
        ]
    }

    var testDescription: String {
        "client: \(self.client), server: \(self.server)"
    }
}

/// Echoes every stream back once it has been read to its end.
@available(anyAppleOS 27, *)
private struct EchoServer: QUICStreamConsumer {
    typealias StreamState = ByteBuffer

    /// Anything which went wrong while echoing. `Issue.record` can't be used from here: this runs on
    /// an event loop thread, outside the test's task.
    var failures: NIOLockedValueBox<[String]>

    func makeStreamState(_ stream: inout QUICStream<Self>) -> ByteBuffer {
        ByteBuffer()
    }

    mutating func processStreams(_ streams: inout QUICStreamIterator<Self>) {
        let failures = self.failures
        while var visit = streams.next() {
            if !visit.events.contains(.readable) {
                continue
            }
            visit.withStream { stream, buffer in
                reading: while true {
                    switch stream.read(into: &buffer) {
                    case .read:
                        ()
                    case .nothingAvailable:
                        break reading
                    case .endOfStream:
                        // A stream is visited again once it has ended, as it closes.
                        if stream.isSendOpen {
                            stream.write(buffer)
                            do {
                                try stream.flush(fin: true)
                            } catch {
                                failures.withLockedValue { $0.append("flush: \(error)") }
                            }
                        }
                        break reading
                    }
                }
            }
        }
    }
}

/// Succeeds `response` with the first stream's whole response.
@available(anyAppleOS 27, *)
private struct ResponseCollector: QUICStreamConsumer {
    typealias StreamState = ByteBuffer

    var response: EventLoopPromise<ByteBuffer>

    func makeStreamState(_ stream: inout QUICStream<Self>) -> ByteBuffer {
        ByteBuffer()
    }

    mutating func processStreams(_ streams: inout QUICStreamIterator<Self>) {
        let response = self.response
        while var visit = streams.next() {
            if !visit.events.contains(.readable) {
                continue
            }
            visit.withStream { stream, buffer in
                reading: while true {
                    switch stream.read(into: &buffer) {
                    case .read:
                        ()
                    case .nothingAvailable:
                        break reading
                    case .endOfStream:
                        response.succeed(buffer)
                        break reading
                    }
                }
            }
        }
    }
}

/// X.509 authentication for connections that serve a stream consumer, on every pairing of drivers:
/// the server presents a chain, which the client verifies asynchronously through an ``AsyncVerifier``.
@Suite(.timeLimit(.minutes(1)))
struct StreamConsumerCertificateTests {
    /// Where the client's verifier hands its result to the connection.
    enum Delivery: CaseIterable, CustomTestStringConvertible {
        /// On the connection's event loop, which the verifier hops to.
        case onTheEventLoop
        /// On the verifier's own thread, from which the connection hops to its event loop.
        case onAnotherThread

        var testDescription: String {
            switch self {
            case .onTheEventLoop: return "result on the event loop"
            case .onAnotherThread: return "result on another thread"
            }
        }
    }

    /// What a test saw of the connections it made.
    @available(anyAppleOS 27, *)
    private final class Observed: Sendable {
        let serverFailures = NIOLockedValueBox<[String]>([])
        let serverDrivers = NIOLockedValueBox<[QUICConnectionDriver?]>([])
        let clientDrivers = NIOLockedValueBox<[QUICConnectionDriver?]>([])
    }

    /// A client's UDP channel, and the response its first stream gets.
    @available(anyAppleOS 27, *)
    private struct Client {
        var channel: any Channel
        var response: EventLoopPromise<ByteBuffer>
    }

    private struct TimedOut: Error {}

    /// A promise that fails with ``TimedOut`` unless it's completed within `timeout`.
    private static func makePromise<Value>(of: Value.Type, timeout: TimeAmount) -> EventLoopPromise<Value> {
        let eventLoop = MultiThreadedEventLoopGroup.singleton.any()
        let promise = eventLoop.makePromise(of: Value.self)
        eventLoop.scheduleTask(in: timeout) { promise.fail(TimedOut()) }
        return promise
    }

    /// Runs `body` with a server that presents `certificates`' chain, and closes it on every path.
    @available(anyAppleOS 27, *)
    private static func withServer<Result>(
        certificates: TestCertificates,
        driver: QUICConnectionDriver,
        observed: Observed,
        _ body: (_ server: any Channel) async throws -> Result
    ) async throws -> Result {
        // The handler takes the chain from the authenticator, not from files.
        let configuration = QUICConfiguration.forServer(
            serverName: certificates.leafName,
            authenticationConfiguration: .x509Certificates(certificateChainFilePath: "", privateKeyFilePath: ""),
            applicationProtocols: ["echo"]
        )
        let authenticator = try Authenticator(
            certificates: [certificates.leafCert, certificates.intermediateCert],
            privateKey: certificates.leafKey
        )
        let server = try await DatagramBootstrap(group: MultiThreadedEventLoopGroup.singleton)
            .bind(host: "127.0.0.1", port: 0)
            .flatMapThrowing { channel in
                let handler = QUICHandler<EchoServer>(
                    channel: channel,
                    quicConfiguration: configuration,
                    asyncVerifier: nil,
                    authenticator: authenticator,
                    logger: Logger(label: "Server"),
                    makeConsumer: { connection in
                        #if DEBUG
                        let driver = (connection.channel as? QUICConnectionChannel<EchoServer>)?._forTesting_driver
                        observed.serverDrivers.withLockedValue { $0.append(driver) }
                        #endif
                        return EchoServer(failures: observed.serverFailures)
                    }
                )
                handler.connectionDriver = driver
                try channel.pipeline.syncOperations.addHandler(handler)
                return channel
            }
            .get()

        do {
            let result = try await body(server)
            try await server.close()
            return result
        } catch {
            try? await server.close()
            throw error
        }
    }

    /// Runs `body` with a client whose connections trust only `trustRoot`, and closes it on every
    /// path.
    ///
    /// - Parameter released: Succeeded once the driver of a standalone client connection is
    ///   released, or `nil`.
    @available(anyAppleOS 27, *)
    private static func withClient<Result>(
        trustRoot: Certificate,
        delivery: Delivery,
        driver: QUICConnectionDriver,
        observed: Observed,
        released: EventLoopPromise<Void>?,
        _ body: (_ client: Client) async throws -> Result
    ) async throws -> Result {
        let response = Self.makePromise(of: ByteBuffer.self, timeout: .seconds(10))
        let configuration = QUICConfiguration.forClient(
            verificationConfiguration: .x509Certificates(trustRootsFilePath: nil),
            applicationProtocols: ["echo"]
        )
        let channel = try await DatagramBootstrap(group: MultiThreadedEventLoopGroup.singleton)
            .bind(host: "127.0.0.1", port: 0)
            .flatMapThrowing { channel in
                let verifierEventLoop: (any EventLoop)?
                switch delivery {
                case .onTheEventLoop:
                    verifierEventLoop = channel.eventLoop
                case .onAnotherThread:
                    verifierEventLoop = nil
                }
                let handler = QUICHandler<ResponseCollector>(
                    channel: channel,
                    quicConfiguration: configuration,
                    asyncVerifier: try AsyncVerifier(trustRoots: [trustRoot], eventLoop: verifierEventLoop),
                    authenticator: nil,
                    logger: Logger(label: "Client"),
                    makeConsumer: { connection in
                        #if DEBUG
                        let channel = connection.channel as? QUICConnectionChannel<ResponseCollector>
                        observed.clientDrivers.withLockedValue { $0.append(channel?._forTesting_driver) }
                        if let released {
                            channel?._forTesting_standaloneDriver?._forTesting_onDeinit = { released.succeed() }
                        }
                        #endif
                        return ResponseCollector(response: response)
                    }
                )
                handler.connectionDriver = driver
                try channel.pipeline.syncOperations.addHandler(handler)
                return channel
            }
            .get()

        do {
            let result = try await body(Client(channel: channel, response: response))
            try await channel.close()
            return result
        } catch {
            try? await channel.close()
            throw error
        }
    }

    /// Connects `client` to `server`, sends `request` and returns the response.
    ///
    /// - Throws: The connection's error if the handshake fails.
    @available(anyAppleOS 27, *)
    private static func echo(
        _ request: String,
        from client: Client,
        to server: any Channel,
        serverName: String
    ) async throws -> String {
        let remoteAddress = try #require(server.localAddress)
        let connection = try await client.channel.pipeline.handler(type: QUICHandler<ResponseCollector>.self)
            .flatMap { $0.createOutboundConnection(serverName: serverName, remoteAddress: remoteAddress) }
            .get()
        _ = try await connection.withStreams { streams in
            let handle = try streams.open(.clientInitiatedBidirectional, state: ByteBuffer())
            try streams.withStream(handle: handle) { stream, _ in
                stream.write(ByteBuffer(string: request))
                try stream.flush(fin: true)
            }
        }.get()

        return String(buffer: try await client.response.futureResult.get())
    }

    #if DEBUG
    @available(anyAppleOS 27, *)
    private static func expectDrivers(_ drivers: DriverPairing, observed: Observed) {
        let serverDrivers = observed.serverDrivers.withLockedValue { $0 }
        let clientDrivers = observed.clientDrivers.withLockedValue { $0 }
        #expect(!serverDrivers.isEmpty && serverDrivers.allSatisfy { $0 == drivers.server })
        #expect(clientDrivers == [drivers.client])
    }
    #endif

    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all, Delivery.allCases)
    func aVerifiedServerEchoes(drivers: DriverPairing, delivery: Delivery) async throws {
        let certificates = try TestCertificates()
        let observed = Observed()

        let response = try await Self.withServer(
            certificates: certificates,
            driver: drivers.server,
            observed: observed
        ) { server in
            try await Self.withClient(
                trustRoot: certificates.rootCert,
                delivery: delivery,
                driver: drivers.client,
                observed: observed,
                released: nil
            ) { client in
                try await Self.echo("ping", from: client, to: server, serverName: certificates.leafName)
            }
        }

        #expect(response == "ping")
        let serverFailures = observed.serverFailures.withLockedValue { $0 }
        #expect(serverFailures.isEmpty, "\(serverFailures)")
        #if DEBUG
        Self.expectDrivers(drivers, observed: observed)
        #endif
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all, Delivery.allCases)
    func aServerWithAnUntrustedChainIsRejected(drivers: DriverPairing, delivery: Delivery) async throws {
        let certificates = try TestCertificates()
        let otherRoot = try TestCertificates().rootCert
        let observed = Observed()

        // The client's verifier rejects the chain, which fails the handshake with a TLS alert
        // (RFC 9001 Section 4.8), and so the connection attempt.
        let error = try await Self.withServer(
            certificates: certificates,
            driver: drivers.server,
            observed: observed
        ) { server in
            try await Self.withClient(
                trustRoot: otherRoot,
                delivery: delivery,
                driver: drivers.client,
                observed: observed,
                released: nil
            ) { client in
                await #expect(throws: QUICConnectionError.self) {
                    try await Self.echo("ping", from: client, to: server, serverName: certificates.leafName)
                }
            }
        }

        // A CRYPTO_ERROR (RFC 9000 Section 20.1), not some other failure such as a timeout.
        #expect(error?.isApplication == false)
        #expect(error.map { (0x100...0x1ff).contains($0.code) } == true, "\(String(describing: error))")
        #if DEBUG
        Self.expectDrivers(drivers, observed: observed)
        #endif
    }

    #if DEBUG  // `_forTesting_standaloneDriver` is debug only.
    /// Nothing keeps a connection whose verification failed alive, not the verification's result
    /// and the turn it asks the driver for, and not its handler: the client's UDP channel stays open
    /// until the driver is released.
    @available(anyAppleOS 27, *)
    @Test(arguments: Delivery.allCases)
    func aConnectionWhoseVerificationFailedIsReleased(delivery: Delivery) async throws {
        let certificates = try TestCertificates()
        let otherRoot = try TestCertificates().rootCert
        let observed = Observed()
        let released = Self.makePromise(of: Void.self, timeout: .seconds(10))

        try await Self.withServer(certificates: certificates, driver: .standalone, observed: observed) { server in
            try await Self.withClient(
                trustRoot: otherRoot,
                delivery: delivery,
                driver: .standalone,
                observed: observed,
                released: released
            ) { client in
                await #expect(throws: QUICConnectionError.self) {
                    try await Self.echo("ping", from: client, to: server, serverName: certificates.leafName)
                }
                Self.expectDrivers(DriverPairing(client: .standalone, server: .standalone), observed: observed)
                try await released.futureResult.get()
            }
        }
    }
    #endif
}
