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

import DequeModule
import Logging
import NIOCore
import NIOQUICHelpers
@_spi(Essentials) @_spi(ProtocolProvider) import SwiftNetwork
@_spi(SwiftTLSOptions) @_spi(SwiftTLSProtocol) import SwiftTLS
import Synchronization

/// A QUIC connection driven through SwiftNetwork's `StandaloneQUICConnection`.
///
/// The connection is a value this driver owns. Nothing else schedules for it: the driver hands it
/// datagrams and the time, runs what it asks for (`turn`) on the next tick and its timers when they
/// fire, takes its events and its output, and arms one timer for the deadline it wants. Streams run
/// on the connection's stream table, whose standalone backend calls into the driver, or, without a
/// table, as stream channels (``StandaloneStreamChannel``).
///
/// Every call into the connection is followed by ``afterCall()``, except the start of a read loop's
/// batch, which only marks the connection. Taking the connection's events only
/// updates NIOQUIC's state: what the channel and the stream channels are told runs once they're
/// taken, and the consumer runs from the table's visits. So code that calls back into the connection
/// finds its events taken straight away.
@available(anyAppleOS 27, *)
final class StandaloneQUICDriver<Consumer: QUICStreamConsumer & ~Copyable> {
    /// The QUIC connection. Released with the driver, which detaches everything it holds.
    private var connection: StandaloneQUICConnection
    /// The connection's clock, timers, asyncs and events.
    private let environment: StandaloneEnvironment

    let role: Role
    let localAddress: SocketAddress
    /// The address of the peer, as the connection channel reports it.
    let remoteAddress: SendableAddress
    /// The peer's address as SwiftNetwork compares it, which ignores IPv6 flow information and scope
    /// IDs, unlike `SocketAddress`.
    private let remoteEndpointType: AddressEndpoint.AddressEndpointType

    private let eventLoop: any EventLoop
    private var logger: Logger

    /// The connection's stream table, which the driver creates with itself as its backend, if its
    /// streams run on one.
    private(set) var streamTable: QUICStreamTable<Consumer>?

    /// The stream channels, by flow, while they're attached to their flows. Only a connection without
    /// a stream table has stream channels.
    private var streamChannelsByFlow: [StandaloneFlowID: StandaloneStreamChannel]
    /// The stream channels that detached from their flows since the driver last took the
    /// connection's events. The flow's disconnect still closes each, as on the SwiftNetwork stack,
    /// where a handler gets the disconnect its flow queued before it detached.
    private var detachedStreamChannels: [StandaloneFlowID: StandaloneStreamChannel]
    /// The stream channels whose streams connected, until their close completes:
    /// ``closeAllStreams()`` closes them, and ``quiesceStreams()`` tells them the connection closes.
    private var openStreamChannels: [QUICStreamID: StandaloneStreamChannel]
    /// What the stream channels the local peer opened wait for as they connect, by flow: the call
    /// that hands them to the connection channel.
    private var pendingOutboundStreams: [StandaloneFlowID: StandaloneOutboundStreamReady]
    /// Whether the connection has gone away, so that it takes no new stream channels.
    private var areStreamChannelsClosed: Bool

    /// The channel, until it has gone inactive.
    private var channelView: QUICConnectionChannel<Consumer>.ConnectionView?
    /// Whether the channel has gone inactive. Stream channels may still close after that, so what
    /// they're told is delivered still.
    private var hasDroppedChannel: Bool

    /// The connection's lifecycle as the channel sees it: when a close is local, and which error
    /// the channel reports.
    private var connectionStateMachine = QUICConnectionStateMachine()

    /// The connection IDs that route the peer's packets to the connection.
    private var sourceConnectionIDs: QUICSourceConnectionIDs
    /// Derives the stateless reset token announced with each connection ID.
    private let statelessResetTokenGenerator: any QUICStatelessResetToken.Generator

    /// Where outbound datagrams are built, and their buffers recycled.
    private let framePool: FramePool
    /// Groups the outbound datagrams into runs for the transport.
    private var coalescer: GSOCoalescer

    /// Datagrams received in the current read loop, handed to the connection when it ends.
    private var inbound: FrameArray

    /// The connection's datagram (RFC 9221) flow, opened with the connection, until it disconnects.
    private var datagramFlow: StandaloneFlowID?
    /// Whether the datagram flow has connected, so that it takes datagrams.
    private var isDatagramFlowConnected: Bool
    /// Datagrams written and not yet handed to the connection.
    private var outboundDatagrams: FrameArray
    /// How many of `outboundDatagrams`, from the first, were flushed: they go out once the datagram
    /// flow has connected.
    private var flushedDatagramCount: Int

    /// Whether a read loop is in progress: the connection batches its output, which goes out when
    /// the loop ends.
    private var inReadLoop: Bool
    /// Whether the read loop in progress moved the connection's clock as it handed over its
    /// datagrams: calls made since use that time.
    private var readLoopMovedClock: Bool
    /// Whether an output drain is scheduled for the next loop tick.
    private var drainScheduled: Bool
    /// Whether the connection queued output since the last drain.
    private var outputReady: Bool

    /// Whether the driver is taking the connection's events; a call made meanwhile leaves its
    /// events for the loop in progress.
    private var isProcessingEvents: Bool
    /// How many stream channel calls are in progress. The connection's events wait until the
    /// outermost returns, as on the SwiftNetwork stack: a stream channel isn't told what its own call
    /// caused while it makes it, say the disconnect that reading a stream's FIN can cause.
    private var streamChannelCallDepth: Int
    /// What the channel is told, queued while the driver takes the connection's events, and kept
    /// until the channel exists.
    private var channelDeliveries: Deque<StandaloneChannelDelivery>

    /// The connection's timer: when it's armed for, and its handle.
    private var timer: (deadline: NIODeadline, callback: NIOScheduledCallback)?

    /// Gives the connection the turns it asks for, on the next tick: to run what a call queued to
    /// run later, say its next burst of packets, or what another thread queued.
    private let wakeup: Wakeup

    #if DEBUG
    /// Runs when the driver is released, so tests can check nothing keeps it alive.
    var _forTesting_onDeinit: (() -> Void)?
    #endif

    deinit {
        // `dropChannelReferences()` finalized them if the channel was made: a frame traps if it's
        // released unfinalized.
        self.inbound.finalizeAllFramesAsFailed()
        self.outboundDatagrams.finalizeAllFramesAsFailed()
        self.coalescer.finalizeAllFramesAsFailed()
        #if DEBUG
        self._forTesting_onDeinit?()
        #endif
    }

    private init(
        connection: consuming StandaloneQUICConnection,
        role: Role,
        sourceConnectionID: QUICConnectionID,
        statelessResetTokenGenerator: any QUICStatelessResetToken.Generator,
        localAddress: SocketAddress,
        remoteAddress: SocketAddress,
        framePool: FramePool,
        maxSegments: Int,
        eventLoop: any EventLoop,
        logger: Logger
    ) {
        self.environment = connection.environment
        self.connection = connection
        self.role = role
        self.localAddress = localAddress
        self.remoteAddress = SendableAddress(remoteAddress)
        self.remoteEndpointType = remoteAddress.addressEndpointType
        self.eventLoop = eventLoop
        self.logger = logger
        self.streamTable = nil
        self.streamChannelsByFlow = [:]
        self.detachedStreamChannels = [:]
        self.openStreamChannels = [:]
        self.pendingOutboundStreams = [:]
        self.areStreamChannelsClosed = false
        self.hasDroppedChannel = false
        self.channelView = nil
        self.sourceConnectionIDs = QUICSourceConnectionIDs(initial: sourceConnectionID)
        self.statelessResetTokenGenerator = statelessResetTokenGenerator
        self.framePool = framePool
        self.coalescer = GSOCoalescer(remoteAddress: remoteAddress, framePool: framePool, maxSegments: maxSegments)
        self.inbound = FrameArray(capacity: 16)
        self.datagramFlow = nil
        self.isDatagramFlowConnected = false
        self.outboundDatagrams = FrameArray()
        self.flushedDatagramCount = 0
        self.inReadLoop = false
        self.readLoopMovedClock = false
        self.drainScheduled = false
        self.outputReady = false
        self.isProcessingEvents = false
        self.streamChannelCallDepth = 0
        self.channelDeliveries = []
        self.timer = nil
        self.wakeup = Wakeup(eventLoop: eventLoop)
    }

    // MARK: - Creation

    /// Creates a client connection, and starts its handshake.
    ///
    /// - Parameters:
    ///   - configuration: The connection's configuration.
    ///   - sourceConnectionID: The client's source connection ID.
    ///   - statelessResetTokenGenerator: Derives the stateless reset tokens announced with new
    ///     connection IDs.
    ///   - serverName: The server name the server's certificate is verified for.
    ///   - asyncVerifier: Verifies the server's identity when using X.509 authentication.
    ///   - localAddress: The address the connection sends from.
    ///   - remoteAddress: The address of the server.
    ///   - eventLoop: The event loop the connection runs on.
    ///   - logger: The connection's logger.
    ///   - usesStreamTable: Whether the connection's streams run on a stream table, rather than as
    ///     stream channels.
    static func client(
        configuration: QUICConfiguration,
        sourceConnectionID: QUICConnectionID,
        statelessResetTokenGenerator: any QUICStatelessResetToken.Generator,
        serverName: String?,
        asyncVerifier: AsyncVerifier?,
        localAddress: SocketAddress,
        remoteAddress: SocketAddress,
        eventLoop: any EventLoop,
        logger: Logger,
        usesStreamTable: Bool
    ) throws -> StandaloneQUICDriver<Consumer> {
        guard let serverName else {
            throw QUICError.tlsConfigurationIncomplete
        }
        let options = try QUICStreamProtocol.options(from: configuration)
        // 'forceVersionNegotiation' is client-only.
        options.connectionOptions.forceVersionNegotiation = configuration.forceVersionNegotiation
        options.tlsOptions = try .clientOptions(
            from: configuration,
            asyncVerifier: asyncVerifier,
            serverName: serverName
        )
        return try Self.make(
            options: options,
            configuration: configuration,
            role: .client,
            sourceConnectionID: sourceConnectionID,
            statelessResetTokenGenerator: statelessResetTokenGenerator,
            statelessResetToken: nil,
            localAddress: localAddress,
            remoteAddress: remoteAddress,
            eventLoop: eventLoop,
            logger: logger,
            usesStreamTable: usesStreamTable
        )
    }

    /// Creates a server connection for a client's Initial.
    ///
    /// - Parameters:
    ///   - configuration: The connection's configuration.
    ///   - sourceConnectionID: The server's source connection ID.
    ///   - statelessResetTokenGenerator: Derives the stateless reset tokens sent with the connection
    ///     ID and announced with new ones.
    ///   - authenticator: Verifies the client's identity, if the server asks for one.
    ///   - localAddress: The address the connection sends from.
    ///   - remoteAddress: The address of the client.
    ///   - eventLoop: The event loop the connection runs on.
    ///   - logger: The connection's logger.
    ///   - usesStreamTable: Whether the connection's streams run on a stream table, rather than as
    ///     stream channels.
    static func server(
        configuration: QUICConfiguration,
        sourceConnectionID: QUICConnectionID,
        statelessResetTokenGenerator: any QUICStatelessResetToken.Generator,
        authenticator: Authenticator?,
        localAddress: SocketAddress,
        remoteAddress: SocketAddress,
        eventLoop: any EventLoop,
        logger: Logger,
        usesStreamTable: Bool
    ) throws -> StandaloneQUICDriver<Consumer> {
        guard let authConfig = configuration.authenticationConfiguration else {
            // Either keys for raw public key authentication or certificates are required.
            throw QUICError.tlsConfigurationIncomplete
        }
        guard let serverName = configuration.serverName else {
            throw QUICError.tlsConfigurationIncomplete
        }
        let options = try QUICStreamProtocol.options(from: configuration)
        // 'retry' is a server-only option.
        options.connectionOptions.retry = configuration.sendRetry
        options.tlsOptions = try .serverOptions(
            from: configuration,
            authConfig: authConfig,
            authenticator: authenticator,
            serverName: serverName
        )
        // The token for the handshake connection ID. Only a server transmits it, and zero-length
        // connection IDs have no token to derive.
        let statelessResetToken =
            sourceConnectionID.length > 0
            ? statelessResetTokenGenerator.token(for: sourceConnectionID).token : nil
        return try Self.make(
            options: options,
            configuration: configuration,
            role: .server,
            sourceConnectionID: sourceConnectionID,
            statelessResetTokenGenerator: statelessResetTokenGenerator,
            statelessResetToken: statelessResetToken,
            localAddress: localAddress,
            remoteAddress: remoteAddress,
            eventLoop: eventLoop,
            logger: logger,
            usesStreamTable: usesStreamTable
        )
    }

    private static func make(
        options: ProtocolOptions<QUICStreamProtocol>,
        configuration: QUICConfiguration,
        role: Role,
        sourceConnectionID: QUICConnectionID,
        statelessResetTokenGenerator: any QUICStatelessResetToken.Generator,
        statelessResetToken: SwiftNetwork.QUICStatelessResetToken?,
        localAddress: SocketAddress,
        remoteAddress: SocketAddress,
        eventLoop: any EventLoop,
        logger: Logger,
        usesStreamTable: Bool
    ) throws -> StandaloneQUICDriver<Consumer> {
        // '!' is okay: `options(from:)` throws if this isn't set.
        let perProtocolOptions = options.perProtocolOptions!
        // The handler routes the connection IDs it issues itself.
        perProtocolOptions.quicConnectionOptions.disableAutomaticNewConnectionIDs = true
        if let statelessResetToken {
            perProtocolOptions.quicConnectionOptions.initialStatelessResetToken = statelessResetToken
        }
        sourceConnectionID.withUnsafeBufferPointer { bufferPointer in
            perProtocolOptions.quicConnectionOptions.sourceConnectionID = Array(bufferPointer)
        }

        let environment = StandaloneEnvironment(
            identifier: "swift-nio-quic-standalone-\(role.description)",
            now: Self.instant(for: eventLoop.now)
        )
        // The link builds no frame larger than this, and an Initial fills a frame of the initial
        // packet size.
        environment.maximumOutputSize = max(1500, configuration.initialPacketSize.size(forClientInitial: nil))

        #if os(Linux) || os(Android)
        let framePool = FramePool.makePool(forGSO: true)
        let maxSegments = 64
        #else
        let framePool = FramePool.makePool(forGSO: false)
        let maxSegments = 1
        #endif
        environment.setOutputFrameProvider { size in
            framePool.takeOrCreateFrame(minimumSize: size)
        }

        let connection = try StandaloneQUICConnection(
            options: options,
            isServer: role == .server,
            local: localAddress.toEndpoint(),
            remote: remoteAddress.toEndpoint(),
            environment: environment,
            // A flow is released when its slot in the stream table is, which can be after its
            // disconnect: the table reads what the stream left first. A stream channel releases its
            // flow as it detaches.
            releasesFlowsOnDisconnect: false
        )

        let driver = StandaloneQUICDriver(
            connection: connection,
            role: role,
            sourceConnectionID: sourceConnectionID,
            statelessResetTokenGenerator: statelessResetTokenGenerator,
            localAddress: localAddress,
            remoteAddress: remoteAddress,
            framePool: framePool,
            maxSegments: maxSegments,
            eventLoop: eventLoop,
            logger: logger
        )
        if usesStreamTable {
            driver.streamTable = QUICStreamTable(role: role, driver: driver)
        }
        // The wake-up reaches the driver once the channel exists, see `setDriver(_:)`.
        environment.scheduler.onWorkAvailable = { [wakeup = driver.wakeup] in
            wakeup.request()
        }

        if let keepAliveInterval = configuration.keepAliveInterval {
            // The connection keeps the interval until it connects. Zero turns keep-alives off. A
            // negative interval would rearm the keep-alive timer at once, without end, so it turns
            // them off too, as on the SwiftNetwork stack.
            let metadata = driver.connection.getConnectionMetadata()?.connectionMetadata
            metadata?.setKeepalive(keepAlive: NetworkDuration(duration: max(keepAliveInterval, .zero)))
        }

        driver.advanceClock()
        driver.connection.connect()
        driver.openDatagramFlow()
        driver.afterCall()
        return driver
    }

    // MARK: - Clock

    /// The connection's time for an event loop deadline. Offset by a nanosecond, as standalone time
    /// must be greater than zero, and embedded event loops start at zero.
    private static func instant(for deadline: NIODeadline) -> NetworkClock.Instant {
        let nanoseconds = Int64(clamping: deadline.uptimeNanoseconds)
        return .zero + .nanoseconds(nanoseconds == .max ? nanoseconds : nanoseconds + 1)
    }

    /// The event loop deadline for a connection time. See ``instant(for:)``.
    private static func deadline(for instant: NetworkClock.Instant) -> NIODeadline {
        let nanoseconds = NetworkClock.Instant.zero.duration(to: instant).nanoseconds
        return .uptimeNanoseconds(UInt64(max(0, nanoseconds - 1)))
    }

    /// Moves the connection's clock to the event loop's time, so that it samples the time its input
    /// arrived at.
    private func advanceClock() {
        self.environment.scheduler.advance(to: Self.instant(for: self.eventLoop.now))
    }

    /// Moves the connection's clock for a call, unless the read loop in progress has. A read loop
    /// moves it as it hands the connection its datagrams, and again as it ends, before the
    /// connection sends what the loop batched: calls made in between use that time.
    ///
    /// A call made before the loop hands its datagrams over moves the clock itself: the connection's
    /// clock is where its last call left it, which may be long ago. Such a call comes from another
    /// connection's read loop on the same handler, since the handler ends those one by one.
    private func advanceClockForCall() {
        if self.readLoopMovedClock {
            return
        }
        self.advanceClock()
    }

    // MARK: - Driving

    /// Takes the connection's events, and re-arms the timer outside a read loop.
    ///
    /// What the call asked to run later waits for the next tick, through the wake-up, as on the
    /// SwiftNetwork stack: the connection ends a burst of packets that way, so that they're sent, and
    /// ACKs read, before it builds the next. Timers that are due fire from the driver's timer.
    ///
    /// When the connection queued output outside a read loop, a drain is scheduled: a read loop drains
    /// when it ends.
    private func afterCall() {
        self.processEvents()
        if !self.inReadLoop {
            // A read loop re-arms the timer once, as it ends.
            self.rescheduleTimer()
        }
        self.scheduleOutputDrainIfNeeded()
    }

    private func scheduleOutputDrainIfNeeded() {
        if self.inReadLoop || self.drainScheduled || !self.outputReady {
            return
        }
        guard let channelView = self.channelView else {
            return
        }
        self.drainScheduled = true
        channelView.drainOutbound()
    }

    /// The connection asked for a turn, possibly from another thread.
    fileprivate func workAvailable() {
        if !self.environment.needsAsync {
            return  // A turn since the request already ran the work.
        }
        // A call outside a read loop asks for the turn while it runs, before it schedules the drain
        // of its output: the drain comes after this. Send the output first, as on the SwiftNetwork
        // stack, since the turn may build the next burst.
        self.drainAndReconcileIfNeeded(after: .nothingDelivered)
        if self.channelView == nil {
            return  // The drain closed the channel.
        }
        self.wakeup.holdingRequests {
            self.advanceClock()
            self.environment.turn()
        } hasWork: {
            self.environment.needsAsync
        }
        let outcome = self.processEvents()
        self.rescheduleTimer()
        self.drainAndReconcileIfNeeded(after: outcome)
    }

    private func rescheduleTimer() {
        if self.hasDroppedChannel {
            // The driver no longer drives the connection: a stream channel's late call mustn't
            // re-arm the timer, which would keep the driver alive.
            return
        }
        guard let next = self.environment.nextTimerDeadline else {
            return
        }
        let deadline = Self.deadline(for: next)
        if let timer = self.timer, timer.deadline <= deadline {
            // A timer that fires no later than needed is enough: if it fires early, it re-arms.
            return
        }
        self.timer?.callback.cancel()
        self.timer = nil
        do {
            let callback = try self.eventLoop.assumeIsolatedUnsafeUnchecked().scheduleCallback(
                at: deadline,
                handler: TimerHandler(driver: self)
            )
            self.timer = (deadline, callback)
        } catch {
            // The loop is shutting down.
        }
    }

    fileprivate func timerFired() {
        self.timer = nil
        self.wakeup.holdingRequests {
            self.environment.turn(now: Self.instant(for: self.eventLoop.now))
        } hasWork: {
            self.environment.needsAsync
        }
        let outcome = self.processEvents()
        self.rescheduleTimer()
        self.drainAndReconcileIfNeeded(after: outcome)
    }

    /// Ends a call the event loop made: sends the connection's output, and applies the lifecycle
    /// transition the channel was told about, say a handshake that completed with nothing to send.
    private func drainAndReconcileIfNeeded(after outcome: StandaloneDeliveryOutcome) {
        if self.inReadLoop {
            return  // The read loop drains and reconciles as it ends.
        }
        if self.outputReady || outcome == .delivered {
            self.channelView?.drainOutboundAndReconcileLifecycle()
        }
    }

    // MARK: - Events

    /// Takes the connection's events, then tells the channel what they queued.
    ///
    /// - Returns: Whether the channel was told anything.
    @discardableResult
    private func processEvents() -> StandaloneDeliveryOutcome {
        if self.isProcessingEvents || self.streamChannelCallDepth > 0 {
            return .nothingDelivered
        }
        self.isProcessingEvents = true
        while let event = self.environment.nextEvent() {
            self.handle(event)
        }
        self.closeDetachedStreamChannels()
        self.isProcessingEvents = false

        return self.deliverToChannel()
    }

    /// Tells the channel what taking the connection's events queued, in order. Keeps it while the
    /// channel doesn't exist yet.
    ///
    /// Channel code runs from here, and may call into the connection. Such a call delivers only what
    /// it queued itself before it returns, as `QUICCallouts` does, so a read of many datagrams doesn't
    /// nest one `channelRead` in another.
    ///
    /// - Returns: Whether the channel was told anything.
    private func deliverToChannel() -> StandaloneDeliveryOutcome {
        if self.channelView == nil, !self.hasDroppedChannel {
            return .nothingDelivered  // Kept until the channel exists.
        }
        var outcome = StandaloneDeliveryOutcome.nothingDelivered
        while !self.channelDeliveries.isEmpty {
            var batch = Deque<StandaloneChannelDelivery>()
            swap(&batch, &self.channelDeliveries)
            defer {
                // Keep the storage for the next batch, unless deliveries were queued meanwhile.
                if self.channelDeliveries.isEmpty {
                    swap(&batch, &self.channelDeliveries)
                }
            }
            while let delivery = batch.popFirst() {
                outcome = .delivered
                // What the channel is told goes nowhere once it has gone inactive.
                switch delivery {
                case .handshakeCompleted(let peerMaxDatagramFrameSize):
                    self.channelView?.handshakeCompleted(peerMaxDatagramFrameSize: peerMaxDatagramFrameSize)
                case .closed(let error):
                    self.channelView?.connectionClosed(error: error)
                case .datagramRead(let datagram):
                    self.channelView?.datagramRead(datagram)
                case .datagramError(let error):
                    self.channelView?.datagramError(error)
                case .connectionIDAssociated(let connectionID):
                    self.channelView?.connectionIDAssociated(connectionID)
                case .connectionIDRetired(let connectionID):
                    self.channelView?.connectionIDRetired(connectionID)
                case .streamChannel(let streamChannel, let event):
                    streamChannel.deliver(event)
                case .outboundStream(let onStreamReady, let result):
                    onStreamReady(result)
                }
            }
        }
        return outcome
    }

    private func handle(_ event: StandaloneEvent) {
        switch event {
        case .connected(nil):
            self.connectionConnected()
        case .connected(let flow?) where flow == self.datagramFlow:
            self.datagramFlowConnected()
        case .connected(let flow?):
            if let streamTable = self.streamTable {
                streamTable.standaloneStreamConnected(flow: flow, id: self.streamID(of: flow))
            } else {
                self.streamChannelConnected(flow: flow)
            }
        case .newInboundFlow(let flow, let tag):
            let id = QUICStreamID(rawValue: tag)
            let outcome: StandaloneInboundStreamOutcome
            if let streamTable = self.streamTable {
                outcome = streamTable.standaloneInboundStream(flow: flow, id: id)
            } else {
                outcome = self.inboundStreamChannel(flow: flow, id: id)
            }
            switch outcome {
            case .accepted:
                ()
            case .refused:
                // The table, or the connection's stream channels, have closed.
                self.connection.disconnect(flow: flow, error: nil)
                self.connection.teardown(flow: flow)
            }
        case .inboundDataAvailable(let flow?) where flow == self.datagramFlow:
            self.readDatagrams(from: flow)
        case .inboundDataAvailable(let flow?):
            if let streamTable = self.streamTable {
                streamTable.standaloneStream(flow: flow, events: .readable)
            } else {
                self.withStreamChannel(of: flow) { $0.inboundDataAvailable(in: &$1) }
            }
        case .outboundRoomAvailable(let flow?) where flow == self.datagramFlow:
            ()  // Datagrams aren't flow controlled: the driver sends them as they are flushed.
        case .outboundRoomAvailable(let flow?):
            if let streamTable = self.streamTable {
                streamTable.standaloneStream(flow: flow, events: .writable)
            } else {
                self.withStreamChannel(of: flow) { $0.outboundRoomAvailable(in: &$1) }
            }
        case .inboundAborted(let flow?, let error):
            if let streamTable = self.streamTable {
                streamTable.standalonePeerResetStream(flow: flow, error: error)
            } else {
                self.withStreamChannel(of: flow) { $0.inboundAborted(error: error, in: &$1) }
            }
        case .outboundAborted(let flow?, let error):
            if let streamTable = self.streamTable {
                streamTable.standalonePeerStoppedSending(flow: flow, error: error)
            } else {
                self.withStreamChannel(of: flow) { $0.outboundAborted(error: error, in: &$1) }
            }
        case .disconnected(let flow?, _) where flow == self.datagramFlow:
            // The connection reports its own close; the flow's error adds nothing.
            self.closeDatagramFlow()
        case .disconnected(let flow?, let error):
            if let streamTable = self.streamTable {
                streamTable.standaloneStreamDisconnected(flow: flow, error: error)
            } else {
                self.streamChannelDisconnected(flow: flow, error: error)
            }
        case .disconnected(nil, let error):
            self.connectionDisconnected(error: error)
        case .outboundDataReady:
            self.outputReady = true
        case .network(let event):
            self.handleNetworkEvent(event)
        case .pathRemoved:
            ()  // The driver keeps only the primary path, which the connection never removes.
        case .inboundDataAvailable(nil), .outboundRoomAvailable(nil), .inboundAborted(nil, _),
            .outboundAborted(nil, _):
            ()  // Only flows report these.
        }
    }

    private func connectionConnected() {
        switch self.connectionStateMachine.receiveConnectedEvent() {
        case .logConnectionEstablished:
            self.logger.trace("Connection established")
        case .invalidTransition:
            return
        }
        // The channel sends the datagrams written before the handshake once it knows the peer's size.
        self.channelDeliveries.append(.handshakeCompleted(peerMaxDatagramFrameSize: self.peerMaxDatagramFrameSize()))
        self.announceConnectionIDs()
    }

    /// The peer's advertised `max_datagram_frame_size`, `0` if it accepts no datagrams or the driver
    /// has no datagram flow to send them on.
    private func peerMaxDatagramFrameSize() -> Int {
        if self.datagramFlow == nil {
            return 0
        }
        let metadata = self.connection.getConnectionMetadata()?.connectionMetadata
        return Int(metadata?.remoteMaxDatagramFrameSize ?? 0)
    }

    private func connectionDisconnected(error: NetworkError?) {
        let (stateAction, errorAction) = self.connectionStateMachine.receiveDisconnectedEvent(error: error)
        if let errorAction {
            switch errorAction {
            case .abruptClose:
                _ = self.connectionStateMachine.abruptClose()
            }
        }

        switch stateAction {
        case .beginDraining(let error):
            // The connection has no closing or draining period of its own once it reports this.
            switch self.connectionStateMachine.completeDraining() {
            case .finalizeClosure:
                ()
            case .alreadyClosed:
                ()  // Closed straight away, for instance during the handshake.
            case .notDraining:
                self.logger.warning("Unexpected state when completing draining")
            }
            self.channelDeliveries.append(.closed(error))
            self.tearDownStreamChannels()
        case .completeClosing:
            self.tearDownStreamChannels()
            // The close was local: tell the channel, which may not have initiated it.
            self.channelDeliveries.append(.closed(nil))
        case .alreadyClosing:
            self.logger.trace("Already closing, ignoring disconnected event")
        case .invalidTransition:
            self.logger.warning("Invalid transition on disconnected event")
        }
    }

    // MARK: - Connection IDs

    /// A connection-level event from QUIC. The driver keeps the handler's routing in step with the
    /// connection IDs.
    private func handleNetworkEvent(_ event: NetworkProtocolEvent) {
        guard let quicEvent = event.quicEvent else {
            return
        }
        switch quicEvent {
        case .newInboundConnectionID(let connectionID):
            self.associateConnectionID(QUICConnectionID(connectionID))
        case .retiredInboundConnectionID(let connectionID):
            self.retireConnectionID(QUICConnectionID(connectionID))
        case .newOutboundConnectionID, .retiredOutboundConnectionID, .earlyDataRejected,
            .maxStreamsLimitBidirectionalUpdated, .maxStreamsLimitUnidirectionalUpdated,
            .receivedRemoteTransportParameters, .remoteBidirectionalStreamsBlocked,
            .remoteUnidirectionalStreamsBlocked:
            ()
        case .pathCIDAssigned, .pathChanged, .pathValidated, .pathUnreachable, .pathCurrent:
            ()  // The driver keeps only the primary path.
        }
    }

    /// Announces as many connection IDs as the peer takes, once the handshake completes.
    private func announceConnectionIDs() {
        let peerLimit = self.connection.getConnectionMetadata()?.connectionMetadata?.activeConnectionIDLimit
        switch QUICSourceConnectionIDs.decideCIDAnnouncementCount(
            peerAnnouncedLimit: peerLimit,
            localAnnouncementCap: QUICSourceConnectionIDs.maximumAnnouncedConnectionIDs
        ) {
        case .announce(let count):
            for _ in 0..<count {
                self.announceNewConnectionID()
            }
        case .closeTransportParameterError(let reason):
            self.scheduleClose(error: .transportParameterError, reason: reason)
        }
    }

    /// Announces a new connection ID to the peer, unless the connection's IDs are zero-length.
    private func announceNewConnectionID() {
        guard let channelView = self.channelView else {
            return
        }
        let connectionID = channelView.generateID()
        // Connections with a 0-length connection ID cannot announce new connection IDs.
        if connectionID.length > 0 {
            self.announce(connectionID)
        }
    }

    /// Announces `connectionID` to the peer. The connection reports it back, which associates it.
    private func announce(_ connectionID: QUICConnectionID) {
        let quicEvent = QUICApplicationEvent.announceNewInboundConnectionID(
            SwiftNetwork.QUICConnectionID(connectionID),
            statelessResetToken: self.statelessResetTokenGenerator.token(for: connectionID).token
        )
        self.connection.applicationEvent(ApplicationEvent(quicEvent: quicEvent))
    }

    /// The connection announced `connectionID`: route it to the connection.
    private func associateConnectionID(_ connectionID: QUICConnectionID) {
        guard let channelView = self.channelView else {
            return  // The channel has gone inactive, and its routes with it.
        }
        switch self.sourceConnectionIDs.associate(connectionID, with: channelView) {
        case .associated:
            self.channelDeliveries.append(.connectionIDAssociated(connectionID))
            // The peer may have retired the last ID before this one arrived.
            if let deferredID = self.sourceConnectionIDs.takeDeferredRetirement() {
                self.retireConnectionID(deferredID)
            }
        case .alreadyAssociated:
            self.logger.trace("Connection ID \(connectionID) is already associated with this connection")
        case .reissued:
            self.logger.error("Retired connection ID \(connectionID) was issued again")
            self.scheduleClose(
                error: .protocolViolation,
                reason: "Protocol violation: The same connection ID must not be issued more than once"
            )
        case .rejected:
            self.logger.error("Failed to associate connection ID \(connectionID)")
            self.scheduleClose(
                error: .internalError,
                reason: "Internal server error: Failed to add extra connection ID"
            )
        }
    }

    /// The peer retired `connectionID`: stop routing it to the connection, and announce another.
    private func retireConnectionID(_ connectionID: QUICConnectionID) {
        guard let channelView = self.channelView else {
            return  // The channel has gone inactive, and its routes with it.
        }
        switch self.sourceConnectionIDs.retire(connectionID, with: channelView) {
        case .retired:
            self.channelDeliveries.append(.connectionIDRetired(connectionID))
            self.announceNewConnectionID()
        case .notAssociated:
            self.logger.trace("Connection ID \(connectionID) is not associated with this connection")
        case .deferred:
            self.logger.trace("Retiring connection ID \(connectionID), the only one, once another is associated")
        case .rejected:
            self.logger.error("Failed to retire connection ID \(connectionID)")
            self.scheduleClose(error: .internalError, reason: "Internal server error: Failed to retire connection ID")
        }
    }

    /// Closes the connection on the next loop tick: an event can't close it while the driver takes
    /// the connection's events.
    private func scheduleClose(error: QUICTransportErrorCode, reason: String) {
        self.eventLoop.assumeIsolatedUnsafeUnchecked().execute {
            _ = self.close(isApplicationClose: false, errorCode: error.rawValue, reason: reason)
        }
    }

    /// Announces `connectionID` to the peer, which can then reach the connection with it.
    ///
    /// - Precondition: `connectionID` must be longer than 0 bytes.
    func requestAssociationOfConnectionID(_ connectionID: QUICConnectionID) {
        assert(connectionID.length > 0)
        self.advanceClockForCall()
        self.announce(connectionID)
        self.afterCall()
    }

    /// Retires `connectionID`, which the connection uses to reach the peer.
    func requestRetirementOfConnectionID(_ connectionID: QUICConnectionID) {
        let quicEvent = QUICApplicationEvent.retireOutboundConnectionID(SwiftNetwork.QUICConnectionID(connectionID))
        self.advanceClockForCall()
        self.connection.applicationEvent(ApplicationEvent(quicEvent: quicEvent))
        self.afterCall()
    }

    #if DEBUG
    /// Runs `body` with the connection's source connection IDs, which it may change without telling
    /// the registrar.
    func _forTesting_withSourceConnectionIDs<Value>(_ body: (inout QUICSourceConnectionIDs) -> Value) -> Value {
        body(&self.sourceConnectionIDs)
    }
    #endif

    // MARK: - Channel

    /// Sets the connection channel. Call once the channel exists, before any packet is fed in.
    func setDriver(_ channel: QUICConnectionChannel<Consumer>) {
        self.channelView = channel.connectionView
        // The cycle through the wake-up is broken in `dropChannelReferences()`.
        self.wakeup.target.value = self
        // The cycle through `outOfBandDrain` is broken in `dropChannelReferences()`.
        self.streamTable?.outOfBandDrain = {
            self.channelView?.drainStreams()
        }
        if !self.channelDeliveries.isEmpty {
            // The connection reported something before the channel existed, say a connect that
            // failed straight away. Tell the channel once it's set up.
            self.eventLoop.assumeIsolatedUnsafeUnchecked().execute {
                let outcome = self.deliverToChannel()
                self.drainAndReconcileIfNeeded(after: outcome)
            }
        }
        if self.environment.needsAsync {
            // A wake-up requested before the driver was its target found no one to run the work.
            self.wakeup.request()
        }
    }

    /// Drops every reference the driver holds back to the channel, and stops driving the connection.
    ///
    /// The channel owns the driver; the driver's channel view, its stream table's `outOfBandDrain`,
    /// its timer and its wake-up each hold one back, a cycle that keeps both alive. The channel
    /// calls this once it has gone inactive.
    func dropChannelReferences() {
        self.channelView = nil
        self.hasDroppedChannel = true
        // What the stream channels are told is still delivered: they may close after this.
        self.channelDeliveries.removeAll { delivery in
            switch delivery {
            case .handshakeCompleted, .closed, .datagramRead, .datagramError, .connectionIDAssociated,
                .connectionIDRetired:
                true
            case .streamChannel, .outboundStream:
                false
            }
        }
        // The stream channels each hold the connection channel, and the driver, which holds them.
        for (_, streamChannel) in self.openStreamChannels {
            streamChannel.connectionChannel = nil
        }
        self.openStreamChannels.removeAll()
        self.streamChannelsByFlow.removeAll()
        self.streamTable?.outOfBandDrain = nil
        // The table holds the driver as its backend. `closeAll` normally retired it already.
        self.streamTable?.retireAnchor()
        self.timer?.callback.cancel()
        self.timer = nil
        self.environment.scheduler.onWorkAvailable = nil
        self.wakeup.target.value = nil
        self.environment.setOutputFrameProvider(nil)
        self.inbound.finalizeAllFramesAsFailed()
        // Writes fail from now on, as on the SwiftNetwork stack.
        self.closeDatagramFlow()
        self.coalescer.finalizeAllFramesAsFailed()
    }

    var isTerminating: Bool {
        self.connectionStateMachine.isTerminating
    }

    // MARK: - Datagrams in and out

    /// Queues a datagram from the peer for ``receivePacketsComplete()``.
    ///
    /// - Returns: The number of bytes accepted, `0` if the datagram was dropped.
    @discardableResult
    func receivePacket(_ envelope: AddressedEnvelope<ByteBuffer>) -> Int {
        let remoteAddress = envelope.remoteAddress
        if remoteAddress != self.remoteAddress.value && remoteAddress.addressEndpointType != self.remoteEndpointType {
            // RFC 9000, Section 9: "If a client receives packets from an unknown server address, the
            // client MUST discard these packets." This driver doesn't follow a client to a new
            // address yet either.
            self.logger.trace(
                "Dropping packet from an unknown address",
                metadata: [LoggingKeys.packetRemoteAddress: "\(remoteAddress)"]
            )
            return 0
        }

        if !self.inReadLoop {
            self.inReadLoop = true
            self.streamTable?.inReadLoop = true
            // Batching keeps the connection from building (most) datagrams until the loop ends, so
            // that the loop's writes are packed into as few datagrams as they fit. Starting a batch
            // only marks the connection: there's nothing to take.
            self.connection.applicationEvent(.outboundDataBatchStart)
        }

        var data = envelope.data
        data.withUnsafeMutableReadableBytesWithStorageManagement2 { buffer, owner in
            self.inbound.add(frame: Frame(customBuffer: buffer, owner: owner))
        }
        return envelope.data.readableBytes
    }

    /// Hands the connection every datagram queued since the last call.
    func receivePacketsComplete() {
        if self.inbound.isEmpty {
            return
        }
        self.advanceClock()
        self.readLoopMovedClock = true
        self.connection.receiveFromBelow(path: self.connection.primaryPath, self.inbound.drainArray())
        self.afterCall()
    }

    /// Ends the read loop, which also hands the connection's batched output over to be sent.
    func exitReadLoop() {
        if !self.inReadLoop {
            return
        }
        // The batch ends inside the loop: the loop drains the output as it ends, and the timer is
        // re-armed below.
        self.advanceClock()
        self.connection.applicationEvent(.outboundDataBatchEnd)
        self.afterCall()
        self.inReadLoop = false
        self.readLoopMovedClock = false
        self.streamTable?.inReadLoop = false
        self.rescheduleTimer()
    }

    /// Writes every datagram the connection queued to `transport`.
    func drainPacketsToSend(to transport: some QUICTransport) {
        self.drainScheduled = false
        self.outputReady = false
        self.coalescer.append(frames: self.connection.takeOutbound(path: self.connection.primaryPath))
        while let packet = self.coalescer.next() {
            transport.writeDatagram(packet, promise: nil)
        }
    }

    // MARK: - Closing

    /// Closes the connection.
    ///
    /// The CONNECTION\_CLOSE is queued for ``drainPacketsToSend(to:)``, which the channel calls next.
    ///
    /// - Returns: Whether the close was initiated, `false` if the connection was already closing.
    func close(isApplicationClose: Bool, errorCode: Int64, reason: String) -> Bool {
        if self.connectionStateMachine.isTerminating {
            return false
        }
        // Read before the close: a connection that hasn't completed its handshake goes straight to
        // closed, and its disconnect then tears nothing down.
        let hasEstablishedConnection = self.connectionStateMachine.hasEstablishedConnection
        switch self.connectionStateMachine.initiateClose(
            sendApplicationClose: isApplicationClose,
            errorCode: errorCode,
            reason: reason
        ) {
        case .sendCloseFrame:
            ()
        case .alreadyClosing:
            return false
        }

        let code = UInt64(exactly: errorCode)
        let error: NetworkError?
        if isApplicationClose, let code {
            error = NetworkError(quicApplicationError: code, reason: reason)
        } else if !isApplicationClose, let code, let transportError = QUICTransportError(code, reason) {
            error = NetworkError(quicTransportError: transportError)
        } else {
            // Not an error code QUIC carries, say a negative one: close without one.
            error = nil
        }

        self.advanceClockForCall()
        self.connection.disconnect(error: error)
        if !hasEstablishedConnection {
            self.tearDownStreamChannels()
        }
        self.afterCall()
        return true
    }

    /// Closes every stream channel whose stream connected, and fails the streams still opening.
    ///
    /// A connection with a stream table has none: the table closes its streams.
    ///
    /// - Returns: The stream channels' close futures.
    func closeAllStreams() -> [EventLoopFuture<Void>] {
        // A forced close doesn't wait for the connection's disconnect, which tears them down.
        self.tearDownStreamChannels()
        if self.openStreamChannels.isEmpty {
            return []
        }
        var futures: [EventLoopFuture<Void>] = []
        futures.reserveCapacity(self.openStreamChannels.count)
        for (_, streamChannel) in self.openStreamChannels {
            futures.append(streamChannel.closeFuture)
            StandaloneStreamChannelBackend.withContext(streamChannel) { context in
                streamChannel.stop(detachFromLowerProtocol: true, in: &context)
                streamChannel.closeIfNeeded(in: &context)
            }
        }
        return futures
    }

    /// Tells every stream channel whose stream connected that the connection closes.
    ///
    /// A consumer on a stream table learns it from the table.
    func quiesceStreams() {
        for (_, streamChannel) in self.openStreamChannels {
            streamChannel.pipeline.fireUserInboundEventTriggered(ChannelShouldQuiesceEvent())
        }
    }

    // MARK: - QUIC datagrams

    /// Opens and connects the connection's datagram flow. Call before any packet is fed in, so that
    /// the flow exists before a DATAGRAM frame can arrive.
    ///
    /// The flow is opened whatever `maxDatagramFrameSize` says: zero only means that the peer can't
    /// send datagrams, and this side still sends to a peer that accepts them.
    private func openDatagramFlow() {
        do throws(NetworkError) {
            let flow = try self.connection.openDatagramFlow()
            self.datagramFlow = flow
            self.connection.connect(flow: flow)
        } catch {
            // Without the flow, the channel learns that the peer accepts no datagrams.
            self.logger.error("Failed to open the QUIC datagram flow: \(error)")
        }
    }

    private func datagramFlowConnected() {
        self.isDatagramFlowConnected = true
        // Datagrams flushed before the flow connected.
        self.sendFlushedDatagrams()
    }

    /// Hands every datagram the connection received on `flow` to the channel.
    private func readDatagrams(from flow: StandaloneFlowID) {
        while true {
            let received: FrameArray?
            do throws(NetworkError) {
                received = try self.connection.receiveDatagrams(flow: flow, maximumDatagramCount: .max)
            } catch {
                self.logger.error("Failed to receive QUIC datagrams: \(error)")
                return
            }
            guard case .some(var frames) = consume received, !frames.isEmpty else {
                return
            }
            frames.iterateMutableFrames { frame in
                // The channel's buffer outlives the frame, whose memory the connection reuses.
                if let datagram = frame.span?.withUnsafeBufferPointer({ ByteBuffer(bytes: $0) }) {
                    self.channelDeliveries.append(.datagramRead(datagram))
                }
                frame.finalize(success: true)
                return true
            }
        }
    }

    /// Releases the datagram flow, dropping the datagrams it didn't send. Writes fail from now on.
    private func closeDatagramFlow() {
        guard let flow = self.datagramFlow else {
            return
        }
        if !self.outboundDatagrams.isEmpty {
            self.logger.debug("Dropping \(self.outboundDatagrams.count) unsent datagrams as the datagram flow closes")
            self.outboundDatagrams.finalizeAllFramesAsFailed()
        }
        self.flushedDatagramCount = 0
        self.datagramFlow = nil
        self.isDatagramFlowConnected = false
        self.connection.teardown(flow: flow)
    }

    /// Queues `datagram` for the next ``flushDatagrams()``.
    ///
    /// The connection enforces the size on the wire as it packs the datagram: the peer's
    /// `max_datagram_frame_size` and the path MTU.
    ///
    /// - Returns: `false` if there's no datagram flow to send it on.
    func writeDatagram(_ datagram: ByteBuffer) -> Bool {
        if self.datagramFlow == nil {
            return false
        }
        var datagram = datagram
        datagram.withUnsafeMutableReadableBytesWithStorageManagement2 { buffer, owner in
            self.outboundDatagrams.add(frame: Frame(customBuffer: buffer, owner: owner))
        }
        return true
    }

    /// Hands the datagrams written so far to the connection, once the datagram flow has connected.
    func flushDatagrams() {
        self.flushedDatagramCount = self.outboundDatagrams.count
        if !self.isDatagramFlowConnected || self.flushedDatagramCount == 0 {
            return  // Without a connected flow, they go out as it connects.
        }
        self.advanceClockForCall()
        self.sendFlushedDatagrams()
        self.afterCall()
    }

    private func sendFlushedDatagrams() {
        guard let flow = self.datagramFlow, self.isDatagramFlowConnected, self.flushedDatagramCount > 0 else {
            return
        }
        let datagrams = self.outboundDatagrams.drainArray(maximumFrameCount: self.flushedDatagramCount)
        self.flushedDatagramCount = 0
        do throws(NetworkError) {
            try self.connection.sendDatagrams(flow: flow, datagrams)
        } catch {
            // The connection took the datagrams, which are lost.
            self.logger.error("Failed to send QUIC datagrams: \(error)")
            self.channelDeliveries.append(.datagramError(error))
        }
    }

    // MARK: - Streams

    /// Opens a stream on the connection; it connects with ``connectStream(_:)``.
    func openStream(unidirectional: Bool) throws(NetworkError) -> StandaloneFlowID {
        try self.connection.openStream(unidirectional: unidirectional)
    }

    /// Connects a stream the local peer opened. The stream gets its ID with the `connected` event,
    /// which is taken before this returns if the peer's limits allow the stream now.
    func connectStream(_ flow: StandaloneFlowID) {
        self.advanceClockForCall()
        self.connection.connect(flow: flow)
        self.afterCall()
    }

    /// The stream's ID, once the connection has assigned one.
    private func streamID(of flow: StandaloneFlowID) -> QUICStreamID? {
        let metadata = self.connection.getMetadata(flow: flow) as ProtocolMetadata<QUICProtocol>?
        return metadata?.streamID.map { QUICStreamID(rawValue: $0) }
    }

    /// Takes whatever the connection holds for the stream, or nothing.
    func receiveStreamData(_ flow: StandaloneFlowID) -> FrameArray {
        self.advanceClockForCall()
        let received: FrameArray?
        do throws(NetworkError) {
            received = try self.connection.receiveStreamData(flow: flow, minimumBytes: 1, maximumBytes: .max)
        } catch {
            // Nothing readable: the connection reports what went wrong as a disconnect.
            received = nil
        }
        // Reading may let the connection extend the peer's flow control credit.
        self.afterCall()

        switch consume received {
        case .some(let frames):
            return frames
        case .none:
            return FrameArray()
        }
    }

    /// How many bytes the connection takes for the stream right now.
    func outboundRoomAvailable(_ flow: StandaloneFlowID) -> Int {
        do throws(NetworkError) {
            return try self.connection.outboundRoomAvailable(flow: flow)
        } catch {
            return 0  // Not connected yet, or the send side is finished.
        }
    }

    /// Hands `frames` to the connection for the stream.
    func sendStreamData(_ frames: consuming FrameArray, on flow: StandaloneFlowID) throws(NetworkError) {
        self.advanceClockForCall()
        defer { self.afterCall() }
        try self.connection.sendStreamData(flow: flow, frames, early: false)
    }

    /// Aborts the stream's receive side, which sends STOP\_SENDING.
    func abortInbound(_ flow: StandaloneFlowID, error: NetworkError?) throws(NetworkError) {
        self.advanceClockForCall()
        defer { self.afterCall() }
        try self.connection.abortInbound(flow: flow, error: error)
    }

    /// Aborts the stream's send side, which sends RESET\_STREAM.
    func abortOutbound(_ flow: StandaloneFlowID, error: NetworkError?) throws(NetworkError) {
        self.advanceClockForCall()
        defer { self.afterCall() }
        try self.connection.abortOutbound(flow: flow, error: error)
    }

    /// Disconnects the stream and releases its flow, after which it takes no calls.
    func closeStream(_ flow: StandaloneFlowID, error: NetworkError?) {
        self.advanceClockForCall()
        self.connection.disconnect(flow: flow, error: error)
        self.connection.teardown(flow: flow)
        self.afterCall()
    }

    /// Disconnects the streams and releases their flows, after which they take no calls.
    func closeStreams(_ flows: [StandaloneFlowID], error: NetworkError?) {
        if flows.isEmpty {
            return
        }
        self.advanceClockForCall()
        for flow in flows {
            self.connection.disconnect(flow: flow, error: error)
            self.connection.teardown(flow: flow)
        }
        self.afterCall()
    }
}

// MARK: - Stream channels

@available(anyAppleOS 27, *)
extension StandaloneQUICDriver where Consumer: ~Copyable {
    /// Opens a stream for a stream channel. `onStreamReady` gets the channel once the stream
    /// connected, which is before this returns if the peer's limits allow the stream now.
    ///
    /// - Throws: If the connection has gone away, or `type` is a stream the peer opens.
    func createOutboundStream(
        type: QUICStreamType,
        connectionChannel: any Channel,
        onStreamReady: @escaping StandaloneOutboundStreamReady
    ) throws {
        if self.areStreamChannelsClosed {
            throw ChannelError.ioOnClosedChannel
        }
        switch (type, self.role) {
        case (.clientInitiatedBidirectional, .client), (.clientInitiatedUnidirectional, .client),
            (.serverInitiatedBidirectional, .server), (.serverInitiatedUnidirectional, .server):
            ()
        case (.clientInitiatedBidirectional, .server), (.clientInitiatedUnidirectional, .server),
            (.serverInitiatedBidirectional, .client), (.serverInitiatedUnidirectional, .client):
            throw QUICError.invalidStreamTypeForRole
        }

        let flow = try self.openStream(unidirectional: type.isUnidirectional)
        let streamChannel = self.makeStreamChannel(flow: flow, id: nil, connectionChannel: connectionChannel)
        self.pendingOutboundStreams[flow] = onStreamReady
        StandaloneStreamChannelBackend.withContext(streamChannel) { context in
            streamChannel.start(in: &context)
        }
    }

    /// The driver as its stream channels hold it. A connection without a stream table belongs to a
    /// `QUICHandler<QUICStreamChannels>`, the only handler without a consumer, so stream channels'
    /// code is specialized for that driver rather than generic over the consumer.
    private var streamChannelDriver: StandaloneQUICDriver<QUICStreamChannels> {
        guard let driver = self as? StandaloneQUICDriver<QUICStreamChannels> else {
            preconditionFailure("Stream channels on a connection whose consumer is \(Consumer.self)")
        }
        return driver
    }

    private func makeStreamChannel(
        flow: StandaloneFlowID,
        id: QUICStreamID?,
        connectionChannel: (any Channel)?
    ) -> StandaloneStreamChannel {
        let streamChannel = StandaloneStreamChannel(
            role: self.role,
            streamID: id,
            logger: self.logger,
            remoteAddress: self.remoteAddress,
            localAddress: self.localAddress,
            connectionChannel: connectionChannel,
            eventLoop: self.eventLoop,
            backend: StandaloneStreamChannelBackend(driver: self.streamChannelDriver, flow: flow)
        )
        self.streamChannelsByFlow[flow] = streamChannel
        return streamChannel
    }

    /// The peer opened a stream: its stream channel goes to the connection channel, which runs its
    /// initializer as the read loop ends.
    ///
    /// - Returns: Whether the stream was taken: it's refused once the connection has gone away.
    private func inboundStreamChannel(flow: StandaloneFlowID, id: QUICStreamID) -> StandaloneInboundStreamOutcome {
        if self.areStreamChannelsClosed {
            return .refused
        }
        guard let channelView = self.channelView else {
            return .refused
        }
        let streamChannel = self.makeStreamChannel(flow: flow, id: id, connectionChannel: channelView.channel)
        // A stream the peer opened is connected as it's reported.
        self.streamChannelOpened(streamChannel, id: id)
        var context = StandaloneStreamChannelBackend.Context()
        streamChannel.connected(streamID: id, in: &context)
        // Only queues it: the initializer runs once its `channelActive` was delivered.
        channelView.newInboundStream(id: id, channel: streamChannel)
        return .accepted
    }

    /// Runs `body` with the stream channel of `flow`, if it has one, for an event of the flow.
    private func withStreamChannel(
        of flow: StandaloneFlowID,
        _ body: (StandaloneStreamChannel, inout StandaloneStreamChannelBackend.Context) -> Void
    ) {
        guard let streamChannel = self.streamChannelsByFlow[flow] else {
            return
        }
        var context = StandaloneStreamChannelBackend.Context()
        body(streamChannel, &context)
    }

    /// A stream channel's flow disconnected, which closes the channel, whether or not it has
    /// detached from the flow since. A stream still opening fails.
    private func streamChannelDisconnected(flow: StandaloneFlowID, error: NetworkError?) {
        let streamChannel = self.streamChannelsByFlow[flow] ?? self.detachedStreamChannels.removeValue(forKey: flow)
        guard let streamChannel else {
            return
        }
        var context = StandaloneStreamChannelBackend.Context()
        streamChannel.disconnected(error: error, in: &context)
        if let onStreamReady = self.pendingOutboundStreams.removeValue(forKey: flow) {
            self.channelDeliveries.append(.outboundStream(onStreamReady, .failure(ChannelError.ioOnClosedChannel)))
        }
    }

    /// Forgets the stream channels that detached as the driver took the connection's events, and
    /// closes those their flow's disconnect didn't: the connection reports none for a flow released
    /// before it disconnected.
    private func closeDetachedStreamChannels() {
        if self.detachedStreamChannels.isEmpty {
            return
        }
        var context = StandaloneStreamChannelBackend.Context()
        for (_, streamChannel) in self.detachedStreamChannels {
            streamChannel.closeIfNeeded(in: &context)
        }
        self.detachedStreamChannels.removeAll(keepingCapacity: true)
    }

    /// A stream the local peer opened connected, which gave it its ID.
    private func streamChannelConnected(flow: StandaloneFlowID) {
        guard let streamChannel = self.streamChannelsByFlow[flow] else {
            return
        }
        let id = self.streamID(of: flow)
        if let id {
            self.streamChannelOpened(streamChannel, id: id)
        }
        var context = StandaloneStreamChannelBackend.Context()
        streamChannel.connected(streamID: id, in: &context)
        // Delivered after the channel's `channelActive`, which the initializer needs.
        if let onStreamReady = self.pendingOutboundStreams.removeValue(forKey: flow) {
            switch id {
            case .some(let id):
                self.channelDeliveries.append(.outboundStream(onStreamReady, .success((id, streamChannel))))
            case .none:
                streamChannel.stop(detachFromLowerProtocol: true, in: &context)
                streamChannel.closeIfNeeded(in: &context)
                self.channelDeliveries.append(.outboundStream(onStreamReady, .failure(QUICError.invalidStreamState)))
            }
        }
    }

    /// Tracks a stream channel whose stream connected until its close completes.
    private func streamChannelOpened(_ streamChannel: StandaloneStreamChannel, id: QUICStreamID) {
        self.openStreamChannels[id] = streamChannel
        // Cleared as the close completes, which ends the cycle through the closure.
        streamChannel.setDisconnectedEventHandler { _ in
            self.openStreamChannels.removeValue(forKey: id)
        }
    }

    /// Stops every stream channel as the connection goes away, and fails the streams still opening.
    /// Only the first call does anything: the connection takes no stream channels after it.
    private func tearDownStreamChannels() {
        if self.areStreamChannelsClosed {
            return
        }
        self.areStreamChannelsClosed = true
        if self.openStreamChannels.isEmpty && self.pendingOutboundStreams.isEmpty {
            return
        }
        // As a stream channel's call: the connection's events wait until the channels are stopped.
        self.enterStreamChannelCall()
        var context = StandaloneStreamChannelBackend.Context()
        for (_, streamChannel) in self.openStreamChannels {
            streamChannel.stop(detachFromLowerProtocol: true, in: &context)
        }
        for (flow, onStreamReady) in self.pendingOutboundStreams {
            if let streamChannel = self.streamChannelsByFlow[flow] {
                // The user never sees it, so nothing else closes it.
                streamChannel.stop(detachFromLowerProtocol: true, in: &context)
                streamChannel.closeIfNeeded(in: &context)
            }
            self.channelDeliveries.append(.outboundStream(onStreamReady, .failure(ChannelError.ioOnClosedChannel)))
        }
        self.pendingOutboundStreams.removeAll()
        self.leaveStreamChannelCall()
    }

    /// Disconnects a stream channel's stream, which closes it once both directions are done.
    func disconnectStream(_ flow: StandaloneFlowID) {
        self.advanceClockForCall()
        self.connection.disconnect(flow: flow, error: nil)
        self.afterCall()
    }

    /// Detaches a stream channel from its flow, which the connection then releases: the flow's
    /// events no longer reach the channel, other than its disconnect, which closes it.
    func detachStreamChannel(from flow: StandaloneFlowID) {
        if let streamChannel = self.streamChannelsByFlow.removeValue(forKey: flow) {
            self.detachedStreamChannels[flow] = streamChannel
        }
        self.advanceClockForCall()
        self.connection.teardown(flow: flow)
        self.afterCall()
    }

    /// Sets the application error code the stream's next abort carries.
    func setApplicationError(_ code: QUICApplicationErrorCode, on flow: StandaloneFlowID) {
        let metadata = self.connection.getMetadata(flow: flow) as ProtocolMetadata<QUICProtocol>?
        metadata?.applicationError = code.rawValue
    }

    /// Queues what a stream channel's pipeline is told, for when the call that queued it returns.
    func queueStreamChannelEvent(_ event: QUICStreamChannelEvent, for streamChannel: StandaloneStreamChannel) {
        self.channelDeliveries.append(.streamChannel(streamChannel, event))
    }

    /// Starts a stream channel's call, which leaves the connection's events until it ends.
    func enterStreamChannelCall() {
        self.streamChannelCallDepth += 1
    }

    /// Ends a stream channel's call. The outermost takes the connection's events, then delivers
    /// what it queued, unless the driver is taking the events already, which delivers it then.
    func leaveStreamChannelCall() {
        self.streamChannelCallDepth -= 1
        if self.streamChannelCallDepth > 0 {
            return
        }
        self.processEvents()
        self.scheduleOutputDrainIfNeeded()
    }

    #if DEBUG
    /// Whether the driver is taking the connection's events or a stream channel's call is in
    /// progress, neither of which may run channel code.
    var mayHoldStreamChannelContext: Bool {
        self.isProcessingEvents || self.streamChannelCallDepth > 0
    }
    #endif
}

// MARK: - Connection protocol

@available(anyAppleOS 27, *)
extension StandaloneQUICDriver: QUICConnectionProtocol where Consumer: ~Copyable {}

// MARK: - Outcomes

/// What became of a stream the peer opened.
enum StandaloneInboundStreamOutcome {
    /// It was taken, to be presented to the consumer.
    case accepted
    /// It was refused, as the stream table or the connection's stream channels have closed: the
    /// driver closes the stream.
    case refused
}

/// Whether the driver told the channel anything, which the channel then reconciles its lifecycle
/// with. Not nested in the generic driver, so that code using it is specialized.
private enum StandaloneDeliveryOutcome {
    case delivered
    case nothingDelivered
}

// MARK: - Channel deliveries

/// A call into the channel or a stream channel, queued while the driver takes the connection's
/// events. Not nested in the generic driver, so that queueing and delivering it is specialized.
@available(anyAppleOS 27, *)
private enum StandaloneChannelDelivery {
    /// The handshake completed. The peer accepts datagrams up to the given size, none if it's zero.
    case handshakeCompleted(peerMaxDatagramFrameSize: Int)
    /// The connection closed, with an error or cleanly.
    case closed((any Error)?)
    /// A datagram arrived, for a `channelRead`.
    case datagramRead(ByteBuffer)
    /// Sending datagrams failed, for an `errorCaught`.
    case datagramError(any Error)
    /// The connection associated a connection ID with itself, for a `QUICSCIDAssociatedEvent`.
    case connectionIDAssociated(QUICConnectionID)
    /// The connection retired one of its connection IDs, for a `QUICSCIDRetiredEvent`.
    case connectionIDRetired(QUICConnectionID)
    /// What a stream channel's pipeline is told.
    case streamChannel(StandaloneStreamChannel, QUICStreamChannelEvent)
    /// A stream channel the local peer opened connected, or failed to.
    case outboundStream(StandaloneOutboundStreamReady, Result<(QUICStreamID, StandaloneStreamChannel), any Error>)
}

/// Hands a stream channel the local peer opened to the connection channel, once it connected.
@available(anyAppleOS 27, *)
typealias StandaloneOutboundStreamReady = (Result<(QUICStreamID, StandaloneStreamChannel), any Error>) -> Void

// MARK: - Timer and wake-up

@available(anyAppleOS 27, *)
extension StandaloneQUICDriver where Consumer: ~Copyable {
    /// Calls the driver when its timer fires.
    fileprivate struct TimerHandler: NIOScheduledCallbackHandler {
        let driver: StandaloneQUICDriver<Consumer>

        func handleScheduledCallback(eventLoop: some EventLoop) {
            self.driver.timerFired()
        }
    }

    /// Hands the connection's requests for a turn, which may come from another thread (an
    /// asynchronous certificate verification), to the event loop. Requests made before the driver
    /// gets its turn are served together.
    fileprivate final class Wakeup: Sendable {
        /// The driver to wake, until it stops driving its connection.
        let target: NIOLoopBoundBox<StandaloneQUICDriver<Consumer>?>
        private let isRequested: Atomic<Bool>
        private let eventLoop: any EventLoop

        init(eventLoop: any EventLoop) {
            // Empty, so that it can be made off the event loop.
            self.target = NIOLoopBoundBox.makeEmptyBox(
                valueType: StandaloneQUICDriver<Consumer>.self,
                eventLoop: eventLoop
            )
            self.isRequested = Atomic(false)
            self.eventLoop = eventLoop
        }

        /// Asks for a turn. Safe from any thread.
        func request() {
            if self.isRequested.exchange(true, ordering: .acquiringAndReleasing) {
                return  // A turn is already on its way.
            }
            self.eventLoop.execute {
                self.isRequested.store(false, ordering: .releasing)
                self.target.value?.workAvailable()
            }
        }

        /// Runs `turn`, a turn of the driver's own, with requests held: a turn runs work until none
        /// is left, so the requests its work makes need no turn after it.
        ///
        /// - Parameters:
        ///   - turn: The turn.
        ///   - hasWork: Whether work is queued, checked after `turn` for work another thread queued.
        func holdingRequests(_ turn: () -> Void, hasWork: () -> Bool) {
            if self.isRequested.exchange(true, ordering: .acquiringAndReleasing) {
                // A turn is already on its way, and runs what this one leaves.
                turn()
                return
            }
            turn()
            // Another thread may have queued work after the turn's last run, and found requests
            // held. `hasWork` reads the queue under the lock that thread queued under: either it
            // sees the work, or the thread's request came after this store and went through.
            self.isRequested.store(false, ordering: .releasing)
            if hasWork() {
                self.request()
            }
        }
    }
}
