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

import NIOCore
import NIOQUICHelpers
@_spi(ProtocolProvider) import SwiftNetwork

/// What a stream channel's pipeline is told. Its backend queues it, and the channel delivers it
/// once the driver may run channel code.
@available(anyAppleOS 27, *)
enum QUICStreamChannelEvent {
    /// The channel became active: `channelRegistered`, then `channelActive`.
    case active
    /// The channel's buffered inbound bytes, as a `channelRead`.
    case read
    /// The end of a burst of reads: `channelReadComplete`, then auto-read.
    case readComplete
    /// `ChannelEvent.inputClosed`.
    case inputClosed
    /// `QUICStopSendingEvent`.
    case stopSending(code: QUICApplicationErrorCode)
    /// `errorCaught`.
    case error(any Error)
    /// The channel closed: its close promise, `errorCaught` if there's an error, then
    /// `channelInactive` and `channelUnregistered` if it was active.
    case closed(promise: EventLoopPromise<Void>?, error: (any Error)?)
    /// Completes the promise of a channel operation.
    case completePromise(EventLoopPromise<Void>, Result<Void, any Error>)
}

/// What a ``QUICStreamChannelBackend``'s `detach` did.
@available(anyAppleOS 27, *)
enum QUICStreamChannelDetachOutcome {
    /// The handler was attached to its stream, and is detached now.
    case detached
    /// The handler wasn't attached: it never was, or it detached already.
    case wasNotAttached
}

/// The driver's side of a stream channel: the calls ``QUICChannelStreamHandler`` makes on its
/// stream, and the queue its pipeline events wait in.
///
/// The calls are static and take the handler, whose ``QUICChannelStreamHandler/backend`` holds the
/// backend's state. A driver may call back into the handler while a call runs, so no access to the
/// handler's state spans a call into the driver.
///
/// Its metatype is `Sendable`: the handler's `Channel` methods, called from any thread, hand
/// closures that capture the handler to its event loop.
@available(anyAppleOS 27, *)
protocol QUICStreamChannelBackend: SendableMetatype {
    /// What a call into the stream needs, the event context on the SwiftNetwork stack.
    associatedtype Context: ~Copyable

    typealias Handler = QUICChannelStreamHandler<Self>

    /// Runs `body` with the context, then the pipeline events it queued.
    static func withContext(_ handler: Handler, _ body: (inout Context) -> Void)

    /// Queues `event` for the handler's pipeline, delivered once the context is released.
    static func deliver(_ event: QUICStreamChannelEvent, to handler: Handler, in context: inout Context)

    /// Whether the handler is attached to its stream, which reports events to it until it detaches.
    static func isAttached(_ handler: Handler) -> Bool

    /// Connects the stream.
    static func connect(_ handler: Handler, in context: inout Context)

    /// Disconnects the stream, if the handler is attached to it.
    static func disconnect(_ handler: Handler, in context: inout Context)

    /// Detaches the handler from its stream.
    ///
    /// - Returns: Whether the handler was attached, and so is detached now.
    /// - Throws: If the driver failed to detach the handler, which was attached; it's detached all
    ///   the same.
    static func detach(
        _ handler: Handler,
        in context: inout Context
    ) throws(NetworkError) -> QUICStreamChannelDetachOutcome

    /// Releases what the driver holds for the handler, once it's detached and its close completed.
    static func unregister(_ handler: Handler, in context: inout Context)

    /// Hands `frames` to the stream.
    ///
    /// - Throws: If the stream can't take them. The frames are finalized all the same: frames the
    ///   backend doesn't hand to the driver are finalized as failed before it throws, since the
    ///   caller can't finalize them and a frame traps if it's released unfinalized.
    static func send(
        _ frames: consuming FrameArray,
        for handler: Handler,
        in context: inout Context
    ) throws(NetworkError)

    /// Takes what the stream received, or `nil` if it has nothing.
    static func receive(for handler: Handler, in context: inout Context) throws(NetworkError) -> FrameArray?

    /// Aborts the stream's receive side, which sends STOP\_SENDING.
    static func abortInbound(_ handler: Handler, error: NetworkError?, in context: inout Context) throws(NetworkError)

    /// Aborts the stream's send side, which sends RESET\_STREAM.
    static func abortOutbound(_ handler: Handler, error: NetworkError?, in context: inout Context) throws(NetworkError)

    /// Sets the application error code the stream's next abort carries.
    static func setApplicationError(
        _ code: QUICApplicationErrorCode,
        for handler: Handler,
        in context: inout Context
    )

    #if DEBUG
    /// Whether code on the event loop may hold the context now, so that it mustn't run pipeline code.
    static func mayHoldContext(_ handler: Handler) -> Bool
    #endif
}

/// A stream channel of a peer-initiated stream, which the connection channel initializes once the
/// stream connected, whatever backend serves it.
@available(anyAppleOS 27, *)
protocol QUICInboundStreamChannel: AnyObject {
    /// Whether the stream connected, so that it has its ID.
    var isStreamConnected: Bool { get }

    /// Runs the inbound initializer for the stream. See
    /// ``QUICChannelStreamHandler/initializeInbound(streamID:initializer:)``.
    func initializeInbound(
        streamID: QUICStreamID,
        initializer: QUICInboundStreamInitializer?
    ) -> EventLoopFuture<Void>?
}
