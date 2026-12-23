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
@_spi(Essentials) @_spi(ProtocolProvider) import SwiftNetwork

/// A stream channel on the SwiftNetwork stack.
@available(anyAppleOS 27, *)
typealias SwiftNetworkStreamChannel = QUICChannelStreamHandler<SwiftNetworkStreamChannelBackend>

/// The SwiftNetwork stack's side of a stream channel: calls go through the stream's linkage with
/// the event context held, and pipeline events wait in the connection's ``QUICCallouts``.
///
/// The handler keeps the SwiftNetwork state that isn't copyable, its
/// ``QUICChannelStreamHandler/swiftNetworkStreamHandle`` and `eventManager`, and its `identifier`:
/// it's the protocol instance SwiftNetwork talks to.
@available(anyAppleOS 27, *)
struct SwiftNetworkStreamChannelBackend: QUICStreamChannelBackend {
    typealias Context = NetworkContext.EventContext

    /// The connection's queued callouts: the pipeline events and promise completions the stack's
    /// events cause are queued there, and delivered once the event context is released.
    let callouts: QUICCallouts

    /// The scheduling context the stream runs on.
    let context: NetworkContext

    /// The stream's metadata, once fetched.
    var originalMetadata: ProtocolMetadata<QUICProtocol>?

    init(callouts: QUICCallouts, context: NetworkContext) {
        self.callouts = callouts
        self.context = context
        self.originalMetadata = nil
    }

    static func withContext(_ handler: Handler, _ body: (inout Context) -> Void) {
        handler.callouts.enter(as: handler) { eventContext in
            body(&eventContext)
        }
    }

    static func deliver(_ event: QUICStreamChannelEvent, to handler: Handler, in context: inout Context) {
        handler.callouts.add(.stream(handler, event), in: &context)
    }

    static func isAttached(_ handler: Handler) -> Bool {
        handler.swiftNetworkStreamHandle.isAttached
    }

    static func connect(_ handler: Handler, in context: inout Context) {
        switch handler.swiftNetworkStreamHandle.invokeConnect() {
        case .proceed(let linkage, let identifier):
            linkage.invokeConnect(for: identifier, in: &context)
        case .handleViolation(let reason):
            preconditionFailure("invokeConnect on SwiftNetworkStreamHandle: \(reason)")
        }
    }

    static func disconnect(_ handler: Handler, in context: inout Context) {
        switch handler.swiftNetworkStreamHandle.invokeDisconnect() {
        case .proceed(let linkage, let identifier):
            linkage.invokeDisconnect(error: nil, for: identifier, in: &context)
        case .ignore:
            break
        }
    }

    static func detach(
        _ handler: Handler,
        in context: inout Context
    ) throws(NetworkError) -> QUICStreamChannelDetachOutcome {
        switch handler.swiftNetworkStreamHandle.invokeDetach() {
        case .proceed(let linkage, let identifier):
            try linkage.invokeDetach(for: identifier, in: &context)
            return .detached
        case .skipNotAttached:
            return .wasNotAttached
        case .skipAlreadyDetached:
            return .wasNotAttached
        }
    }

    static func unregister(_ handler: Handler, in context: inout Context) {
        handler.unregisterEventManager(in: &context)
    }

    static func send(
        _ frames: consuming FrameArray,
        for handler: Handler,
        in context: inout Context
    ) throws(NetworkError) {
        switch handler.swiftNetworkStreamHandle.invokeSendStreamData() {
        case .proceed(let linkage, let identifier):
            try linkage.invokeSendStreamData(frames, from: identifier, in: &context)
        case .handleViolation(let reason):
            frames.finalizeAllFramesAsFailed()
            throw SwiftNetworkStreamHandle.violationError(operation: "invokeSendStreamData", reason: reason)
        }
    }

    static func receive(for handler: Handler, in context: inout Context) throws(NetworkError) -> FrameArray? {
        switch handler.swiftNetworkStreamHandle.invokeReceiveStreamData() {
        case .proceed(let linkage, let identifier):
            return try linkage.invokeReceiveStreamData(
                minimumBytes: 1,
                maximumBytes: Int.max,
                for: identifier,
                in: &context
            )
        case .handleViolation(let reason):
            throw SwiftNetworkStreamHandle.violationError(operation: "invokeReceiveStreamData", reason: reason)
        }
    }

    static func abortInbound(_ handler: Handler, error: NetworkError?, in context: inout Context) throws(NetworkError) {
        switch handler.swiftNetworkStreamHandle.invokeAbortInbound() {
        case .proceed(let linkage, let identifier):
            try linkage.invokeAbortInbound(error: error, for: identifier, in: &context)
        case .ignore:
            break
        }
    }

    static func abortOutbound(_ handler: Handler, error: NetworkError?, in context: inout Context) throws(NetworkError)
    {
        switch handler.swiftNetworkStreamHandle.invokeAbortOutbound() {
        case .proceed(let linkage, let identifier):
            try linkage.invokeAbortOutbound(error: error, for: identifier, in: &context)
        case .ignore:
            break
        }
    }

    static func setApplicationError(
        _ code: QUICApplicationErrorCode,
        for handler: Handler,
        in context: inout Context
    ) {
        handler.getStreamMetadata(in: &context)?.applicationError = code.rawValue
    }

    #if DEBUG
    static func mayHoldContext(_ handler: Handler) -> Bool {
        handler.callouts.isInsideStack
    }
    #endif
}
