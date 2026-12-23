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

#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#elseif canImport(Android)
import Android
#elseif canImport(Musl)
import Musl
#endif

/// A stream channel on a standalone connection.
@available(anyAppleOS 27, *)
typealias StandaloneStreamChannel = QUICChannelStreamHandler<StandaloneStreamChannelBackend>

/// A standalone connection's side of a stream channel: calls go to the stream's flow through the
/// ``StandaloneQUICDriver``, and pipeline events wait with the driver's other deliveries.
///
/// The driver routes the flow's events to the handler while it's attached, and forgets the handler
/// as it detaches.
///
/// Not generic over the driver's consumer: a connection with stream channels has none, so its
/// driver is a `StandaloneQUICDriver<QUICStreamChannels>`, and the stream channel's code is
/// specialized for it. A backend generic over the consumer made every call look up generic
/// metadata at run time.
@available(anyAppleOS 27, *)
struct StandaloneStreamChannelBackend: QUICStreamChannelBackend {
    /// A standalone connection has no event context. The driver takes the connection's events, and
    /// delivers what the call queued, once the outermost call returns.
    struct Context {}

    /// The driver of the stream's connection.
    ///
    /// Held for the handler's lifetime. The driver holds the handler only while it's attached, so
    /// the cycle ends as it detaches, or as the driver drops its channel references.
    let driver: StandaloneQUICDriver<QUICStreamChannels>

    /// The stream's flow, until the handler detaches from it.
    var flow: StandaloneFlowID?

    init(driver: StandaloneQUICDriver<QUICStreamChannels>, flow: StandaloneFlowID) {
        self.driver = driver
        self.flow = flow
    }

    static func withContext(_ handler: Handler, _ body: (inout Context) -> Void) {
        let driver = handler.backend.driver
        driver.enterStreamChannelCall()
        var context = Context()
        body(&context)
        driver.leaveStreamChannelCall()
    }

    static func deliver(_ event: QUICStreamChannelEvent, to handler: Handler, in context: inout Context) {
        let driver = handler.backend.driver
        driver.queueStreamChannelEvent(event, for: handler)
    }

    static func isAttached(_ handler: Handler) -> Bool {
        handler.backend.flow != nil
    }

    static func connect(_ handler: Handler, in context: inout Context) {
        let (driver, flow) = (handler.backend.driver, handler.backend.flow)
        if let flow {
            driver.connectStream(flow)
        }
    }

    static func disconnect(_ handler: Handler, in context: inout Context) {
        let (driver, flow) = (handler.backend.driver, handler.backend.flow)
        if let flow {
            driver.disconnectStream(flow)
        }
    }

    static func detach(
        _ handler: Handler,
        in context: inout Context
    ) throws(NetworkError) -> QUICStreamChannelDetachOutcome {
        let driver = handler.backend.driver
        guard let flow = handler.backend.flow else {
            return .wasNotAttached
        }
        // First: the flow's events may reach the handler while it detaches.
        handler.backend.flow = nil
        driver.detachStreamChannel(from: flow)
        return .detached
    }

    static func unregister(_ handler: Handler, in context: inout Context) {
        // The driver forgot the handler as it detached.
    }

    static func send(
        _ frames: consuming FrameArray,
        for handler: Handler,
        in context: inout Context
    ) throws(NetworkError) {
        let (driver, flow) = (handler.backend.driver, handler.backend.flow)
        guard let flow else {
            frames.finalizeAllFramesAsFailed()
            throw NetworkError.posix(ENOTCONN)
        }
        try driver.sendStreamData(frames, on: flow)
    }

    static func receive(for handler: Handler, in context: inout Context) throws(NetworkError) -> FrameArray? {
        let (driver, flow) = (handler.backend.driver, handler.backend.flow)
        guard let flow else {
            throw NetworkError.posix(ENOTCONN)
        }
        let frames = driver.receiveStreamData(flow)
        if frames.isEmpty {
            return nil
        }
        return frames
    }

    static func abortInbound(_ handler: Handler, error: NetworkError?, in context: inout Context) throws(NetworkError) {
        let (driver, flow) = (handler.backend.driver, handler.backend.flow)
        if let flow {
            try driver.abortInbound(flow, error: error)
        }
    }

    static func abortOutbound(_ handler: Handler, error: NetworkError?, in context: inout Context) throws(NetworkError)
    {
        let (driver, flow) = (handler.backend.driver, handler.backend.flow)
        if let flow {
            try driver.abortOutbound(flow, error: error)
        }
    }

    static func setApplicationError(
        _ code: QUICApplicationErrorCode,
        for handler: Handler,
        in context: inout Context
    ) {
        let (driver, flow) = (handler.backend.driver, handler.backend.flow)
        if let flow {
            driver.setApplicationError(code, on: flow)
        }
    }

    #if DEBUG
    static func mayHoldContext(_ handler: Handler) -> Bool {
        handler.backend.driver.mayHoldStreamChannelContext
    }
    #endif
}
