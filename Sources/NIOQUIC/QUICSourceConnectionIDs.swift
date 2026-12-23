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

/// The connection IDs a connection issued to its peer, which route the peer's packets to it.
///
/// The connection's QUIC stack reports each ID the connection announces, and each one the peer
/// retires. These keep the handler's routing table in step, through a registrar. A connection keeps
/// at least one ID: the peer may retire the last before it gets the next, so that retirement waits.
@available(anyAppleOS 27, *)
struct QUICSourceConnectionIDs {
    /// The RFC gives a minimum number of connection IDs that implementations should support.
    /// Exception: Connections with zero-length connection IDs should not advertise additional ones.
    static var minimumConnectionIDs: Int { 2 }

    /// Even if our peer supports more connection IDs, we will only advertise up to this limit.
    static var maximumAnnouncedConnectionIDs: Int { 8 }

    /// Retired connection IDs are remembered to catch reissuance, but only up to twice as many as we advertise.
    /// Older ones are forgotten to avoid boundless state.
    static var maximumRetiredConnectionIDs: Int { 2 * Self.maximumAnnouncedConnectionIDs }

    /// The IDs that route to the connection.
    private(set) var active: [QUICConnectionID]
    /// The most recently retired IDs, oldest first: issuing one again is a protocol violation.
    private(set) var retired: [QUICConnectionID]
    /// The peer's retirement of the connection's last ID, which waits until another ID routes to the
    /// connection.
    private var deferredRetirement: QUICConnectionID?

    /// - Parameter initial: The ID the connection's handshake used.
    init(initial: QUICConnectionID) {
        self.active = [initial]
        self.retired = []
        self.deferredRetirement = nil
    }
}

// MARK: - Announcing

@available(anyAppleOS 27, *)
extension QUICSourceConnectionIDs {
    enum CIDAnnouncementDecision: Equatable {
        case announce(count: Int)
        case closeTransportParameterError(reason: String)
    }

    static func decideCIDAnnouncementCount(
        peerAnnouncedLimit: Int?,
        localAnnouncementCap: Int
    ) -> CIDAnnouncementDecision {
        // In the absence of an advertised limit use the RFC default of 2.
        let peerLimit = peerAnnouncedLimit ?? Self.minimumConnectionIDs
        if peerLimit < Self.minimumConnectionIDs {
            return .closeTransportParameterError(
                reason: "advertised active_connection_id_limit must be at least 2"
            )
        }
        // One CID is already in use.
        return .announce(count: min(localAnnouncementCap, peerLimit - 1))
    }
}

// MARK: - Associating and retiring

@available(anyAppleOS 27, *)
extension QUICSourceConnectionIDs {
    /// What associating an ID with the connection came to.
    enum AssociationOutcome {
        /// The ID routes to the connection now.
        case associated
        /// The ID already routed to the connection.
        case alreadyAssociated
        /// The ID was retired before: the same ID must not be issued more than once on a connection
        /// (RFC 9000 §5.1.1).
        case reissued
        /// The registrar didn't take the ID.
        case rejected
    }

    /// What retiring one of the connection's IDs came to.
    enum RetirementOutcome {
        /// The ID no longer routes to the connection.
        case retired
        /// The ID didn't route to the connection.
        case notAssociated
        /// The ID is the connection's last, so it routes to the connection until another one does.
        /// ``takeDeferredRetirement()`` then returns it.
        case deferred
        /// The registrar didn't retire the ID.
        case rejected
    }

    /// Routes `id`, which the connection announced to its peer, to the connection.
    mutating func associate(
        _ id: QUICConnectionID,
        with registrar: some QUICConnectionIDRegistrar
    ) -> AssociationOutcome {
        if self.active.contains(id) {
            return .alreadyAssociated
        }
        if self.retired.contains(id) {
            return .reissued
        }
        if registrar.associate(id) {
            self.active.append(id)
            return .associated
        }
        return .rejected
    }

    /// Stops routing `id`, which the peer retired, to the connection.
    mutating func retire(
        _ id: QUICConnectionID,
        with registrar: some QUICConnectionIDRegistrar
    ) -> RetirementOutcome {
        guard let index = self.active.firstIndex(of: id) else {
            return .notAssociated
        }
        if self.active.count == 1 {
            // Retiring the last ID would leave the connection unreachable.
            self.deferredRetirement = id
            return .deferred
        }
        if registrar.retire(id) {
            self.active.remove(at: index)
            self.remember(retired: id)
            return .retired
        }
        return .rejected
    }

    /// The retirement deferred because it was of the connection's last ID, once another ID routes to
    /// the connection. Retire it with ``retire(_:with:)``.
    mutating func takeDeferredRetirement() -> QUICConnectionID? {
        let id = self.deferredRetirement
        self.deferredRetirement = nil
        return id
    }

    private mutating func remember(retired id: QUICConnectionID) {
        self.retired.append(id)
        if self.retired.count > Self.maximumRetiredConnectionIDs {
            self.retired.removeFirst()
        }
    }
}

// MARK: - Testing

#if DEBUG
@available(anyAppleOS 27, *)
extension QUICSourceConnectionIDs {
    /// Remembers `id` as retired, so that issuing it closes the connection.
    mutating func _forTesting_addRetired(_ id: QUICConnectionID) {
        self.remember(retired: id)
    }

    /// Retires `id` without telling the registrar, so that it still routes to the connection. As with
    /// ``retire(_:with:)``, the connection's last ID is deferred instead.
    mutating func _forTesting_removeFromActive(_ id: QUICConnectionID) {
        guard let index = self.active.firstIndex(of: id) else {
            return
        }
        if self.active.count == 1 {
            self.deferredRetirement = id
            return
        }
        self.active.remove(at: index)
        self.remember(retired: id)
    }
}
#endif
