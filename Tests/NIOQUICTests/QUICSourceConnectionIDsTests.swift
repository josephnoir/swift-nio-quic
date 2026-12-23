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

import Testing

@testable import NIOQUIC

struct QUICSourceConnectionIDsTests {
    @available(anyAppleOS 27, *)
    @Test
    func anIDIsAssociatedOnce() {
        var generator = QUICConnectionID.RandomGenerator()
        let (initial, id) = (generator.next(), generator.next())
        let registrar = RecordingRegistrar()
        var ids = QUICSourceConnectionIDs(initial: initial)

        #expect(ids.associate(id, with: registrar) == .associated)
        #expect(ids.associate(id, with: registrar) == .alreadyAssociated)
        #expect(ids.associate(initial, with: registrar) == .alreadyAssociated)
        #expect(registrar.events == [.associated(id)])
        #expect(ids.active == [initial, id])
    }

    @available(anyAppleOS 27, *)
    @Test
    func aRetiredIDIsNotAssociatedAgain() {
        var generator = QUICConnectionID.RandomGenerator()
        let (initial, id) = (generator.next(), generator.next())
        let registrar = RecordingRegistrar()
        var ids = QUICSourceConnectionIDs(initial: initial)

        #expect(ids.associate(id, with: registrar) == .associated)
        #expect(ids.retire(id, with: registrar) == .retired)
        #expect(ids.associate(id, with: registrar) == .reissued)
        #expect(registrar.events == [.associated(id), .retired(id)])
        #expect(ids.active == [initial])
        #expect(ids.retired == [id])
    }

    @available(anyAppleOS 27, *)
    @Test
    func anIDTheRegistrarRejectsIsNotAssociated() {
        var generator = QUICConnectionID.RandomGenerator()
        let (initial, id) = (generator.next(), generator.next())
        let registrar = RecordingRegistrar()
        registrar.associateResult = false
        var ids = QUICSourceConnectionIDs(initial: initial)

        #expect(ids.associate(id, with: registrar) == .rejected)
        #expect(ids.active == [initial])
    }

    @available(anyAppleOS 27, *)
    @Test
    func anIDThatIsNotAssociatedIsNotRetired() {
        var generator = QUICConnectionID.RandomGenerator()
        let registrar = RecordingRegistrar()
        var ids = QUICSourceConnectionIDs(initial: generator.next())

        #expect(ids.retire(generator.next(), with: registrar) == .notAssociated)
        #expect(registrar.events.isEmpty)
    }

    @available(anyAppleOS 27, *)
    @Test
    func anIDTheRegistrarKeepsStaysAssociated() {
        var generator = QUICConnectionID.RandomGenerator()
        let (initial, id) = (generator.next(), generator.next())
        let registrar = RecordingRegistrar()
        registrar.retireResult = false
        var ids = QUICSourceConnectionIDs(initial: initial)

        #expect(ids.associate(id, with: registrar) == .associated)
        #expect(ids.retire(id, with: registrar) == .rejected)
        #expect(ids.active == [initial, id])
        #expect(ids.retired.isEmpty)
    }

    @available(anyAppleOS 27, *)
    @Test
    func theLastIDIsRetiredOnceAnotherIsAssociated() {
        var generator = QUICConnectionID.RandomGenerator()
        let (initial, next) = (generator.next(), generator.next())
        let registrar = RecordingRegistrar()
        var ids = QUICSourceConnectionIDs(initial: initial)

        #expect(ids.retire(initial, with: registrar) == .deferred)
        #expect(registrar.events.isEmpty)
        #expect(ids.active == [initial])

        #expect(ids.associate(next, with: registrar) == .associated)
        #expect(ids.takeDeferredRetirement() == initial)
        #expect(ids.takeDeferredRetirement() == nil)
        #expect(ids.retire(initial, with: registrar) == .retired)
        #expect(registrar.events == [.associated(next), .retired(initial)])
        #expect(ids.active == [next])
    }

    @available(anyAppleOS 27, *)
    @Test
    func onlyTheMostRecentRetiredIDsAreRemembered() {
        var generator = QUICConnectionID.RandomGenerator()
        let registrar = RecordingRegistrar()
        var ids = QUICSourceConnectionIDs(initial: generator.next())
        let retiredIDs = (0..<17).map { _ in generator.next() }

        for id in retiredIDs {
            #expect(ids.associate(id, with: registrar) == .associated)
            #expect(ids.retire(id, with: registrar) == .retired)
        }
        // Twice the 8 connection IDs a connection hands out at most.
        #expect(ids.retired == Array(retiredIDs.suffix(16)))
        // The forgotten one could be issued again.
        #expect(ids.associate(retiredIDs[0], with: registrar) == .associated)
    }

    @available(anyAppleOS 27, *)
    @Test(
        arguments: [
            (nil, QUICSourceConnectionIDs.CIDAnnouncementDecision.announce(count: 1)),
            (2, .announce(count: 1)),
            (5, .announce(count: 4)),
            (100, .announce(count: 8)),
            (1, .closeTransportParameterError(reason: "advertised active_connection_id_limit must be at least 2")),
        ] as [(Int?, QUICSourceConnectionIDs.CIDAnnouncementDecision)]
    )
    func announcementLeavesRoomForTheIDInUse(
        peerLimit: Int?,
        decision: QUICSourceConnectionIDs.CIDAnnouncementDecision
    ) {
        #expect(
            QUICSourceConnectionIDs.decideCIDAnnouncementCount(
                peerAnnouncedLimit: peerLimit,
                localAnnouncementCap: QUICSourceConnectionIDs.maximumAnnouncedConnectionIDs
            ) == decision
        )
    }
}
