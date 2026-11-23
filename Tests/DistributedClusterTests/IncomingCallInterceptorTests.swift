//===----------------------------------------------------------------------===//
//
// This source file is part of the Swift Distributed Actors open source project
//
// Copyright (c) 2026 Apple Inc. and the Swift Distributed Actors project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of Swift Distributed Actors project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import Distributed
import DistributedActorsTestKit
import XCTest

@testable import DistributedCluster

private distributed actor Counter {
    typealias ActorSystem = ClusterSystem

    private var count = 0

    distributed func increment() -> Int {
        self.count += 1
        return self.count
    }

    distributed func value() -> Int {
        self.count
    }

    /// Who the call it's handling was run for, as the interceptor set it.
    distributed func runFor() -> String? {
        RunFor.name
    }
}

/// What an interceptor sets around a call, for its target to see.
private enum RunFor {
    @TaskLocal static var name: String?
}

private struct Refused: Error, Codable {}

/// The calls an interceptor was given: each one's actor and target.
private actor Asked {
    private(set) var calls: [(ActorID, String)] = []

    func record(_ actor: any DistributedActor, _ target: RemoteCallTarget) {
        if let id = actor.id as? ActorID {
            self.calls.append((id, target.identifier))
        }
    }
}

/// Runs every call but `increment`, which it refuses, recording each one it's given.
private func refusingIncrement(
    asked: Asked
) -> @Sendable (any DistributedActor, RemoteCallTarget, () async throws -> Void) async throws -> Void {
    { actor, target, call in
        await asked.record(actor, target)
        if target.identifier.contains("increment") { throw Refused() }
        try await call()
    }
}

/// Passes each call on to `counter` as a local call, as a proxy to a local actor does.
private struct ToCounter: RemoteCallInterceptor {
    let counter: Counter

    func interceptRemoteCall<Act, Err, Res>(
        on actor: Act,
        target: RemoteCallTarget,
        invocation: inout ClusterSystem.InvocationEncoder,
        throwing: Err.Type,
        returning: Res.Type
    ) async throws -> Res
    where
        Act: DistributedActor,
        Act.ID == ActorID,
        Err: Error,
        Res: Codable
    {
        try await self.counter.actorSystem.localCall(
            on: self.counter,
            target: target,
            invocation: &invocation,
            throwing: throwing,
            returning: returning
        )
    }

    func interceptRemoteCallVoid<Act, Err>(
        on actor: Act,
        target: RemoteCallTarget,
        invocation: inout ClusterSystem.InvocationEncoder,
        throwing: Err.Type
    ) async throws
    where
        Act: DistributedActor,
        Act.ID == ActorID,
        Err: Error
    {
        try await self.counter.actorSystem.localCallVoid(
            on: self.counter,
            target: target,
            invocation: &invocation,
            throwing: throwing
        )
    }
}

final class IncomingCallInterceptorTests: ClusteredActorSystemsXCTestCase {
    func test_remoteCall_refusedByTheInterceptor_doesNotRun_andThrowsItsError() async throws {
        let asked = Asked()
        let owner = await setUpNode("owner") { settings in
            settings.remoteCall.incomingCallInterceptor = refusingIncrement(asked: asked)
            settings.serialization.registerInbound(Refused.self)
        }
        let caller = await setUpNode("caller") { settings in
            settings.serialization.registerInbound(Refused.self)
        }
        caller.cluster.join(endpoint: owner.cluster.endpoint)

        let counter = Counter(actorSystem: owner)
        let remote = try Counter.resolve(id: counter.id, using: caller)

        let error = try await shouldThrow {
            _ = try await remote.increment()
        }
        guard error is Refused else {
            throw TestError("Expected the interceptor's error, got: \(error)")
        }
        // Run, and the refused call never ran.
        try await remote.value().shouldEqual(0)

        // It's given every call an actor of this node takes, the cluster's own too, such as
        // SWIM's: these two are the counter's.
        let calls = await asked.calls
        calls.filter { $0.0 == counter.id }.count.shouldEqual(2)
    }

    func test_localCallThroughAProxy_refusedByTheInterceptor_doesNotRun_andThrowsItsError() async throws {
        let asked = Asked()
        let system = await setUpNode("owner") { settings in
            settings.remoteCall.incomingCallInterceptor = refusingIncrement(asked: asked)
        }
        let counter = Counter(actorSystem: system)
        let proxy: Counter = try system.interceptCalls(
            to: Counter.self,
            metadata: ActorMetadata(),
            interceptor: ToCounter(counter: counter)
        )

        let error = try await shouldThrow {
            _ = try await proxy.increment()
        }
        guard error is Refused else {
            throw TestError("Expected the interceptor's error, got: \(error)")
        }
        try await proxy.value().shouldEqual(0)

        let calls = await asked.calls
        calls.map(\.0).shouldEqual([counter.id, counter.id])
    }

    func test_remoteCall_runsWithWhatTheInterceptorSetsAroundIt() async throws {
        let owner = await setUpNode("owner") { settings in
            settings.remoteCall.incomingCallInterceptor = { actor, _, call in
                guard actor is Counter else { return try await call() }
                try await RunFor.$name.withValue("counter", operation: call)
            }
        }
        let caller = await setUpNode("caller")
        caller.cluster.join(endpoint: owner.cluster.endpoint)

        let counter = Counter(actorSystem: owner)
        let remote = try Counter.resolve(id: counter.id, using: caller)

        try await remote.runFor().shouldEqual("counter")
    }

    func test_localCallThroughAProxy_runsWithWhatTheInterceptorSetsAroundIt() async throws {
        let system = await setUpNode("owner") { settings in
            settings.remoteCall.incomingCallInterceptor = { actor, _, call in
                guard actor is Counter else { return try await call() }
                try await RunFor.$name.withValue("counter", operation: call)
            }
        }
        let counter = Counter(actorSystem: system)
        let proxy: Counter = try system.interceptCalls(
            to: Counter.self,
            metadata: ActorMetadata(),
            interceptor: ToCounter(counter: counter)
        )

        try await proxy.runFor().shouldEqual("counter")
        // Set only around the call: the caller's task is as it was.
        RunFor.name.shouldBeNil()
    }

    func test_callTheInterceptorNeitherRunsNorRefuses_fails() async throws {
        let system = await setUpNode("owner") { settings in
            settings.remoteCall.incomingCallInterceptor = { actor, _, call in
                guard actor is Counter else { return try await call() }
            }
        }
        let counter = Counter(actorSystem: system)
        let proxy: Counter = try system.interceptCalls(
            to: Counter.self,
            metadata: ActorMetadata(),
            interceptor: ToCounter(counter: counter)
        )

        let error = try await shouldThrow {
            _ = try await proxy.increment()
        }
        guard error is IncomingCallNotRun else {
            throw TestError("Expected the call to fail as not run, got: \(error)")
        }
    }

    func test_withoutAnInterceptor_everyCallRuns() async throws {
        let owner = await setUpNode("owner")
        let caller = await setUpNode("caller")
        caller.cluster.join(endpoint: owner.cluster.endpoint)

        let counter = Counter(actorSystem: owner)
        let remote = try Counter.resolve(id: counter.id, using: caller)

        try await remote.increment().shouldEqual(1)
        try await remote.value().shouldEqual(1)
    }
}
