namespace TeaSuite.Raft.UnitTests;

public sealed class RaftNodeTests
{
    [Fact]
    public async Task RpcTransport_HandlesFactoriesAndMissingPeers()
    {
        TestRaftRpcTransport transport = new();
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        RequestVoteRequest voteRequest =
            new("node-a", 1, 0, 0);
        AppendEntriesRequest appendRequest =
            new("node-a", 1, 0, 0, [], 0);

        Assert.Throws<ArgumentNullException>(
            () => transport.Register(null!));
        RaftNode node = new(
            "node-a",
            ["node-a",],
            new InMemoryRaftLogStore(),
            new InMemoryRaftStateStore(),
            transport);
        transport.Register(node);
        Assert.Throws<ArgumentException>(
            () => transport.Register(node));
        await Assert.ThrowsAsync<InvalidOperationException>(
            async () => await transport.SendRequestVoteAsync(
                "missing",
                voteRequest,
                cancellationToken));
        await Assert.ThrowsAsync<InvalidOperationException>(
            async () => await transport.SendAppendEntriesAsync(
                "missing",
                appendRequest,
                cancellationToken));

        transport.RequestVoteResponseFactory =
            (peerId, request) =>
                new RequestVoteResponse(request.Term, true);
        transport.AppendEntriesResponseFactory =
            (peerId, request) =>
                new AppendEntriesResponse(
                    request.Term,
                    true,
                    0,
                    0);

        RequestVoteResponse voteResponse =
            await transport.SendRequestVoteAsync(
                "any",
                voteRequest,
                cancellationToken);
        AppendEntriesResponse appendResponse =
            await transport.SendAppendEntriesAsync(
                "any",
                appendRequest,
                cancellationToken);

        Assert.True(voteResponse.VoteGranted);
        Assert.True(appendResponse.Success);

        using CancellationTokenSource canceled =
            CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken);
        canceled.Cancel();
        await Assert.ThrowsAsync<OperationCanceledException>(
            async () => await transport.SendRequestVoteAsync(
                "any",
                voteRequest,
                canceled.Token));
        await Assert.ThrowsAsync<OperationCanceledException>(
            async () => await transport.SendAppendEntriesAsync(
                "any",
                appendRequest,
                canceled.Token));
    }
    [Fact]
    public async Task RequestVote_RejectsMalformedAndStaleRequests()
    {
        RaftNode node = new(
            "node-b",
            ["node-a", "node-b",],
            new InMemoryRaftLogStore(),
            new InMemoryRaftStateStore(),
            new InMemoryRaftRpcTransport());
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;

        RequestVoteResponse unknown =
            await node.HandleRequestVoteAsync(
                new RequestVoteRequest("node-c", 1, 0, 0),
                cancellationToken);
        RequestVoteResponse stale =
            await node.HandleRequestVoteAsync(
                new RequestVoteRequest("node-a", -1, 0, 0),
                cancellationToken);
        RequestVoteResponse overdueLog =
            await node.HandleRequestVoteAsync(
                new RequestVoteRequest("node-a", 0, 0, 1),
                cancellationToken);
        RequestVoteResponse negativeIndex =
            await node.HandleRequestVoteAsync(
                new RequestVoteRequest("node-a", 1, -1, 0),
                cancellationToken);
        RequestVoteResponse negativeLastTerm =
            await node.HandleRequestVoteAsync(
                new RequestVoteRequest("node-a", 1, 0, -1),
                cancellationToken);

        Assert.False(unknown.VoteGranted);
        Assert.False(stale.VoteGranted);
        Assert.False(overdueLog.VoteGranted);
        Assert.False(negativeIndex.VoteGranted);
        Assert.False(negativeLastTerm.VoteGranted);
    }

    [Fact]
    public async Task RequestVote_RequiresUpToDateLogAndPersistsHigherTerm()
    {
        InMemoryRaftLogStore log = new();
        await log.AppendAsync(
            new RaftLogEntry(1, 1, new byte[] { 1, }),
            TestContext.Current.CancellationToken);
        InMemoryRaftStateStore stateStore = new();
        RaftNode node = new(
            "node-b",
            ["node-a", "node-b",],
            log,
            stateStore,
            new InMemoryRaftRpcTransport());
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;

        RequestVoteResponse outdated =
            await node.HandleRequestVoteAsync(
                new RequestVoteRequest("node-a", 2, 0, 0),
                cancellationToken);
        RequestVoteResponse upToDate =
            await node.HandleRequestVoteAsync(
                new RequestVoteRequest("node-a", 2, 1, 1),
                cancellationToken);
        RequestVoteResponse alreadyVoted =
            await node.HandleRequestVoteAsync(
                new RequestVoteRequest("node-b", 2, 1, 1),
                cancellationToken);

        Assert.False(outdated.VoteGranted);
        Assert.True(upToDate.VoteGranted);
        Assert.False(alreadyVoted.VoteGranted);
        Assert.Equal(2, node.CurrentTerm);
        Assert.Equal(new RaftPersistentState(2, "node-a"), stateStore.Load());
    }

    [Fact]
    public async Task AppendEntries_RejectsStaleAndFuturePrefix()
    {
        InMemoryRaftLogStore log = new();
        RaftNode node = new(
            "node-b",
            ["node-a", "node-b",],
            log,
            new InMemoryRaftStateStore(),
            new InMemoryRaftRpcTransport());
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;

        AppendEntriesResponse stale = await node.HandleAppendEntriesAsync(
            new AppendEntriesRequest("node-a", -1, 0, 0, [], 0),
            cancellationToken);
        AppendEntriesResponse unknownLeader =
            await node.HandleAppendEntriesAsync(
                new AppendEntriesRequest("node-c", 1, 0, 0, [], 0),
                cancellationToken);
        AppendEntriesResponse futurePrefix =
            await node.HandleAppendEntriesAsync(
                new AppendEntriesRequest("node-a", 1, 2, 0, [], 0),
                cancellationToken);

        Assert.False(stale.Success);
        Assert.False(unknownLeader.Success);
        Assert.False(futurePrefix.Success);
    }

    [Fact]
    public async Task AppendEntries_ResponseHandlesFailureAndHigherTerm()
    {
        InMemoryRaftLogStore log = new();
        TestRaftRpcTransport transport = new();
        RaftNode node = new(
            "node-a",
            ["node-a", "node-b",],
            log,
            new InMemoryRaftStateStore(),
            transport);
        RaftNode follower = new(
            "node-b",
            ["node-a", "node-b",],
            new InMemoryRaftLogStore(),
            new InMemoryRaftStateStore(),
            transport);
        transport.Register(node);
        transport.Register(follower);
        transport.AppendEntriesResponseFactory =
            (_, _) => new AppendEntriesResponse(1, false, 0, 1);
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        await node.BeginElectionAsync(cancellationToken);

        Assert.Equal(RaftRole.Leader, node.Role);
        transport.AppendEntriesResponseFactory =
            (_, _) => new AppendEntriesResponse(99, false, 0, 1);
        await node.ReplicateAsync(cancellationToken);

        Assert.Equal(RaftRole.Follower, node.Role);
        Assert.Equal(99, node.CurrentTerm);
    }
    [Fact]
    public async Task Node_GrantsAtMostOneVotePerTermAcrossRestart()
    {
        InMemoryRaftStateStore stateStore = new();
        RaftNode node = new(
            "node-c",
            ["node-a", "node-b", "node-c",],
            new InMemoryRaftLogStore(),
            stateStore,
            new InMemoryRaftRpcTransport());

        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        RequestVoteResponse firstVote =
            await node.HandleRequestVoteAsync(
                new RequestVoteRequest("node-a", 1, 0, 0),
                cancellationToken);
        RequestVoteResponse secondVote =
            await node.HandleRequestVoteAsync(
                new RequestVoteRequest("node-b", 1, 0, 0),
                cancellationToken);
        // Recreate the node while retaining only its durable state.
        RaftNode restartedNode = new(
            "node-c",
            ["node-a", "node-b", "node-c",],
            new InMemoryRaftLogStore(),
            stateStore,
            new InMemoryRaftRpcTransport());
        RequestVoteResponse afterRestart =
            await restartedNode.HandleRequestVoteAsync(
                new RequestVoteRequest("node-b", 1, 0, 0),
                cancellationToken);

        Assert.True(firstVote.VoteGranted);
        Assert.False(secondVote.VoteGranted);
        Assert.False(afterRestart.VoteGranted);
    }

    [Fact]
    public async Task Candidate_CommitsAfterMajorityReplicatesCurrentTermEntry()
    {
        InMemoryRaftLogStore log = new();
        TestRaftRpcTransport transport = new();
        RaftNode node = new(
            "node-a",
            ["node-a", "node-b", "node-c",],
            log,
            new InMemoryRaftStateStore(),
            transport);
        RaftNode followerB = new(
            "node-b",
            ["node-a", "node-b", "node-c",],
            new InMemoryRaftLogStore(),
            new InMemoryRaftStateStore(),
            transport);
        RaftNode followerC = new(
            "node-c",
            ["node-a", "node-b", "node-c",],
            new InMemoryRaftLogStore(),
            new InMemoryRaftStateStore(),
            transport);
        transport.Register(node);
        transport.Register(followerB);
        transport.Register(followerC);
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        await node.BeginElectionAsync(cancellationToken);

        Assert.Equal(RaftRole.Leader, node.Role);
        RaftLogEntry entry =
            await node.ProposeAsync(new byte[] { 42, }, cancellationToken);

        Assert.Equal(entry.Index, node.CommitIndex);
        await node.ReplicateAsync(cancellationToken);
        Assert.Equal(entry.Index, followerB.CommitIndex);
        Assert.Equal(entry.Index, followerC.CommitIndex);
        IReadOnlyList<IRaftLogEntry> committedEntries =
            await node.ReadCommittedEntriesAsync(
                1, cancellationToken);
        Assert.Equal(2, committedEntries.Count);
        Assert.True(committedEntries[0].IsNoOp);
        Assert.Equal(
            new byte[] { 42, },
            committedEntries[1].Command.ToArray());
    }

    [Fact]
    public async Task Election_CommitsRecoveredPriorTermLogWithNoOp()
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        InMemoryRaftLogStore leaderLog = new();
        await leaderLog.AppendAsync(
            new RaftLogEntry(1, 1, new byte[] { 1, }),
            cancellationToken);
        await leaderLog.AppendAsync(
            new RaftLogEntry(2, 1, new byte[] { 2, }),
            cancellationToken);
        InMemoryRaftStateStore leaderState = new();
        leaderState.Save(new RaftPersistentState(1, null));
        TestRaftRpcTransport transport = new();
        RaftNode leader = new(
            "node-a",
            ["node-a", "node-b",],
            leaderLog,
            leaderState,
            transport);
        InMemoryRaftLogStore followerLog = new();
        RaftNode follower = new(
            "node-b",
            ["node-a", "node-b",],
            followerLog,
            new InMemoryRaftStateStore(),
            transport);
        transport.Register(leader);
        transport.Register(follower);

        await leader.BeginElectionAsync(cancellationToken);

        Assert.Equal(RaftRole.Leader, leader.Role);
        // The first request rejects the missing prefix; the second repairs it.
        Assert.Equal(2, transport.AppendEntriesCount);
        Assert.Equal(0, follower.CommitIndex);
        await leader.ReplicateAsync(cancellationToken);
        Assert.Equal(3, await followerLog.GetLastIndexAsync(
            cancellationToken));
        Assert.Equal(
            1,
            (await followerLog.GetEntryAsync(1, cancellationToken))!.Term);
        Assert.Equal(
            1,
            (await followerLog.GetEntryAsync(2, cancellationToken))!.Term);
        IRaftLogEntry? leaderBarrier =
            await followerLog.GetEntryAsync(3, cancellationToken);
        Assert.True(leaderBarrier!.IsNoOp);
        Assert.Equal(3, leader.CommitIndex);
        Assert.Equal(3, follower.CommitIndex);
        IReadOnlyList<IRaftLogEntry> committedEntries =
            await leader.ReadCommittedEntriesAsync(1, cancellationToken);
        Assert.Equal(3, committedEntries.Count);
        Assert.True(committedEntries[2].IsNoOp);
    }

    [Fact]
    public async Task AppendEntries_ReplacesUncommittedConflictAndCommits()
    {
        InMemoryRaftLogStore log = new();
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        await log.AppendAsync(
            new RaftLogEntry(1, 1, new byte[] { 1, }),
            cancellationToken);
        await log.AppendAsync(
            new RaftLogEntry(2, 1, new byte[] { 2, }),
            cancellationToken);
        RaftNode node = new(
            "node-b",
            ["node-a", "node-b", "node-c",],
            log,
            new InMemoryRaftStateStore(),
            new InMemoryRaftRpcTransport());

        // A different-term suffix can be replaced only while uncommitted.
        AppendEntriesResponse response =
            await node.HandleAppendEntriesAsync(
            new AppendEntriesRequest(
                "node-a",
                2, 0, 0,
                [new RaftLogEntry(1, 2, new byte[] { 3, }),],
                1),
            cancellationToken);

        Assert.True(response.Success);
        Assert.Equal(1, node.CommitIndex);
        IRaftLogEntry? replacedEntry =
            await log.GetEntryAsync(1, cancellationToken);
        Assert.Equal(new byte[] { 3, }, replacedEntry!.Command.ToArray());
        Assert.Equal(
            1,
            await log.GetLastIndexAsync(cancellationToken));
    }

    [Fact]
    public async Task Replication_InstallsSnapshotForFollowerBehindCompactedLog()
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        TestRaftRpcTransport transport = new();
        InMemoryRaftLogStore leaderLog = new();
        for (long index = 1; index <= 3; index++)
        {
            await leaderLog.AppendAsync(
                new RaftLogEntry(index, 1, new byte[] { (byte)index, }),
                cancellationToken);
        }

        RaftNode leader = new(
            "node-a",
            ["node-a", "node-b",],
            leaderLog,
            new InMemoryRaftStateStore(),
            transport);
        InMemoryRaftLogStore followerLog = new();
        RaftSnapshot? installedSnapshot = null;
        int installCount = 0;
        RaftNode follower = new(
            "node-b",
            ["node-a", "node-b",],
            followerLog,
            new InMemoryRaftStateStore(),
            transport,
            snapshotInstaller: (snapshot, _) =>
            {
                installedSnapshot = snapshot;
                installCount++;
                return ValueTask.CompletedTask;
            });
        transport.Register(leader);
        transport.Register(follower);
        transport.RequestVoteResponseFactory =
            (_, request) => new RequestVoteResponse(request.Term, true);
        transport.AppendEntriesResponseFactory =
            (_, request) => new AppendEntriesResponse(
                request.Term,
                true,
                request.Entries.Count == 0
                    ? request.PreviousLogIndex
                    : request.Entries[^1].Index,
                0);

        await leader.BeginElectionAsync(cancellationToken);
        await leader.ReplicateAsync(cancellationToken);
        Assert.Equal(4, leader.CommitIndex);
        await leader.CreateSnapshotAsync(
            2, new byte[] { 9, 8, }, cancellationToken);

        transport.AppendEntriesResponseFactory = null;
        await leader.ReplicateAsync(cancellationToken);

        Assert.NotNull(installedSnapshot);
        Assert.Equal(2, installedSnapshot.LastIncludedIndex);
        Assert.Equal(new byte[] { 9, 8, }, installedSnapshot.Data.ToArray());
        Assert.Equal(4, follower.CommitIndex);
        Assert.Equal(4, await followerLog.GetLastIndexAsync(
            cancellationToken));
        Assert.Null(await followerLog.GetEntryAsync(2, cancellationToken));
        Assert.NotNull(await followerLog.GetEntryAsync(3, cancellationToken));

        InstallSnapshotResponse duplicate =
            await follower.HandleInstallSnapshotAsync(
                new InstallSnapshotRequest(
                    "node-a",
                    1,
                    new RaftSnapshot(2, 1, new byte[] { 9, 8, })),
                cancellationToken);
        Assert.True(duplicate.Success);
        Assert.Equal(1, installCount);
    }

    [Fact]
    public async Task SnapshotCreation_RequiresCommittedRetainedIndex()
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        RaftNode node = new(
            "solo",
            ["solo",],
            new InMemoryRaftLogStore(),
            new InMemoryRaftStateStore(),
            new InMemoryRaftRpcTransport());

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await node.CreateSnapshotAsync(
                1, new byte[] { 1, }, cancellationToken));
        await node.BeginElectionAsync(cancellationToken);

        RaftSnapshot snapshot = await node.CreateSnapshotAsync(
            1, new byte[] { 4, }, cancellationToken);

        Assert.Equal(1, snapshot.LastIncludedIndex);
        Assert.Equal(1, node.CommitIndex);
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await node.CreateSnapshotAsync(
                1, new byte[] { 5, }, cancellationToken));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await node.ReadCommittedEntriesAsync(1, cancellationToken));
    }

    [Fact]
    public async Task AppendEntries_RejectsMalformedBatchBeforeAppending()
    {
        InMemoryRaftLogStore log = new();
        RaftNode node = new(
            "node-b",
            ["node-a", "node-b",],
            log,
            new InMemoryRaftStateStore(),
            new InMemoryRaftRpcTransport());

        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        AppendEntriesResponse response =
            await node.HandleAppendEntriesAsync(
            new AppendEntriesRequest(
                "node-a",
                1, 0, 0,
                [
                    new RaftLogEntry(1, 1, new byte[] { 1, }),
                    new RaftLogEntry(3, 1, new byte[] { 3, }),
                ],
                0),
            cancellationToken);

        // Validate the full batch before appending its valid first entry.
        Assert.False(response.Success);
        Assert.Equal(
            0,
            await log.GetLastIndexAsync(cancellationToken));
    }

    [Fact]
    public async Task AppendEntries_ReturnsFirstConflictIndex()
    {
        InMemoryRaftLogStore log = new();
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        await log.AppendAsync(
            new RaftLogEntry(1, 1, new byte[] { 1, }),
            cancellationToken);
        await log.AppendAsync(
            new RaftLogEntry(2, 1, new byte[] { 2, }),
            cancellationToken);
        RaftNode node = new(
            "node-b",
            ["node-a", "node-b",],
            log,
            new InMemoryRaftStateStore(),
            new InMemoryRaftRpcTransport());

        AppendEntriesResponse response =
            await node.HandleAppendEntriesAsync(
                new AppendEntriesRequest(
                    "node-a",
                    2,
                    2,
                    2,
                    [],
                    0),
                cancellationToken);

        Assert.False(response.Success);
        Assert.Equal(1, response.ConflictIndex);
    }

    [Fact]
    public async Task SingleNodeCluster_CommitsProposalImmediately()
    {
        RaftNode node = new(
            "solo",
            ["solo",],
            new InMemoryRaftLogStore(),
            new InMemoryRaftStateStore(),
            new InMemoryRaftRpcTransport());
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        await node.BeginElectionAsync(cancellationToken);

        RaftLogEntry entry =
            await node.ProposeAsync(new byte[] { 9, }, cancellationToken);

        Assert.Equal(RaftRole.Leader, node.Role);
        Assert.Equal(entry.Index, node.CommitIndex);
        IReadOnlyList<IRaftLogEntry> committedEntries =
            await node.ReadCommittedEntriesAsync(1, cancellationToken);
        Assert.Equal(2, committedEntries.Count);
        Assert.True(committedEntries[0].IsNoOp);
        Assert.Equal(entry.Index, committedEntries[1].Index);
    }

    [Fact]
    public async Task RunAsync_ElectsAndSendsHeartbeats()
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        using CancellationTokenSource runCancellation =
            CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken);
        using CancellationTokenSource timeout =
            CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(2));
        TestRaftRpcTransport transport = new();
        RaftNodeOptions options = new()
        {
            HeartbeatInterval = TimeSpan.FromMilliseconds(10),
            MinimumElectionTimeout = TimeSpan.FromMilliseconds(80),
            MaximumElectionTimeout = TimeSpan.FromMilliseconds(120),
        };
        RaftNode node = new(
            "node-a",
            ["node-a", "node-b",],
            new InMemoryRaftLogStore(),
            new InMemoryRaftStateStore(),
            transport,
            options);
        RaftNode follower = new(
            "node-b",
            ["node-a", "node-b",],
            new InMemoryRaftLogStore(),
            new InMemoryRaftStateStore(),
            transport,
            options);
        transport.Register(node);
        transport.Register(follower);
        Task runTask = node.RunAsync(runCancellation.Token);

        try
        {
            while (node.Role != RaftRole.Leader
                || transport.AppendEntriesCount < 2)
            {
                await Task.Delay(
                    TimeSpan.FromMilliseconds(10), timeout.Token);
            }
        }
        finally
        {
            runCancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                async () => await runTask);
        }

        Assert.Equal(RaftRole.Leader, node.Role);
        Assert.True(transport.AppendEntriesCount >= 2);
    }

    [Fact]
    public void Constructor_RejectsInvalidRaftNodeOptions()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => CreateNode(
            new RaftNodeOptions
            {
                HeartbeatInterval = TimeSpan.Zero,
            }));
        Assert.Throws<ArgumentOutOfRangeException>(() => CreateNode(
            new RaftNodeOptions
            {
                MinimumElectionTimeout = TimeSpan.Zero,
            }));
        Assert.Throws<ArgumentOutOfRangeException>(() => CreateNode(
            new RaftNodeOptions
            {
                MinimumElectionTimeout = TimeSpan.FromMilliseconds(200),
                MaximumElectionTimeout = TimeSpan.FromMilliseconds(100),
            }));
        Assert.Throws<ArgumentException>(() => CreateNode(
            new RaftNodeOptions
            {
                HeartbeatInterval = TimeSpan.FromMilliseconds(150),
                MinimumElectionTimeout = TimeSpan.FromMilliseconds(150),
            }));
    }

    private static RaftNode CreateNode(RaftNodeOptions options)
    {
        return new RaftNode(
            "solo",
            ["solo",],
            new InMemoryRaftLogStore(),
            new InMemoryRaftStateStore(),
            new InMemoryRaftRpcTransport(),
            options);
    }
}
