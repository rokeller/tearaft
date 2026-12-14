namespace TeaSuite.Raft.UnitTests;

public sealed class LogStoreTests
{
    [Fact]
    public async Task InMemoryStore_RejectsInvalidOperations()
    {
        InMemoryRaftLogStore store = new();
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;

        Assert.Null(await store.GetEntryAsync(0, cancellationToken));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            async () => await store.ReadFromAsync(0, cancellationToken));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            async () => await store.TruncateFromAsync(0, cancellationToken));
        await Assert.ThrowsAsync<ArgumentNullException>(
            async () => await store.AppendAsync(null!, cancellationToken));
    }

    [Fact]
    public void RaftLogEntry_RejectsInvalidMetadata()
    {
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new RaftLogEntry(0, 1, new byte[] { 1, }));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new RaftLogEntry(1, -1, new byte[] { 1, }));
    }

    [Fact]
    public async Task InMemoryStore_AppendsAndTruncatesContiguousEntries()
    {
        InMemoryRaftLogStore store = new();
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        await store.AppendAsync(
            new RaftLogEntry(1, 1, new byte[] { 1, }),
            cancellationToken);
        await store.AppendAsync(
            new RaftLogEntry(2, 1, new byte[] { 2, }),
            cancellationToken);

        await store.TruncateFromAsync(2, cancellationToken);

        Assert.Equal(
            1,
            await store.GetLastIndexAsync(cancellationToken));
        IRaftLogEntry? firstEntry =
            await store.GetEntryAsync(1, cancellationToken);
        Assert.Equal(new byte[] { 1, }, firstEntry!.Command.ToArray());
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await store.AppendAsync(
                new RaftLogEntry(3, 1, new byte[] { 3, }),
                cancellationToken));
    }

    [Fact]
    public async Task FileStore_PersistsEntriesAndTruncations()
    {
        string directory = Path.Combine(
            Path.GetTempPath(), $"teasuite-raft-{Guid.NewGuid():N}");
        string filePath = Path.Combine(directory, "raft.log");
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        try
        {
            using (FileRaftLogStore store = new(filePath))
            {
                await store.AppendAsync(
                    new RaftLogEntry(1, 1, new byte[] { 1, 2, }),
                    cancellationToken);
                await store.AppendAsync(
                    new RaftLogEntry(2, 2, new byte[] { 3, }),
                    cancellationToken);
                await store.TruncateFromAsync(2, cancellationToken);
            }

            using FileRaftLogStore reopened = new(filePath);
            Assert.Equal(
                1,
                await reopened.GetLastIndexAsync(cancellationToken));
            IRaftLogEntry? entry =
                await reopened.GetEntryAsync(1, cancellationToken);
            Assert.NotNull(entry);
            Assert.Equal(1, entry.Term);
            Assert.Equal(new byte[] { 1, 2, }, entry.Command.ToArray());
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, recursive: true);
            }
        }
    }

    [Fact]
    public async Task FileStore_PersistsNoOpEntryKind()
    {
        string directory = Path.Combine(
            Path.GetTempPath(), $"teasuite-raft-{Guid.NewGuid():N}");
        string filePath = Path.Combine(directory, "raft.log");
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        try
        {
            using (FileRaftLogStore store = new(filePath))
            {
                await store.AppendAsync(
                    RaftLogEntry.CreateNoOp(1, 2),
                    cancellationToken);
            }

            using FileRaftLogStore reopened = new(filePath);
            IRaftLogEntry? entry =
                await reopened.GetEntryAsync(1, cancellationToken);

            Assert.NotNull(entry);
            Assert.True(entry.IsNoOp);
            Assert.Empty(entry.Command.ToArray());
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, recursive: true);
            }
        }
    }

    [Fact]
    public async Task FileStore_RecoversCompleteEntriesAfterTruncatedTail()
    {
        string directory = Path.Combine(
            Path.GetTempPath(), $"teasuite-raft-{Guid.NewGuid():N}");
        string filePath = Path.Combine(directory, "raft.log");
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        try
        {
            using (FileRaftLogStore store = new(filePath))
            {
                await store.AppendAsync(
                    new RaftLogEntry(1, 1, new byte[] { 4, }),
                    cancellationToken);
            }

            // Simulate stopping partway through the next record header.
            await using (FileStream stream = new(
                filePath,
                FileMode.Append,
                FileAccess.Write,
                FileShare.None))
            {
                await stream.WriteAsync(
                    new byte[] { 1, 2, 3, },
                    cancellationToken);
            }

            using FileRaftLogStore reopened = new(filePath);
            Assert.Equal(
                1,
                await reopened.GetLastIndexAsync(cancellationToken));
            IRaftLogEntry? entry =
                await reopened.GetEntryAsync(1, cancellationToken);
            Assert.Equal(new byte[] { 4, }, entry!.Command.ToArray());
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, recursive: true);
            }
        }
    }

    [Fact]
    public void FileStateStore_PersistsTermAndVote()
    {
        string directory = Path.Combine(
            Path.GetTempPath(), $"teasuite-raft-{Guid.NewGuid():N}");
        string filePath = Path.Combine(directory, "raft.state");
        try
        {
            FileRaftStateStore store = new(filePath);
            store.Save(new RaftPersistentState(7, "node-a"));

            // Loading from a new store instance simulates a node restart.
            RaftPersistentState reopened =
                new FileRaftStateStore(filePath).Load();
            Assert.Equal(new RaftPersistentState(7, "node-a"), reopened);
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, recursive: true);
            }
        }
    }

    [Fact]
    public void FileStateStore_RejectsInvalidState()
    {
        string directory = Path.Combine(
            Path.GetTempPath(), $"teasuite-raft-{Guid.NewGuid():N}");
        string filePath = Path.Combine(directory, "raft.state");
        try
        {
            FileRaftStateStore store = new(filePath);
            Assert.Throws<ArgumentOutOfRangeException>(
                () => store.Save(new RaftPersistentState(-1, null)));
            Assert.Throws<ArgumentNullException>(
                () => store.Save(null!));

            Directory.CreateDirectory(directory);
            const string invalidState =
                """{"CurrentTerm":-1,"VotedFor":null}""";
            File.WriteAllText(filePath, invalidState);
            Assert.Throws<InvalidDataException>(
                () => store.Load());
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, recursive: true);
            }
        }
    }

    [Fact]
    public async Task FileStore_RejectsInvalidOperationsAndDisposedUse()
    {
        string directory = Path.Combine(
            Path.GetTempPath(), $"teasuite-raft-{Guid.NewGuid():N}");
        string filePath = Path.Combine(directory, "raft.log");
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        try
        {
            FileRaftLogStore store = new(filePath);
            Assert.Null(await store.GetEntryAsync(0, cancellationToken));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
                async () => await store.ReadFromAsync(
                    0, cancellationToken));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
                async () => await store.TruncateFromAsync(
                    0, cancellationToken));
            await Assert.ThrowsAsync<ArgumentNullException>(
                async () => await store.AppendAsync(
                    null!, cancellationToken));

            store.Dispose();
            await Assert.ThrowsAsync<ObjectDisposedException>(
                async () => await store.GetLastIndexAsync(
                    cancellationToken));
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, recursive: true);
            }
        }
    }
}
