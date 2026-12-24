using System.Collections.Immutable;
using System.Diagnostics;

namespace TeaSuite.Raft;

/// <summary>
/// Runs the Raft election, replication, and commit rules for one cluster
/// member.
/// </summary>
/// <remarks>
/// The caller supplies stable membership and runs <see cref="RunAsync"/> to
/// enable automatic elections and heartbeats. RPC requests and responses are
/// handled through the configured transport.
/// </remarks>
public sealed class RaftNode
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly string _id;
    private readonly ImmutableHashSet<string> _members;
    private readonly IRaftLogStore _logStore;
    private readonly IRaftStateStore _stateStore;
    private readonly IRaftRpcTransport _rpcTransport;
    private readonly RaftNodeOptions _options;
    private readonly Func<RaftSnapshot, CancellationToken, ValueTask>? _snapshotInstaller;
    private readonly HashSet<string> _votesReceived = [];
    private readonly Dictionary<string, long> _nextIndex = [];
    private readonly Dictionary<string, long> _matchIndex = [];
    private readonly Dictionary<string, SemaphoreSlim> _replicationGates = [];
    private long _currentTerm;
    private string? _votedFor;
    private long _commitIndex;
    private RaftRole _role;
    private string? _leaderId;
    private RaftSnapshot? _snapshot;
    private bool _snapshotInitialized;
    private bool _snapshotInstallPending;
    private TimeSpan _electionTimeout;
    private long _electionTimerResetTimestamp;
    private int _isRunning;

    /// <summary>
    /// Creates a node with its configured cluster membership and storage.
    /// </summary>
    /// <param name="id">
    /// This node's unique member identifier.
    /// </param>
    /// <param name="members">
    /// The fixed set of member identifiers.
    /// </param>
    /// <param name="logStore">
    /// The node's log storage.
    /// </param>
    /// <param name="stateStore">
    /// The node's persistent term and vote storage.
    /// </param>
    /// <param name="rpcTransport">
    /// The transport used to send RPCs to other cluster members.
    /// </param>
    /// <param name="options">
    /// The election and heartbeat timing options, or null for defaults.
    /// </param>
    /// <param name="snapshotInstaller">
    /// Applies an installed snapshot to the application state machine. The
    /// callback must be idempotent and must not call back into this node.
    /// </param>
    /// <exception cref="ArgumentException">
    /// Thrown when this node is not in the membership or an identifier
    /// is empty, or the heartbeat interval is not shorter than the minimum
    /// election timeout.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// Thrown when configured time intervals are non-positive or the maximum
    /// election timeout is less than the minimum.
    /// </exception>
    /// <exception cref="InvalidDataException">
    /// Thrown when the stored current term is negative.
    /// </exception>
    public RaftNode(
        string id,
        IEnumerable<string> members,
        IRaftLogStore logStore,
        IRaftStateStore stateStore,
        IRaftRpcTransport rpcTransport,
        RaftNodeOptions? options = null,
        Func<RaftSnapshot, CancellationToken, ValueTask>? snapshotInstaller = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id);
        ArgumentNullException.ThrowIfNull(members);
        ArgumentNullException.ThrowIfNull(logStore);
        ArgumentNullException.ThrowIfNull(stateStore);
        ArgumentNullException.ThrowIfNull(rpcTransport);

        _id = id;
        _members = ImmutableHashSet.CreateRange(StringComparer.Ordinal, members);
        if (!_members.Contains(id))
        {
            throw new ArgumentException(
                "The cluster members must include this node.", nameof(members));
        }

        if (_members.Any(string.IsNullOrWhiteSpace))
        {
            throw new ArgumentException(
                "Cluster member identifiers cannot be empty.", nameof(members));
        }

        _logStore = logStore;
        _stateStore = stateStore;
        _rpcTransport = rpcTransport;
        _options = options ?? new RaftNodeOptions();
        _snapshotInstaller = snapshotInstaller;
        _options.Validate();
        foreach (string member in _members)
        {
            if (member != _id)
            {
                _replicationGates.Add(member, new SemaphoreSlim(1, 1));
            }
        }

        RaftPersistentState persistentState = stateStore.Load();
        if (persistentState.CurrentTerm < 0)
        {
            throw new InvalidDataException(
                "The persisted current term cannot be negative.");
        }

        _currentTerm = persistentState.CurrentTerm;
        _votedFor = persistentState.VotedFor;
        _role = RaftRole.Follower;
    }

    /// <summary>
    /// Gets this node's member identifier.
    /// </summary>
    public string Id => _id;

    /// <summary>
    /// Gets the latest term observed by this node.
    /// </summary>
    public long CurrentTerm => _currentTerm;

    /// <summary>
    /// Gets this node's current role.
    /// </summary>
    public RaftRole Role => _role;

    /// <summary>
    /// Gets the known leader identifier, if one is known.
    /// </summary>
    public string? LeaderId => _leaderId;

    /// <summary>
    /// Gets the highest log index known to be committed.
    /// </summary>
    public long CommitIndex => _commitIndex;

    /// <summary>
    /// Gets the latest installed state-machine snapshot, if one exists.
    /// </summary>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// The latest snapshot or null when no snapshot has been installed.
    /// </returns>
    public async ValueTask<RaftSnapshot?> GetSnapshotAsync(
        CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await EnsureSnapshotInitializedAsync(cancellationToken)
                .ConfigureAwait(false);
            return _snapshot;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Persists a snapshot and compacts its covered log prefix.
    /// </summary>
    /// <remarks>
    /// The caller must ensure its state machine has applied every entry
    /// through <paramref name="lastIncludedIndex"/> before calling.
    /// </remarks>
    /// <param name="lastIncludedIndex">
    /// The highest applied and committed index represented by the snapshot.
    /// </param>
    /// <param name="data">
    /// The serialized state-machine data.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// The installed snapshot.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// Thrown when the index is not newer than the existing snapshot.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// Thrown when the index has not been committed or is absent from the log.
    /// </exception>
    public async ValueTask<RaftSnapshot> CreateSnapshotAsync(
        long lastIncludedIndex,
        ReadOnlyMemory<byte> data,
        CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await EnsureSnapshotInitializedAsync(cancellationToken)
                .ConfigureAwait(false);
            if (lastIncludedIndex < 1
                || lastIncludedIndex <= (_snapshot?.LastIncludedIndex ?? 0))
            {
                throw new ArgumentOutOfRangeException(
                    nameof(lastIncludedIndex),
                    "The snapshot index must advance the current snapshot.");
            }

            if (lastIncludedIndex > _commitIndex)
            {
                throw new InvalidOperationException(
                    "A snapshot cannot include uncommitted entries.");
            }

            IRaftLogEntry? entry = await _logStore.GetEntryAsync(
                lastIncludedIndex, cancellationToken).ConfigureAwait(false);
            if (entry is null)
            {
                throw new InvalidOperationException(
                    "The snapshot index is not present in the retained log.");
            }

            RaftSnapshot snapshot = new(lastIncludedIndex, entry.Term, data);
            await _logStore.InstallSnapshotAsync(snapshot, cancellationToken)
                .ConfigureAwait(false);
            _snapshot = snapshot;
            return snapshot;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Runs this node's election and heartbeat timers until cancellation.
    /// </summary>
    /// <remarks>
    /// Start this once for the lifetime of the node. Transport failures
    /// propagate to the caller, and the election timeout is randomized
    /// between the configured minimum and maximum.
    /// </remarks>
    /// <param name="cancellationToken">
    /// A token that stops the timers and cancels outstanding RPCs.
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// Thrown when the timer loop is already running.
    /// </exception>
    public async Task RunAsync(
        CancellationToken cancellationToken = default)
    {
        if (Interlocked.CompareExchange(ref _isRunning, 1, 0) != 0)
        {
            throw new InvalidOperationException(
                "The Raft node timer loop is already running.");
        }

        try
        {
            await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                await EnsureSnapshotInitializedAsync(cancellationToken)
                    .ConfigureAwait(false);
                ResetElectionTimer();
            }
            finally
            {
                _gate.Release();
            }

            using PeriodicTimer timer = new(_options.HeartbeatInterval);
            while (await timer.WaitForNextTickAsync(cancellationToken)
                .ConfigureAwait(false))
            {
                await ReplicatePeersAsync(
                    false, cancellationToken).ConfigureAwait(false);
                await StartElectionAsync(
                    true, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            Volatile.Write(ref _isRunning, 0);
        }
    }

    /// <summary>
    /// Starts an election, optionally requiring that its timeout has elapsed.
    /// </summary>
    /// <param name="onlyAfterTimeout">
    /// Whether to start only if this node is not leader and its election
    /// timeout has elapsed.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// Whether an election was started.
    /// </returns>
    private async ValueTask<bool> StartElectionAsync(
        bool onlyAfterTimeout,
        CancellationToken cancellationToken)
    {
        RequestVoteRequest request;
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await EnsureSnapshotInitializedAsync(cancellationToken)
                .ConfigureAwait(false);
            if (onlyAfterTimeout
                && (_role == RaftRole.Leader || !HasElectionTimedOut()))
            {
                return false;
            }

            long newTerm = checked(_currentTerm + 1);
            _stateStore.Save(new RaftPersistentState(newTerm, _id));
            _currentTerm = newTerm;
            _votedFor = _id;
            _role = RaftRole.Candidate;
            _leaderId = null;
            ResetElectionTimer();
            _votesReceived.Clear();
            _votesReceived.Add(_id);

            // A one-member cluster needs no remote vote response.
            if (_votesReceived.Count >= MajorityCount)
            {
                await BecomeLeaderAsync(cancellationToken)
                    .ConfigureAwait(false);
            }

            (long lastLogIndex, long lastLogTerm) =
                await GetLastLogMetadataAsync(cancellationToken)
                    .ConfigureAwait(false);
            request = new RequestVoteRequest(
                _id, _currentTerm, lastLogIndex, lastLogTerm);
        }
        finally
        {
            _gate.Release();
        }

        Task[] voteRequests = _replicationGates.Keys
            .Select(peerId =>
                SendRequestVoteAsync(peerId, request, cancellationToken))
            .ToArray();
        await Task.WhenAll(voteRequests).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Evaluates a candidate's request and returns this node's vote.
    /// </summary>
    /// <param name="request">
    /// The candidate's term and last-log metadata.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// The response carrying this node's current term and vote.
    /// </returns>
    public async ValueTask<RequestVoteResponse> HandleRequestVoteAsync(
        RequestVoteRequest request,
        CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await EnsureSnapshotInitializedAsync(cancellationToken)
                .ConfigureAwait(false);
            return await ProcessVoteRequestAsync(
                request,
                cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Validates and processes a vote request while holding the node gate.
    /// </summary>
    /// <param name="request">
    /// The candidate's term and last-log metadata.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels storage operations.
    /// </param>
    /// <returns>
    /// The response carrying this node's current term and vote.
    /// </returns>
    private async ValueTask<RequestVoteResponse> ProcessVoteRequestAsync(
        RequestVoteRequest request,
        CancellationToken cancellationToken)
    {
        if (!IsValidVoteRequest(request))
        {
            return CreateVoteResponse(false);
        }

        if (request.Term > _currentTerm)
        {
            UpdateTerm(request.Term);
        }

        if (request.Term < _currentTerm)
        {
            return CreateVoteResponse(false);
        }

        (long lastLogIndex, long lastLogTerm) =
            await GetLastLogMetadataAsync(cancellationToken)
                .ConfigureAwait(false);
        if (!IsCandidateLogUpToDate(request, lastLogIndex, lastLogTerm)
            || !CanVoteFor(request.CandidateId))
        {
            return CreateVoteResponse(false);
        }

        PersistVote(request.CandidateId);
        return CreateVoteResponse(true);
    }

    /// <summary>
    /// Checks candidate membership and request metadata constraints.
    /// </summary>
    /// <param name="request">
    /// The vote request to validate.
    /// </param>
    /// <returns>
    /// True when the request contains valid candidate metadata.
    /// </returns>
    private bool IsValidVoteRequest(RequestVoteRequest request)
    {
        return _members.Contains(request.CandidateId)
            && request.Term >= 0
            && request.LastLogIndex >= 0
            && request.LastLogTerm >= 0
            && request.LastLogTerm <= request.Term;
    }

    /// <summary>
    /// Processes an incoming leader snapshot and restores the local state
    /// machine after the snapshot is durably installed.
    /// </summary>
    /// <param name="request">
    /// The leader's term and snapshot.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels storage or application operations.
    /// </param>
    /// <returns>
    /// The current term and whether the snapshot was accepted.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown when a new snapshot requires installation but no application
    /// installer was configured.
    /// </exception>
    public async ValueTask<InstallSnapshotResponse>
        HandleInstallSnapshotAsync(
        InstallSnapshotRequest request,
        CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (string.IsNullOrWhiteSpace(request.LeaderId)
                || !_members.Contains(request.LeaderId)
                || request.Term < 0
                || request.Snapshot is null
                || request.Snapshot.LastIncludedTerm > request.Term
                || request.Term < _currentTerm)
            {
                return new InstallSnapshotResponse(_currentTerm, false);
            }

            await EnsureSnapshotInitializedAsync(cancellationToken)
                .ConfigureAwait(false);
            if (request.Term > _currentTerm)
            {
                UpdateTerm(request.Term);
            }

            _role = RaftRole.Follower;
            _leaderId = request.LeaderId;
            ResetElectionTimer();

            if (_snapshot is not null
                && _snapshot.LastIncludedIndex == request.Snapshot.LastIncludedIndex
                && _snapshot.LastIncludedTerm != request.Snapshot.LastIncludedTerm)
            {
                return new InstallSnapshotResponse(_currentTerm, false);
            }

            if (_snapshot is not null
                && _snapshot.LastIncludedIndex == request.Snapshot.LastIncludedIndex
                && _snapshot.LastIncludedTerm == request.Snapshot.LastIncludedTerm)
            {
                if (_snapshotInstallPending && _snapshotInstaller is not null)
                {
                    await _snapshotInstaller(_snapshot, cancellationToken)
                        .ConfigureAwait(false);
                    _snapshotInstallPending = false;
                }

                return new InstallSnapshotResponse(_currentTerm, true);
            }

            if (request.Snapshot.LastIncludedIndex <= _commitIndex)
            {
                return new InstallSnapshotResponse(_currentTerm, true);
            }

            if (_snapshotInstaller is null)
            {
                throw new InvalidOperationException(
                    "A snapshot installer is required to receive snapshots.");
            }

            await _logStore.InstallSnapshotAsync(request.Snapshot, cancellationToken)
                .ConfigureAwait(false);
            _snapshot = request.Snapshot;
            _commitIndex = request.Snapshot.LastIncludedIndex;
            _snapshotInstallPending = true;
            await _snapshotInstaller(request.Snapshot, cancellationToken)
                .ConfigureAwait(false);
            _snapshotInstallPending = false;
            return new InstallSnapshotResponse(_currentTerm, true);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Reads the current last log index and its term.
    /// </summary>
    /// <param name="cancellationToken">
    /// A token that cancels storage operations.
    /// </param>
    /// <returns>
    /// The last log index and term, using zeroes when no log or snapshot
    /// exists.
    /// </returns>
    private async ValueTask<(long Index, long Term)>
        GetLastLogMetadataAsync(CancellationToken cancellationToken)
    {
        long lastLogIndex = await _logStore
            .GetLastIndexAsync(cancellationToken).ConfigureAwait(false);
        if (lastLogIndex == 0)
        {
            return (0, 0);
        }

        IRaftLogEntry? lastEntry = await _logStore.GetEntryAsync(
            lastLogIndex,
            cancellationToken).ConfigureAwait(false);
        long lastTerm = lastEntry?.Term
            ?? (_snapshot?.LastIncludedIndex == lastLogIndex
                ? _snapshot.LastIncludedTerm
                : 0);
        return (lastLogIndex, lastTerm);
    }

    private async ValueTask<long?> GetEntryTermAsync(
        long index,
        CancellationToken cancellationToken)
    {
        IRaftLogEntry? entry = await _logStore.GetEntryAsync(index, cancellationToken)
            .ConfigureAwait(false);
        if (entry is not null)
        {
            return entry.Term;
        }

        return _snapshot?.LastIncludedIndex == index
            ? _snapshot.LastIncludedTerm
            : null;
    }

    private async ValueTask EnsureSnapshotInitializedAsync(
        CancellationToken cancellationToken)
    {
        if (_snapshotInitialized)
        {
            return;
        }

        _snapshot = await _logStore.GetSnapshotAsync(cancellationToken)
            .ConfigureAwait(false);
        if (_snapshot is not null)
        {
            _commitIndex = Math.Max(_commitIndex, _snapshot.LastIncludedIndex);
        }

        _snapshotInitialized = true;
    }

    /// <summary>
    /// Compares candidate log metadata using Raft's freshness ordering.
    /// </summary>
    /// <param name="request">
    /// The candidate's vote request.
    /// </param>
    /// <param name="lastLogIndex">
    /// This node's last log index.
    /// </param>
    /// <param name="lastLogTerm">
    /// This node's last log term.
    /// </param>
    /// <returns>
    /// True when the candidate's log is at least as up-to-date.
    /// </returns>
    private static bool IsCandidateLogUpToDate(
        RequestVoteRequest request,
        long lastLogIndex,
        long lastLogTerm)
    {
        return request.LastLogTerm > lastLogTerm
            || (request.LastLogTerm == lastLogTerm
                && request.LastLogIndex >= lastLogIndex);
    }

    /// <summary>
    /// Checks whether this node may vote for the candidate in this term.
    /// </summary>
    /// <param name="candidateId">
    /// The candidate requesting the vote.
    /// </param>
    /// <returns>
    /// True when no vote has been cast or this candidate already has it.
    /// </returns>
    private bool CanVoteFor(string candidateId)
    {
        return _votedFor is null || _votedFor == candidateId;
    }

    /// <summary>
    /// Persists a granted vote and updates follower election state.
    /// </summary>
    /// <param name="candidateId">
    /// The candidate receiving this node's vote.
    /// </param>
    private void PersistVote(string candidateId)
    {
        _stateStore.Save(new RaftPersistentState(
            _currentTerm, candidateId));
        _votedFor = candidateId;
        _role = RaftRole.Follower;
        _leaderId = null;
        ResetElectionTimer();
    }

    private RequestVoteResponse CreateVoteResponse(bool granted)
    {
        return new RequestVoteResponse(_currentTerm, granted);
    }

    /// <summary>
    /// Records a peer's vote response and becomes leader after a majority.
    /// </summary>
    /// <param name="peerId">
    /// The member that returned the response.
    /// </param>
    /// <param name="response">
    /// The peer's vote response.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    private async ValueTask HandleRequestVoteResponseAsync(
        string peerId,
        RequestVoteResponse response,
        CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        bool becameLeader = false;
        try
        {
            EnsurePeer(peerId);
            if (response.Term > _currentTerm)
            {
                UpdateTerm(response.Term);
                ResetElectionTimer();
                return;
            }

            if (_role != RaftRole.Candidate ||
                response.Term != _currentTerm ||
                !response.VoteGranted)
            {
                return;
            }

            _votesReceived.Add(peerId);
            if (_votesReceived.Count >= MajorityCount)
            {
                await BecomeLeaderAsync(cancellationToken)
                    .ConfigureAwait(false);
                becameLeader = true;
            }
        }
        finally
        {
            _gate.Release();
        }

        if (becameLeader)
        {
            await ReplicatePeersAsync(false, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    private async ValueTask ReplicatePeersAsync(
        bool requireLeader,
        CancellationToken cancellationToken)
    {
        string[] peerIds;
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_role != RaftRole.Leader)
            {
                if (requireLeader)
                {
                    EnsureLeader();
                }

                return;
            }

            peerIds = _replicationGates.Keys.ToArray();
        }
        finally
        {
            _gate.Release();
        }

        Task[] replications = peerIds
            .Select(peerId => ReplicateToPeerAsync(peerId, cancellationToken))
            .ToArray();
        await Task.WhenAll(replications).ConfigureAwait(false);
    }

    /// <summary>
    /// Processes a leader's append-entries request and updates the local log.
    /// </summary>
    /// <param name="request">
    /// The leader's term, prefix, entries, and commit index.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// Whether the prefix matched and, if not, a suggested conflict index.
    /// </returns>
    public async ValueTask<AppendEntriesResponse> HandleAppendEntriesAsync(
        AppendEntriesRequest request,
        CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await EnsureSnapshotInitializedAsync(cancellationToken)
                .ConfigureAwait(false);
            if (!IsValidAppendEntriesRequest(request))
            {
                return new AppendEntriesResponse(_currentTerm, false, 0, 1);
            }

            if (request.Term < _currentTerm)
            {
                long lastIndex = await _logStore
                    .GetLastIndexAsync(cancellationToken).ConfigureAwait(false);
                return new AppendEntriesResponse(
                    _currentTerm, false, 0, lastIndex + 1);
            }

            if (request.Term > _currentTerm)
            {
                UpdateTerm(request.Term);
            }

            _role = RaftRole.Follower;
            _leaderId = request.LeaderId;
            ResetElectionTimer();

            AppendEntriesResponse? prefixResponse =
                await MatchLogPrefixAsync(
                    request,
                    cancellationToken).ConfigureAwait(false);
            if (prefixResponse is not null)
            {
                return prefixResponse.Value;
            }

            AppendEntriesResponse? conflictResponse =
                await ValidateEntryConflictsAsync(
                    request,
                    cancellationToken).ConfigureAwait(false);
            if (conflictResponse is not null)
            {
                return conflictResponse.Value;
            }

            long matchIndex = await AppendEntriesBatchAsync(
                request,
                cancellationToken).ConfigureAwait(false);
            long currentLastIndex = await _logStore
                .GetLastIndexAsync(cancellationToken).ConfigureAwait(false);
            // A follower commits no farther than the leader's commit point or
            // the end of its own log.
            _commitIndex = Math.Max(
                _commitIndex, Math.Min(request.LeaderCommit, currentLastIndex));
            return new AppendEntriesResponse(_currentTerm, true, matchIndex, 0);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Updates leader replication indexes from a peer's append response.
    /// </summary>
    /// <param name="peerId">
    /// The member that returned the response.
    /// </param>
    /// <param name="request">
    /// The append-entries request paired with the response.
    /// </param>
    /// <param name="response">
    /// The peer's append-entries response.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// Whether a conflict response lowered the next index and should be
    /// retried.
    /// </returns>
    private async ValueTask<bool> HandleAppendEntriesResponseAsync(
        string peerId,
        AppendEntriesRequest request,
        AppendEntriesResponse response,
        CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            EnsurePeer(peerId);
            if (response.Term > _currentTerm)
            {
                UpdateTerm(response.Term);
                ResetElectionTimer();
                return false;
            }

            if (_role != RaftRole.Leader
                || request.Term != _currentTerm
                || response.Term != _currentTerm)
            {
                return false;
            }

            long lastLogIndex = await _logStore
                .GetLastIndexAsync(cancellationToken).ConfigureAwait(false);
            if (response.Success)
            {
                // Only count indexes in the request actually sent to this peer.
                long sentLastIndex = request.Entries.Count == 0
                    ? request.PreviousLogIndex
                    : request.Entries[^1].Index;
                long matchIndex = Math.Min(
                    response.MatchIndex, sentLastIndex);
                matchIndex = Math.Min(matchIndex, lastLogIndex);
                _matchIndex[peerId] = Math.Max(
                    _matchIndex.GetValueOrDefault(peerId), matchIndex);
                _nextIndex[peerId] = _matchIndex[peerId] + 1;
                await AdvanceCommitIndexAsync(cancellationToken)
                    .ConfigureAwait(false);
                return false;
            }

            long previousNextIndex = _nextIndex.GetValueOrDefault(
                peerId, lastLogIndex + 1);
            long nextIndex = response.ConflictIndex > 0
                ? Math.Min(response.ConflictIndex, lastLogIndex + 1)
                : Math.Max(1, previousNextIndex - 1);
            _nextIndex[peerId] = Math.Max(1, nextIndex);
            return _nextIndex[peerId] < previousNextIndex;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Appends a command to this leader's local log.
    /// </summary>
    /// <remarks>
    /// The entry is appended before replication begins. Transport exceptions
    /// propagate but do not remove the local entry.
    /// </remarks>
    /// <param name="command">
    /// The opaque serialized command to replicate.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// The newly appended entry; it may not yet be committed.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown when this node is not leader.
    /// </exception>
    public async ValueTask<RaftLogEntry> ProposeAsync(
        ReadOnlyMemory<byte> command,
        CancellationToken cancellationToken = default)
    {
        RaftLogEntry entry;
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await EnsureSnapshotInitializedAsync(cancellationToken)
                .ConfigureAwait(false);
            EnsureLeader();
            long index = await _logStore
                .GetLastIndexAsync(cancellationToken).ConfigureAwait(false) + 1;
            entry = new RaftLogEntry(index, _currentTerm, command);
            await _logStore.AppendAsync(entry, cancellationToken)
                .ConfigureAwait(false);
            if (MajorityCount == 1)
            {
                // The local copy is the entire quorum for a single-node
                // cluster.
                _commitIndex = index;
            }
        }
        finally
        {
            _gate.Release();
        }

        if (MajorityCount > 1)
        {
            await ReplicatePeersAsync(false, cancellationToken)
                .ConfigureAwait(false);
        }

        return entry;
    }

    /// <summary>
    /// Reads committed entries beginning at a one-based log index.
    /// </summary>
    /// <param name="fromIndex">
    /// The first index to read.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// Committed entries at or after <paramref name="fromIndex"/>. Entries
    /// marked <see cref="IRaftLogEntry.IsNoOp"/> <b>must not</b> be applied to
    /// the state machine.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// Thrown when <paramref name="fromIndex"/> is less than one.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// Thrown when <paramref name="fromIndex"/> is covered by the installed
    /// snapshot.
    /// </exception>
    public async ValueTask<IReadOnlyList<IRaftLogEntry>>
        ReadCommittedEntriesAsync(
        long fromIndex,
        CancellationToken cancellationToken = default)
    {
        if (fromIndex < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(fromIndex), "Log indexes start at 1.");
        }

        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await EnsureSnapshotInitializedAsync(cancellationToken)
                .ConfigureAwait(false);
            if (fromIndex <= (_snapshot?.LastIncludedIndex ?? 0))
            {
                throw new InvalidOperationException(
                    "The requested entries are covered by the snapshot.");
            }

            if (fromIndex > _commitIndex)
            {
                return Array.Empty<IRaftLogEntry>();
            }

            IReadOnlyList<IRaftLogEntry> entries =
                await _logStore.ReadFromAsync(
                fromIndex, cancellationToken).ConfigureAwait(false);
            int committedCount = (int)Math.Min(
                entries.Count, _commitIndex - fromIndex + 1);
            return entries.Take(committedCount).ToList();
        }
        finally
        {
            _gate.Release();
        }
    }

    private int MajorityCount => (_members.Count / 2) + 1;

    private void ResetElectionTimer()
    {
        long minimumTicks = _options.MinimumElectionTimeout.Ticks;
        long maximumTicks = _options.MaximumElectionTimeout.Ticks;
        long tickRange = maximumTicks - minimumTicks;
        long timeoutTicks = tickRange == 0
            ? minimumTicks
            : minimumTicks + Random.Shared.NextInt64(tickRange + 1);
        _electionTimeout = TimeSpan.FromTicks(timeoutTicks);
        _electionTimerResetTimestamp = Stopwatch.GetTimestamp();
    }

    private bool HasElectionTimedOut()
    {
        return Stopwatch.GetElapsedTime(_electionTimerResetTimestamp)
            >= _electionTimeout;
    }

    private async Task SendRequestVoteAsync(
        string peerId,
        RequestVoteRequest request,
        CancellationToken cancellationToken)
    {
        RequestVoteResponse response = await _rpcTransport
            .SendRequestVoteAsync(peerId, request, cancellationToken)
            .ConfigureAwait(false);
        await HandleRequestVoteResponseAsync(
            peerId, response, cancellationToken).ConfigureAwait(false);
    }

    private async Task ReplicateToPeerAsync(
        string peerId,
        CancellationToken cancellationToken)
    {
        SemaphoreSlim replicationGate = _replicationGates[peerId];
        await replicationGate
            .WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            while (true)
            {
                InstallSnapshotRequest? snapshotRequest =
                    await CreateInstallSnapshotRequestAsync(peerId, cancellationToken)
                        .ConfigureAwait(false);
                if (snapshotRequest is not null)
                {
                    InstallSnapshotResponse snapshotResponse =
                        await _rpcTransport.SendInstallSnapshotAsync(
                            peerId,
                            snapshotRequest.Value,
                            cancellationToken).ConfigureAwait(false);
                    bool retrySnapshot =
                        await HandleInstallSnapshotResponseAsync(
                            peerId,
                            snapshotRequest.Value,
                            snapshotResponse,
                            cancellationToken).ConfigureAwait(false);
                    if (retrySnapshot)
                    {
                        continue;
                    }

                    return;
                }

                AppendEntriesRequest? request =
                    await CreateAppendEntriesRequestAsync(
                        peerId, cancellationToken).ConfigureAwait(false);
                if (request is null)
                {
                    return;
                }

                AppendEntriesResponse response = await _rpcTransport
                    .SendAppendEntriesAsync(
                        peerId, request.Value, cancellationToken)
                    .ConfigureAwait(false);
                bool retry = await HandleAppendEntriesResponseAsync(
                    peerId, request.Value, response, cancellationToken)
                    .ConfigureAwait(false);
                if (!retry)
                {
                    return;
                }
            }
        }
        finally
        {
            replicationGate.Release();
        }
    }

    private async ValueTask<InstallSnapshotRequest?>
        CreateInstallSnapshotRequestAsync(
        string peerId,
        CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            long nextIndex = _nextIndex.GetValueOrDefault(peerId);
            if (_role != RaftRole.Leader
                || _snapshot is null
                || nextIndex > _snapshot.LastIncludedIndex)
            {
                return null;
            }

            return new InstallSnapshotRequest(_id, _currentTerm, _snapshot);
        }
        finally
        {
            _gate.Release();
        }
    }

    private async ValueTask<bool> HandleInstallSnapshotResponseAsync(
        string peerId,
        InstallSnapshotRequest request,
        InstallSnapshotResponse response,
        CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            EnsurePeer(peerId);
            if (response.Term > _currentTerm)
            {
                UpdateTerm(response.Term);
                ResetElectionTimer();
                return false;
            }

            if (!response.Success
                || _role != RaftRole.Leader
                || request.Term != _currentTerm
                || response.Term != _currentTerm)
            {
                return false;
            }

            long index = request.Snapshot.LastIncludedIndex;
            _matchIndex[peerId] = Math.Max(_matchIndex.GetValueOrDefault(peerId), index);
            _nextIndex[peerId] = _matchIndex[peerId] + 1;
            await AdvanceCommitIndexAsync(cancellationToken)
                .ConfigureAwait(false);
            return true;
        }
        finally
        {
            _gate.Release();
        }
    }

    private async ValueTask<AppendEntriesRequest?>
        CreateAppendEntriesRequestAsync(
        string peerId,
        CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_role != RaftRole.Leader)
            {
                return null;
            }

            long lastLogIndex = await _logStore
                .GetLastIndexAsync(cancellationToken).ConfigureAwait(false);
            long nextIndex = _nextIndex.GetValueOrDefault(
                peerId, lastLogIndex + 1);
            if (nextIndex <= (_snapshot?.LastIncludedIndex ?? 0))
            {
                return null;
            }

            long previousLogIndex = nextIndex - 1;
            IRaftLogEntry? previousEntry = previousLogIndex == 0
                ? null
                : await _logStore.GetEntryAsync(
                    previousLogIndex, cancellationToken).ConfigureAwait(false);
            long previousLogTerm = previousEntry?.Term
                ?? (_snapshot?.LastIncludedIndex == previousLogIndex
                    ? _snapshot.LastIncludedTerm
                    : 0);
            IReadOnlyList<IRaftLogEntry> entries = await _logStore
                .ReadFromAsync(nextIndex, cancellationToken)
                .ConfigureAwait(false);
            return new AppendEntriesRequest(
                _id,
                _currentTerm,
                previousLogIndex,
                previousLogTerm,
                entries,
                _commitIndex);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Checks that an append-entries request has valid identifiers and values.
    /// </summary>
    /// <param name="request">
    /// The append-entries request to validate.
    /// </param>
    /// <returns>
    /// True when the request is structurally valid.
    /// </returns>
    private bool IsValidAppendEntriesRequest(
        AppendEntriesRequest request)
    {
        return _members.Contains(request.LeaderId)
            && request.Term >= 0
            && request.PreviousLogIndex >= 0
            && request.PreviousLogTerm >= 0
            && request.PreviousLogTerm <= request.Term
            && request.LeaderCommit >= 0
            && request.Entries is not null;
    }

    /// <summary>
    /// Matches the request prefix and validates batch indexes and terms.
    /// </summary>
    /// <param name="request">
    /// The append-entries request to match.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// A failure response, or null when the prefix is valid.
    /// </returns>
    private async ValueTask<AppendEntriesResponse?> MatchLogPrefixAsync(
        AppendEntriesRequest request,
        CancellationToken cancellationToken)
    {
        long lastLogIndex = await _logStore
            .GetLastIndexAsync(cancellationToken).ConfigureAwait(false);
        long snapshotIndex = _snapshot?.LastIncludedIndex ?? 0;
        if (request.PreviousLogIndex < snapshotIndex)
        {
            return new AppendEntriesResponse(_currentTerm, false, 0, snapshotIndex + 1);
        }

        if (request.PreviousLogIndex > lastLogIndex)
        {
            return new AppendEntriesResponse(_currentTerm, false, 0, lastLogIndex + 1);
        }

        if (request.PreviousLogIndex > 0)
        {
            long? previousTerm = await GetEntryTermAsync(
                request.PreviousLogIndex,
                cancellationToken).ConfigureAwait(false);
            if (previousTerm != request.PreviousLogTerm)
            {
                long conflictIndex =
                    await FindConflictIndexAsync(
                        request.PreviousLogIndex,
                        previousTerm,
                        cancellationToken).ConfigureAwait(false);
                return new AppendEntriesResponse(
                    _currentTerm, false, 0, conflictIndex);
            }
        }
        else if (request.PreviousLogTerm != 0)
        {
            return new AppendEntriesResponse(
                _currentTerm, false, 0, 1);
        }

        long expectedIndex = request.PreviousLogIndex + 1;
        foreach (IRaftLogEntry entry in request.Entries)
        {
            if (entry.Index != expectedIndex
                || entry.Term > request.Term)
            {
                return new AppendEntriesResponse(
                    _currentTerm, false, 0, expectedIndex);
            }

            expectedIndex++;
        }

        return null;
    }

    /// <summary>
    /// Finds the first index of a conflicting term in the local log.
    /// </summary>
    /// <param name="startIndex">
    /// The known conflicting index.
    /// </param>
    /// <param name="conflictTerm">
    /// The term stored at the conflicting index.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// The first index with the conflicting term.
    /// </returns>
    private async ValueTask<long> FindConflictIndexAsync(
        long startIndex,
        long? conflictTerm,
        CancellationToken cancellationToken)
    {
        long conflictIndex = startIndex;
        long snapshotIndex = _snapshot?.LastIncludedIndex ?? 0;
        while (conflictIndex > Math.Max(1, snapshotIndex))
        {
            long? precedingTerm = await GetEntryTermAsync(
                conflictIndex - 1,
                cancellationToken).ConfigureAwait(false);
            if (precedingTerm != conflictTerm)
            {
                break;
            }

            conflictIndex--;
        }

        return conflictIndex;
    }

    /// <summary>
    /// Rejects attempts to replace an entry that is already committed.
    /// </summary>
    /// <param name="request">
    /// The append-entries request containing replacement entries.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// A failure response, or null when replacements are allowed.
    /// </returns>
    private async ValueTask<AppendEntriesResponse?>
        ValidateEntryConflictsAsync(
        AppendEntriesRequest request,
        CancellationToken cancellationToken)
    {
        foreach (IRaftLogEntry entry in request.Entries)
        {
            IRaftLogEntry? existing =
                await _logStore.GetEntryAsync(
                    entry.Index,
                    cancellationToken).ConfigureAwait(false);
            if (existing is not null
                && existing.Term != entry.Term
                && entry.Index <= _commitIndex)
            {
                return new AppendEntriesResponse(
                    _currentTerm, false, 0, entry.Index);
            }
        }

        return null;
    }

    /// <summary>
    /// Replaces conflicting suffixes and appends missing entries.
    /// </summary>
    /// <param name="request">
    /// The append-entries request to apply.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// The highest log index covered by the batch.
    /// </returns>
    private async ValueTask<long> AppendEntriesBatchAsync(
        AppendEntriesRequest request,
        CancellationToken cancellationToken)
    {
        long expectedIndex = request.PreviousLogIndex + 1;
        foreach (IRaftLogEntry entry in request.Entries)
        {
            IRaftLogEntry? existing =
                await _logStore.GetEntryAsync(
                    entry.Index,
                    cancellationToken).ConfigureAwait(false);
            if (existing is not null && existing.Term != entry.Term)
            {
                await _logStore.TruncateFromAsync(
                    entry.Index,
                    cancellationToken).ConfigureAwait(false);
                existing = null;
            }

            if (existing is null)
            {
                await _logStore.AppendAsync(
                    entry,
                    cancellationToken).ConfigureAwait(false);
            }

            expectedIndex++;
        }

        return expectedIndex - 1;
    }

    private void EnsurePeer(string peerId)
    {
        if (peerId == _id || !_members.Contains(peerId))
        {
            throw new ArgumentException(
                "The identifier must be another member of this cluster.",
                nameof(peerId));
        }
    }

    private void EnsureLeader()
    {
        if (_role != RaftRole.Leader)
        {
            throw new InvalidOperationException(
                "Only a leader can perform this operation.");
        }
    }

    /// <summary>
    /// Persists and applies a higher term, resetting term-specific state.
    /// </summary>
    /// <param name="term">
    /// The higher term to apply.
    /// </param>
    private void UpdateTerm(long term)
    {
        if (term < _currentTerm)
        {
            throw new ArgumentOutOfRangeException(nameof(term));
        }

        // Persist the higher term before accepting work in that term.
        _stateStore.Save(new RaftPersistentState(term, null));
        _currentTerm = term;
        _votedFor = null;
        _role = RaftRole.Follower;
        _leaderId = null;
        _votesReceived.Clear();
        _nextIndex.Clear();
        _matchIndex.Clear();
    }

    /// <summary>
    /// Applies leader state and initializes replication indexes.
    /// </summary>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    private async ValueTask BecomeLeaderAsync(
        CancellationToken cancellationToken)
    {
        long lastLogIndex = await _logStore
            .GetLastIndexAsync(cancellationToken).ConfigureAwait(false);
        long barrierIndex = lastLogIndex + 1;
        // A current-term no-op lets a quorum commit the preceding log even
        // when every existing entry belongs to an earlier term.
        await _logStore.AppendAsync(
            RaftLogEntry.CreateNoOp(barrierIndex, _currentTerm),
            cancellationToken).ConfigureAwait(false);

        _role = RaftRole.Leader;
        _leaderId = _id;
        if (MajorityCount == 1)
        {
            _commitIndex = barrierIndex;
        }

        long next = barrierIndex;
        foreach (string member in _members)
        {
            if (member != _id)
            {
                _nextIndex[member] = next;
                _matchIndex[member] = 0;
            }
        }
    }

    /// <summary>
    /// Advances the commit index to the highest current-term quorum index.
    /// </summary>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    private async ValueTask AdvanceCommitIndexAsync(
        CancellationToken cancellationToken)
    {
        long lastLogIndex = await _logStore
            .GetLastIndexAsync(cancellationToken).ConfigureAwait(false);
        for (long index = lastLogIndex; index > _commitIndex; index--)
        {
            IRaftLogEntry? entry = await _logStore
                .GetEntryAsync(index, cancellationToken).ConfigureAwait(false);
            if (entry?.Term != _currentTerm)
            {
                continue;
            }

            // Raft advances the commit index by quorum only for a current-term
            // entry; committing it also commits all preceding entries.
            int replicatedCount = 1 + _matchIndex.Count(
                pair => pair.Value >= index);
            if (replicatedCount >= MajorityCount)
            {
                _commitIndex = index;
                return;
            }
        }
    }
}
