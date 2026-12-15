// Copyright (C) TidesDB
//
// Original Author: Alex Gaetano Padula
//
// Licensed under the Mozilla Public License, v. 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.mozilla.org/en-US/MPL/2.0/
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using Xunit;

namespace TidesDB.Tests;

/// <summary>
/// Transactions: the five isolation levels, snapshots and sequence reads, the read variants, the
/// latest read and write base, range and prefix deletes, timeouts, cross-thread aborts and
/// two-phase commit.
/// </summary>
public class TransactionTests : DatabaseTestBase
{
    // Isolation levels

    [Fact]
    public void ReadUncommitted_ReadsCommittedDataWithAnUnboundedCeiling()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "v"));

        using var txn = db.BeginTransaction(IsolationLevel.ReadUncommitted);
        Assert.Equal(ulong.MaxValue, txn.ReadSnapshot);
        Assert.Equal("v", S(txn.Get(cf, B("k"))));
    }

    [Fact]
    public void ReadCommitted_SeesACommitMadeAfterItBegan()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "old"));

        using var txn = db.BeginTransaction(IsolationLevel.ReadCommitted);
        Assert.Equal("old", S(txn.Get(cf, B("k"))));
        PutAll(db, cf, ("k", "new"));
        Assert.Equal("new", S(txn.Get(cf, B("k"))));
        txn.Commit();
    }

    [Fact]
    public void RepeatableRead_KeepsItsSnapshotAndRefusesAStaleRead()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "old"));

        using var txn = db.BeginTransaction(IsolationLevel.RepeatableRead);
        Assert.Equal("old", S(txn.Get(cf, B("k"))));
        PutAll(db, cf, ("k", "new"));
        Assert.Equal("old", S(txn.Get(cf, B("k"))));

        txn.Put(cf, B("other"), B("x"));
        var ex = Assert.Throws<TidesDBException>(() => txn.Commit());
        Assert.Equal(ErrorCode.Conflict, ex.ErrorCode);
    }

    [Fact]
    public void Snapshot_FirstCommitterWinsOnAWriteWriteConflict()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "0"));

        using var txn = db.BeginTransaction(IsolationLevel.Snapshot);
        Assert.Equal("0", S(txn.Get(cf, B("k"))));
        PutAll(db, cf, ("k", "1"));

        txn.Put(cf, B("k"), B("2"));
        var ex = Assert.Throws<TidesDBException>(() => txn.Commit());
        Assert.Equal(ErrorCode.Conflict, ex.ErrorCode);
        Assert.False(ex.IsRetryable);
        Assert.True(db.GetDbStats().TxnConflicts >= 1);
    }

    [Fact]
    public void Snapshot_AllowsAStaleReadWhenItWritesAnotherKey()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "old"));

        using var txn = db.BeginTransaction(IsolationLevel.Snapshot);
        Assert.Equal("old", S(txn.Get(cf, B("k"))));
        PutAll(db, cf, ("k", "new"));
        txn.Put(cf, B("other"), B("x"));
        txn.Commit();
    }

    [Fact]
    public void Serializable_RefusesAStaleRead()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "old"));

        using var txn = db.BeginTransaction(IsolationLevel.Serializable);
        Assert.Equal("old", S(txn.Get(cf, B("k"))));
        PutAll(db, cf, ("k", "new"));
        txn.Put(cf, B("other"), B("x"));

        var ex = Assert.Throws<TidesDBException>(() => txn.Commit());
        Assert.Equal(ErrorCode.Conflict, ex.ErrorCode);
    }

    [Fact]
    public void BeginTransaction_ForColumnFamily_UsesItsDefaultIsolation()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "rr", new ColumnFamilyConfig { DefaultIsolationLevel = IsolationLevel.RepeatableRead });
        PutAll(db, cf, ("k", "old"));

        using var txn = db.BeginTransaction(cf);
        var frozen = txn.ReadSnapshot;
        PutAll(db, cf, ("k", "new"));
        Assert.Equal(frozen, txn.ReadSnapshot);
        Assert.Equal("old", S(txn.Get(cf, B("k"))));
    }

    // Read variants

    [Fact]
    public void GetNoTrack_DoesNotAddToTheReadSet()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "old"));

        using var txn = db.BeginTransaction(IsolationLevel.Serializable);
        Assert.Equal("old", S(txn.GetNoTrack(cf, B("k"))));
        Assert.True(txn.Contains(cf, B("k")));
        PutAll(db, cf, ("k", "new"));
        txn.Put(cf, B("other"), B("x"));
        txn.Commit();
    }

    [Fact]
    public void Contains_ReportsPresenceAndAbsence()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "v"));

        using var txn = db.BeginTransaction();
        Assert.True(txn.Contains(cf, B("k")));
        Assert.False(txn.Contains(cf, B("missing")));
        Assert.Null(txn.GetNoTrack(cf, B("missing")));
    }

    [Fact]
    public void Put_EmptyValue_IsPresentAndEmpty()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");

        using (var txn = db.BeginTransaction())
        {
            txn.Put(cf, B("empty"), ReadOnlySpan<byte>.Empty);
            txn.Commit();
        }

        using var read = db.BeginTransaction();
        var value = read.Get(cf, B("empty"));
        Assert.NotNull(value);
        Assert.Empty(value);
        Assert.True(read.Contains(cf, B("empty")));
    }

    [Fact]
    public void Put_EmptyKey_IsRejected()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");

        using var txn = db.BeginTransaction();
        var ex = Assert.Throws<TidesDBException>(() => txn.Put(cf, ReadOnlySpan<byte>.Empty, B("v")));
        Assert.Equal(ErrorCode.InvalidArgs, ex.ErrorCode);
    }

    // TTL

    [Fact]
    public void GetTtl_ReportsTheAbsoluteDeadline()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        var before = DateTimeOffset.UtcNow.ToUnixTimeSeconds();

        using (var txn = db.BeginTransaction())
        {
            txn.Put(cf, B("ttl"), B("v"), 100);
            txn.Put(cf, B("span"), B("v"), TimeSpan.FromMinutes(1));
            txn.Put(cf, B("forever"), B("v"));
            txn.Commit();
        }

        using var read = db.BeginTransaction();
        var deadline = read.GetTtl(cf, B("ttl"));
        Assert.NotNull(deadline);
        Assert.InRange(deadline!.Value, before + 99, before + 102);
        Assert.InRange(read.GetTtl(cf, B("span"))!.Value, before + 59, before + 62);
        Assert.Equal(-1, read.GetTtl(cf, B("forever")));
        Assert.Null(read.GetTtl(cf, B("missing")));
    }

    [Fact]
    public void Put_WithTtl_ExpiresTheKey()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");

        using (var txn = db.BeginTransaction())
        {
            txn.Put(cf, B("short"), B("v"), 1);
            txn.Commit();
        }

        // the engine checks expiry against a one second clock, so allow it a little slack
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        byte[]? value;
        do
        {
            Thread.Sleep(250);
            using var read = db.BeginTransaction();
            value = read.Get(cf, B("short"));
        } while (value != null && DateTime.UtcNow < deadline);

        Assert.Null(value);
    }

    [Fact]
    public void Put_WithNonPositiveTimeSpan_IsRejected()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        using var txn = db.BeginTransaction();
        Assert.Throws<ArgumentOutOfRangeException>(() => txn.Put(cf, B("k"), B("v"), TimeSpan.Zero));
    }

    // Latest read and write base

    [Fact]
    public void GetLatest_ReadsPastTheSnapshot()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "old"));

        using var txn = db.BeginTransaction(IsolationLevel.Snapshot);
        Assert.Equal("old", S(txn.Get(cf, B("k"))));
        PutAll(db, cf, ("k", "new"));

        Assert.Equal("old", S(txn.Get(cf, B("k"))));
        var (value, seq) = txn.GetLatest(cf, B("k"));
        Assert.Equal("new", S(value));
        Assert.True(seq > txn.ReadSnapshot);

        var (missing, _) = txn.GetLatest(cf, B("absent"));
        Assert.Null(missing);
    }

    [Fact]
    public void GetLatest_ReturnsTheTransactionsOwnWrite()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "old"));

        using var txn = db.BeginTransaction(IsolationLevel.Snapshot);
        txn.Put(cf, B("k"), B("mine"));
        var (value, _) = txn.GetLatest(cf, B("k"));
        Assert.Equal("mine", S(value));
    }

    [Fact]
    public void SetWriteBase_LetsASnapshotCommitThatWouldOtherwiseConflict()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "0"));

        using var txn = db.BeginTransaction(IsolationLevel.Snapshot);
        Assert.Equal("0", S(txn.Get(cf, B("k"))));
        PutAll(db, cf, ("k", "1"));

        var (value, seq) = txn.GetLatest(cf, B("k"));
        Assert.Equal("1", S(value));
        txn.Put(cf, B("k"), B("2"));
        txn.SetWriteBase(cf, B("k"), seq);
        txn.Commit();

        using var check = db.BeginTransaction();
        Assert.Equal("2", S(check.Get(cf, B("k"))));
    }

    [Fact]
    public void SetWriteBase_StillConflictsWithACommitAfterTheBase()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "0"));

        using var txn = db.BeginTransaction(IsolationLevel.Snapshot);
        PutAll(db, cf, ("k", "1"));
        var (_, seq) = txn.GetLatest(cf, B("k"));
        PutAll(db, cf, ("k", "2"));

        txn.Put(cf, B("k"), B("3"));
        txn.SetWriteBase(cf, B("k"), seq);
        var ex = Assert.Throws<TidesDBException>(() => txn.Commit());
        Assert.Equal(ErrorCode.Conflict, ex.ErrorCode);
    }

    [Fact]
    public void SetWriteBase_RefusesABaseAboveWhatHasCommitted()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "0"));

        using var txn = db.BeginTransaction(IsolationLevel.Snapshot);
        txn.Put(cf, B("k"), B("1"));
        var ex = Assert.Throws<TidesDBException>(() => txn.SetWriteBase(cf, B("k"), ulong.MaxValue));
        Assert.Equal(ErrorCode.InvalidArgs, ex.ErrorCode);
    }

    // Range and prefix deletes

    [Fact]
    public void DeleteRange_RemovesTheHalfOpenRange()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("a", "1"), ("b", "2"), ("c", "3"), ("d", "4"), ("x", "5"), ("y", "6"));

        using (var txn = db.BeginTransaction())
        {
            txn.DeleteRange(cf, B("b"), B("d"));
            txn.DeleteRange(cf, B("x"), ReadOnlySpan<byte>.Empty);
            txn.Commit();
        }

        using var read = db.BeginTransaction();
        Assert.NotNull(read.Get(cf, B("a")));
        Assert.Null(read.Get(cf, B("b")));
        Assert.Null(read.Get(cf, B("c")));
        Assert.NotNull(read.Get(cf, B("d")));
        Assert.Null(read.Get(cf, B("x")));
        Assert.Null(read.Get(cf, B("y")));
    }

    [Fact]
    public void DeleteRange_NewerWriteInsideTheRangeSurvives()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k1", "old"), ("k2", "old"));

        using (var txn = db.BeginTransaction())
        {
            txn.DeleteRange(cf, B("k"), B("l"));
            txn.Put(cf, B("k2"), B("new"));
            txn.Commit();
        }

        using var read = db.BeginTransaction();
        Assert.Null(read.Get(cf, B("k1")));
        Assert.Equal("new", S(read.Get(cf, B("k2"))));
    }

    [Fact]
    public void DeleteRange_EmptyLowerBound_IsRejected()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        using var txn = db.BeginTransaction();
        var ex = Assert.Throws<TidesDBException>(() => txn.DeleteRange(cf, ReadOnlySpan<byte>.Empty, B("z")));
        Assert.Equal(ErrorCode.InvalidArgs, ex.ErrorCode);
    }

    [Fact]
    public void DeletePrefix_RemovesOnlyKeysUnderThePrefix()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("user:1", "a"), ("user:2", "b"), ("users", "c"), ("order:1", "d"));

        using (var txn = db.BeginTransaction())
        {
            txn.DeletePrefix(cf, B("user:"));
            txn.Commit();
        }

        using var read = db.BeginTransaction();
        Assert.Null(read.Get(cf, B("user:1")));
        Assert.Null(read.Get(cf, B("user:2")));
        Assert.NotNull(read.Get(cf, B("users")));
        Assert.NotNull(read.Get(cf, B("order:1")));
    }

    [Fact]
    public void DeletePrefix_TooLongPrefix_IsRejected()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        using var txn = db.BeginTransaction();
        var ex = Assert.Throws<TidesDBException>(() => txn.DeletePrefix(cf, new byte[300]));
        Assert.Equal(ErrorCode.InvalidArgs, ex.ErrorCode);
    }

    // Savepoints, reset and state

    [Fact]
    public void Savepoint_UnknownName_IsNotFound()
    {
        var db = OpenDatabase();
        CreateCf(db, "cf");
        using var txn = db.BeginTransaction();
        var ex = Assert.Throws<TidesDBException>(() => txn.RollbackToSavepoint("nope"));
        Assert.Equal(ErrorCode.NotFound, ex.ErrorCode);
        ex = Assert.Throws<TidesDBException>(() => txn.ReleaseSavepoint("nope"));
        Assert.Equal(ErrorCode.NotFound, ex.ErrorCode);
    }

    [Fact]
    public void State_FollowsTheLifecycle()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");

        using var committed = db.BeginTransaction();
        Assert.Equal(TxnState.Active, committed.State);
        committed.Put(cf, B("k"), B("v"));
        committed.Commit();
        Assert.Equal(TxnState.Committed, committed.State);

        using var rolledBack = db.BeginTransaction();
        rolledBack.Put(cf, B("k2"), B("v"));
        rolledBack.Rollback();
        Assert.Equal(TxnState.Aborted, rolledBack.State);
    }

    [Fact]
    public void Reset_DiscardsBufferedWritesAndBeginsAgain()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");

        using var txn = db.BeginTransaction();
        txn.Put(cf, B("discarded"), B("v"));
        txn.Reset(IsolationLevel.Snapshot);
        Assert.Equal(TxnState.Active, txn.State);
        txn.Put(cf, B("kept"), B("v"));
        txn.Commit();

        using var read = db.BeginTransaction();
        Assert.Null(read.Get(cf, B("discarded")));
        Assert.NotNull(read.Get(cf, B("kept")));
    }

    [Fact]
    public void IsolationOutsideTheEnum_IsAnInvalidArgument()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");

        var above = Assert.Throws<TidesDBException>(() => db.BeginTransaction((IsolationLevel)99));
        Assert.Equal(ErrorCode.InvalidArgs, above.ErrorCode);
        var below = Assert.Throws<TidesDBException>(() => db.BeginTransaction((IsolationLevel)(-1)));
        Assert.Equal(ErrorCode.InvalidArgs, below.ErrorCode);

        using var txn = db.BeginTransaction();
        txn.Put(cf, B("k"), B("v"));
        var reset = Assert.Throws<TidesDBException>(() => txn.Reset((IsolationLevel)99));
        Assert.Equal(ErrorCode.InvalidArgs, reset.ErrorCode);
        Assert.Equal(TxnState.Active, txn.State);
        txn.Commit();

        using var read = db.BeginTransaction();
        Assert.NotNull(read.Get(cf, B("k")));
    }

    // Timeouts and aborts

    [Fact]
    public void SetTimeout_ExpiresTheTransaction()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");

        using var txn = db.BeginTransaction();
        txn.SetTimeout(1);
        txn.Put(cf, B("k"), B("v"));

        // deadlines are checked against a one second clock, so expiry can land late
        Thread.Sleep(TimeSpan.FromSeconds(3.5));
        var ex = Assert.Throws<TidesDBException>(() => txn.Commit());
        Assert.Equal(ErrorCode.TxnExpired, ex.ErrorCode);

        using var read = db.BeginTransaction();
        Assert.Null(read.Get(cf, B("k")));
    }

    [Fact]
    public void SetTimeout_ZeroClearsTheTimeout()
    {
        var db = OpenDatabase(new Config { DbPath = TestDbPath, TxnTimeoutSeconds = 1 });
        var cf = CreateCf(db, "cf");

        using var txn = db.BeginTransaction();
        txn.SetTimeout(TimeSpan.Zero);
        Thread.Sleep(TimeSpan.FromSeconds(2.5));
        txn.Put(cf, B("k"), B("v"));
        txn.Commit();
    }

    [Fact]
    public void RequestAbort_FromAnotherThread_AbortsTheNextOperation()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");

        using var txn = db.BeginTransaction();
        txn.Put(cf, B("k"), B("v"));

        var other = new Thread(() => txn.RequestAbort());
        other.Start();
        other.Join();

        var ex = Assert.Throws<TidesDBException>(() => txn.Commit());
        Assert.Equal(ErrorCode.TxnAborted, ex.ErrorCode);

        using var read = db.BeginTransaction();
        Assert.Null(read.Get(cf, B("k")));
    }

    // Snapshots and sequence reads

    [Fact]
    public void Snapshot_ReadsThePointInTimeItNamed()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "old"));

        using var snapshot = db.CreateSnapshot();
        Assert.True(snapshot.Seq > 0);
        PutAll(db, cf, ("k", "new"), ("later", "x"));

        using (var old = db.BeginTransactionAtSnapshot(snapshot))
        {
            Assert.Equal("old", S(old.Get(cf, B("k"))));
            Assert.Null(old.Get(cf, B("later")));
            Assert.Equal(snapshot.Seq, old.ReadSnapshot);
        }

        using var now = db.BeginTransaction();
        Assert.Equal("new", S(now.Get(cf, B("k"))));
    }

    [Fact]
    public void Snapshot_HoldsTheMinimumSnapshotSequence()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "v"));

        using var snapshot = db.CreateSnapshot();
        PutAll(db, cf, ("k", "v2"));
        Assert.True(db.GetDbStats().GlobalSeq >= snapshot.Seq);
        Assert.True(db.OldestReadableSeq <= snapshot.Seq);
    }

    [Fact]
    public void BeginTransactionAtSeq_ReadsAsOfTheSequence()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "old"));

        using var holder = db.BeginTransaction(IsolationLevel.RepeatableRead);
        var seq = holder.ReadSnapshot;
        PutAll(db, cf, ("k", "new"));

        Assert.True(db.OldestReadableSeq <= seq);
        using var at = db.BeginTransactionAtSeq(seq);
        Assert.Equal("old", S(at.Get(cf, B("k"))));
    }

    [Fact]
    public void BeginTransactionAtSeq_BelowTheFloor_IsTooOld()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        for (int round = 0; round < 3; round++)
        {
            PutAll(db, cf, ("k", $"v{round}"));
            db.FlushMemtable();
        }
        WaitForFlush(db);

        // with no reader holding it, a compaction raises the floor past the early sequences
        RetryWhileLocked(cf.Compact);
        var floor = db.OldestReadableSeq;
        Assert.True(floor > 1, $"expected the compaction to raise the floor, got {floor}");

        var ex = Assert.Throws<TidesDBException>(() => db.BeginTransactionAtSeq(1));
        Assert.Equal(ErrorCode.TooOld, ex.ErrorCode);
    }

    // Two-phase commit

    [Fact]
    public void Prepare_ThenCommitPrepared_MakesTheWritesVisible()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");

        using var txn = db.BeginTransaction();
        txn.Put(cf, B("k"), B("v"));
        txn.Prepare(B("xid-1"));
        Assert.Equal(TxnState.Prepared, txn.State);

        using (var before = db.BeginTransaction())
        {
            Assert.Null(before.Get(cf, B("k")));
        }

        txn.CommitPrepared();
        Assert.Equal(TxnState.Committed, txn.State);

        using var after = db.BeginTransaction();
        Assert.Equal("v", S(after.Get(cf, B("k"))));
    }

    [Fact]
    public void Prepare_ThenRollbackPrepared_DiscardsTheWrites()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");

        using var txn = db.BeginTransaction();
        txn.Put(cf, B("k"), B("v"));
        txn.Prepare(B("xid-2"));
        txn.RollbackPrepared();
        Assert.Equal(TxnState.Aborted, txn.State);

        using var read = db.BeginTransaction();
        Assert.Null(read.Get(cf, B("k")));
    }

    [Fact]
    public void CommitPrepared_OnAnUnpreparedTransaction_IsInvalid()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        using var txn = db.BeginTransaction();
        txn.Put(cf, B("k"), B("v"));
        var ex = Assert.Throws<TidesDBException>(() => txn.CommitPrepared());
        Assert.Equal(ErrorCode.InvalidArgs, ex.ErrorCode);
    }

    [Fact]
    public void Prepare_EmptyXid_IsRejected()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        using var txn = db.BeginTransaction();
        txn.Put(cf, B("k"), B("v"));
        var ex = Assert.Throws<TidesDBException>(() => txn.Prepare(ReadOnlySpan<byte>.Empty));
        Assert.Equal(ErrorCode.InvalidArgs, ex.ErrorCode);
    }

    [Fact]
    public void RecoverPrepared_ListsAnInDoubtTransactionAfterReopen()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        Assert.Empty(db.RecoverPrepared());

        using (var txn = db.BeginTransaction())
        {
            txn.Put(cf, B("k"), B("v"));
            txn.Prepare(B("xid-recover"));
        }
        db.Dispose();

        db = OpenDatabase();
        cf = db.GetColumnFamily("cf")!;
        var prepared = db.RecoverPrepared();
        Assert.Single(prepared);
        Assert.Equal("xid-recover", S(prepared[0].Xid));

        using (var recovered = prepared[0].Transaction)
        {
            Assert.Equal(TxnState.Prepared, recovered.State);
            recovered.CommitPrepared();
        }

        using var read = db.BeginTransaction();
        Assert.Equal("v", S(read.Get(cf, B("k"))));
    }

    // Commit counters

    [Fact]
    public void DbStats_CountsCommits()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        var before = db.GetDbStats().TxnCommits;
        PutAll(db, cf, ("a", "1"));
        PutAll(db, cf, ("b", "2"));
        Assert.True(db.GetDbStats().TxnCommits >= before + 2);
    }
}
