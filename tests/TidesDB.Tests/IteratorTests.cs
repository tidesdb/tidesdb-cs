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
/// Iterators, range iterators, iterator expiry and commit hooks.
/// </summary>
public class IteratorTests : DatabaseTestBase
{
    private ColumnFamily Seed(TidesDb db, int count)
    {
        var cf = CreateCf(db, "cf");
        using var txn = db.BeginTransaction();
        for (int i = 0; i < count; i++)
        {
            txn.Put(cf, B($"k{i:D3}"), B($"v{i}"));
        }
        txn.Commit();
        return cf;
    }

    [Fact]
    public void BackwardIteration_VisitsEveryKeyInReverse()
    {
        var db = OpenDatabase();
        var cf = Seed(db, 5);

        using var txn = db.BeginTransaction();
        using var iter = txn.NewIterator(cf);
        iter.SeekToLast();
        var keys = new List<string>();
        while (iter.Valid())
        {
            keys.Add(S(iter.Key()));
            iter.Prev();
        }
        Assert.Equal(new[] { "k004", "k003", "k002", "k001", "k000" }, keys);
    }

    [Fact]
    public void SeekForPrev_PositionsAtTheLastKeyAtOrBelow()
    {
        var db = OpenDatabase();
        var cf = Seed(db, 5);

        using var txn = db.BeginTransaction();
        using var iter = txn.NewIterator(cf);
        iter.SeekForPrev(B("k002x"));
        Assert.True(iter.Valid());
        Assert.Equal("k002", S(iter.Key()));
    }

    [Fact]
    public void Seek_PastTheEnd_LeavesTheIteratorInvalidWithoutThrowing()
    {
        var db = OpenDatabase();
        var cf = Seed(db, 3);

        using var txn = db.BeginTransaction();
        using var iter = txn.NewIterator(cf);
        iter.Seek(B("zzz"));
        Assert.False(iter.Valid());
        iter.SeekForPrev(B("a"));
        Assert.False(iter.Valid());

        var ex = Assert.Throws<TidesDBException>(() => iter.Key());
        Assert.Equal(ErrorCode.NotFound, ex.ErrorCode);
    }

    [Fact]
    public void EmptyColumnFamily_SeekToFirst_IsInvalid()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "empty");

        using var txn = db.BeginTransaction();
        using var iter = txn.NewIterator(cf);
        iter.SeekToFirst();
        Assert.False(iter.Valid());
    }

    [Fact]
    public void RangeIterator_ScansInsideItsRange()
    {
        var db = OpenDatabase();
        var cf = Seed(db, 50);
        db.FlushMemtable();
        WaitForFlush(db);

        using var txn = db.BeginTransaction();
        using var iter = txn.NewRangeIterator(cf, B("k010"), B("k019"));
        iter.Seek(B("k010"));
        var keys = new List<string>();
        while (iter.Valid())
        {
            var key = S(iter.Key());
            if (string.CompareOrdinal(key, "k019") > 0) break;
            keys.Add(key);
            iter.Next();
        }
        Assert.Equal(10, keys.Count);
        Assert.Equal("k010", keys[0]);
        Assert.Equal("k019", keys[^1]);
    }

    [Fact]
    public void RangeIterator_MissingBound_IsRejected()
    {
        var db = OpenDatabase();
        var cf = Seed(db, 3);

        using var txn = db.BeginTransaction();
        var ex = Assert.Throws<TidesDBException>(() => txn.NewRangeIterator(cf, ReadOnlySpan<byte>.Empty, B("k")));
        Assert.Equal(ErrorCode.InvalidArgs, ex.ErrorCode);
    }

    [Fact]
    public void Ttl_ReportsTheCurrentEntrysExpiry()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        var before = DateTimeOffset.UtcNow.ToUnixTimeSeconds();

        using (var txn = db.BeginTransaction())
        {
            txn.Put(cf, B("a"), B("1"), 300);
            txn.Put(cf, B("b"), B("2"));
            txn.Commit();
        }

        using var read = db.BeginTransaction();
        using var iter = read.NewIterator(cf);
        iter.SeekToFirst();
        Assert.Equal("a", S(iter.Key()));
        Assert.InRange(iter.Ttl(), before + 299, before + 302);
        iter.Next();
        Assert.Equal("b", S(iter.Key()));
        Assert.Equal(-1, iter.Ttl());
    }

    [Fact]
    public void Iterator_OutlivingItsTransaction_IsDetached()
    {
        var db = OpenDatabase();
        var cf = Seed(db, 3);

        var txn = db.BeginTransaction();
        using var iter = txn.NewIterator(cf);
        iter.SeekToFirst();
        Assert.True(iter.Valid());

        txn.Dispose();
        Assert.False(iter.Valid());
        var ex = Assert.Throws<TidesDBException>(() => iter.Next());
        Assert.Equal(ErrorCode.InvalidArgs, ex.ErrorCode);
    }

    [Fact]
    public void Iterator_SeesTheTransactionsOwnWrites()
    {
        var db = OpenDatabase();
        var cf = Seed(db, 2);

        using var txn = db.BeginTransaction();
        txn.Put(cf, B("k001a"), B("mine"));
        txn.Delete(cf, B("k000"));

        using var iter = txn.NewIterator(cf);
        iter.SeekToFirst();
        var keys = new List<string>();
        while (iter.Valid())
        {
            keys.Add(S(iter.Key()));
            iter.Next();
        }
        Assert.Equal(new[] { "k001", "k001a" }, keys);
    }

    // Commit hooks

    [Fact]
    public void CommitHook_RangeAndPrefixDeletesCarryTheirUpperBound()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        var received = new List<CommitOp>();
        cf.SetCommitHook((ops, _) => received.AddRange(ops));

        using (var txn = db.BeginTransaction())
        {
            txn.DeleteRange(cf, B("b"), B("d"));
            txn.Commit();
        }
        using (var txn = db.BeginTransaction())
        {
            txn.DeletePrefix(cf, B("user:"));
            txn.Commit();
        }
        using (var txn = db.BeginTransaction())
        {
            txn.Delete(cf, B("point"));
            txn.Commit();
        }

        Assert.Equal(3, received.Count);
        Assert.True(received[0].IsDelete);
        Assert.Equal("b", S(received[0].Key));
        Assert.Equal("d", S(received[0].RangeEnd));
        Assert.Null(received[0].Value);

        Assert.Equal("user:", S(received[1].Key));
        Assert.Equal("user;", S(received[1].RangeEnd));

        Assert.Equal("point", S(received[2].Key));
        Assert.Null(received[2].RangeEnd);
    }

    [Fact]
    public void CommitHook_ReportsTheAbsoluteExpiry()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        var received = new List<CommitOp>();
        cf.SetCommitHook((ops, _) => received.AddRange(ops));
        var before = DateTimeOffset.UtcNow.ToUnixTimeSeconds();

        using (var txn = db.BeginTransaction())
        {
            txn.Put(cf, B("ttl"), B("v"), 60);
            txn.Put(cf, B("forever"), B("v"));
            txn.Commit();
        }

        var byKey = received.ToDictionary(op => S(op.Key));
        Assert.InRange(byKey["ttl"].Ttl, before + 59, before + 62);
        Assert.Equal(-1, byKey["forever"].Ttl);
    }

    [Fact]
    public void CommitHook_FiresOnCommitPrepared()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        var received = new List<CommitOp>();
        cf.SetCommitHook((ops, _) => received.AddRange(ops));

        using var txn = db.BeginTransaction();
        txn.Put(cf, B("k"), B("v"));
        txn.Prepare(B("xid"));
        Assert.Empty(received);
        txn.CommitPrepared();
        Assert.Single(received);
    }

    [Fact]
    public void CommitHook_ThrowingHandlerDoesNotUndoTheCommit()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        cf.SetCommitHook((_, _) => throw new InvalidOperationException("hook failure"));

        PutAll(db, cf, ("k", "v"));

        using var read = db.BeginTransaction();
        Assert.Equal("v", S(read.Get(cf, B("k"))));
    }

    [Fact]
    public void CommitHook_ReplacingTheHookRoutesToTheNewHandler()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        int first = 0, second = 0;
        cf.SetCommitHook((_, _) => first++);
        PutAll(db, cf, ("a", "1"));
        db.GetColumnFamily("cf")!.SetCommitHook((_, _) => second++);
        PutAll(db, cf, ("b", "2"));

        Assert.Equal(1, first);
        Assert.Equal(1, second);
    }
}
