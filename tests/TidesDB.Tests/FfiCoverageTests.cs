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

using System.Runtime.InteropServices;
using Xunit;

namespace TidesDB.Tests;

/// <summary>
/// Tests for the db.h surface outside transactions and iterators: the library helpers, every error
/// code, configuration defaults, column family management and every statistics call.
/// </summary>
public class FfiCoverageTests : DatabaseTestBase
{
    // Library-level helpers

    [Fact]
    public void LoadedLibrary_ExportsTheTargetedApi()
    {
        // tidesdb_txn_set_write_base first appeared in the release this binding targets, so a
        // stale library picked up from a system path is caught here
        var handle = NativeLibrary.Load("libtidesdb", typeof(TidesDb).Assembly, null);
        Assert.True(NativeLibrary.TryGetExport(handle, "tidesdb_txn_set_write_base", out _));
        Assert.True(NativeLibrary.TryGetExport(handle, "tidesdb_txn_get_latest", out _));
        Assert.False(NativeLibrary.TryGetExport(handle, "tidesdb_init", out _));
        Assert.Equal("10.3.0", Library.TidesDbVersion);
    }

    [Fact]
    public void Library_RaiseOpenFileLimit_ReportsCeiling()
    {
        // querying with <= 0 just reports the current ceiling without changing it
        var ceiling = Library.RaiseOpenFileLimit(0);
        Assert.True(ceiling > 0);
    }

    [Fact]
    public void Library_IsCompressionAvailable_NoneAlwaysTrue()
    {
        Assert.True(Library.IsCompressionAvailable(CompressionAlgorithm.None));
    }

    [Fact]
    public void Library_StrError_DescribesEveryCode()
    {
        foreach (var code in Enum.GetValues<ErrorCode>())
        {
            Assert.False(string.IsNullOrEmpty(Library.StrError(code)));
        }
        Assert.NotEqual(Library.StrError(ErrorCode.NotFound), Library.StrError(ErrorCode.Conflict));
    }

    [Fact]
    public void Library_StallReasonAndIoClassNames_AreStable()
    {
        foreach (var reason in Enum.GetValues<StallReason>())
        {
            var name = Library.StallReasonName(reason);
            Assert.False(string.IsNullOrEmpty(name));
            Assert.NotEqual("unknown", name);
        }
        foreach (var ioClass in Enum.GetValues<IoClass>())
        {
            var name = Library.IoClassName(ioClass);
            Assert.False(string.IsNullOrEmpty(name));
            Assert.NotEqual("unknown", name);
        }
        Assert.Equal("unknown", Library.StallReasonName((StallReason)99));
    }

    // Error codes

    [Fact]
    public void ErrorCode_MatchesTheCHeader()
    {
        Assert.Equal(0, (int)ErrorCode.Success);
        Assert.Equal(-1, (int)ErrorCode.Memory);
        Assert.Equal(-2, (int)ErrorCode.InvalidArgs);
        Assert.Equal(-3, (int)ErrorCode.NotFound);
        Assert.Equal(-4, (int)ErrorCode.Io);
        Assert.Equal(-5, (int)ErrorCode.Corruption);
        Assert.Equal(-6, (int)ErrorCode.Exists);
        Assert.Equal(-7, (int)ErrorCode.Conflict);
        Assert.Equal(-8, (int)ErrorCode.TooLarge);
        Assert.Equal(-9, (int)ErrorCode.MemoryLimit);
        Assert.Equal(-10, (int)ErrorCode.InvalidDb);
        Assert.Equal(-11, (int)ErrorCode.Unknown);
        Assert.Equal(-12, (int)ErrorCode.Locked);
        Assert.Equal(-13, (int)ErrorCode.Readonly);
        Assert.Equal(-14, (int)ErrorCode.TxnExpired);
        Assert.Equal(-15, (int)ErrorCode.NoSpace);
        Assert.Equal(-16, (int)ErrorCode.TxnAborted);
        Assert.Equal(-17, (int)ErrorCode.TooOld);
        Assert.Equal(-18, (int)ErrorCode.RootExecution);
    }

    [Fact]
    public void Exception_LockedIsRetryable()
    {
        var locked = new TidesDBException(ErrorCode.Locked, "ctx");
        Assert.True(locked.IsRetryable);
        Assert.Contains("ctx", locked.Message);
        Assert.False(new TidesDBException(ErrorCode.Conflict).IsRetryable);
        Assert.Contains("-18", new TidesDBException(ErrorCode.RootExecution).Message);
    }

    [Fact]
    public void Open_SameDirectoryTwice_IsLocked()
    {
        OpenDatabase();
        var ex = Assert.Throws<TidesDBException>(() => TidesDb.Open(new Config { DbPath = TestDbPath }));
        Assert.Equal(ErrorCode.Locked, ex.ErrorCode);
        Assert.True(ex.IsRetryable);
    }

    // Configuration

    [Fact]
    public void Config_Defaults_ComeFromTheLibrary()
    {
        var config = Config.Default(TestDbPath);
        Assert.True(config.NumFlushThreads > 0);
        Assert.True(config.NumCompactionThreads > 0);
        Assert.True(config.BlockCacheSize > 0);
        Assert.True(config.MaxOpenSstables > 0);
        Assert.True(config.MemtableWriteBufferSize > 0);
        Assert.True(config.ValueSeparationThreshold > 0);
        Assert.True(config.VlogSegmentSize > 0);
        Assert.Equal(SyncMode.None, config.MemtableSyncMode);
        Assert.Equal(0, config.TxnTimeoutSeconds);
    }

    [Fact]
    public void Config_EveryField_IsAcceptedAtOpen()
    {
        var db = OpenDatabase(new Config
        {
            DbPath = TestDbPath,
            NumFlushThreads = 1,
            NumCompactionThreads = 1,
            LogLevel = LogLevel.Error,
            BlockCacheSize = 8 * 1024 * 1024,
            MaxOpenSstables = 128,
            LogToFile = true,
            LogTruncationAt = 1024 * 1024,
            MemtableWriteBufferSize = 4 * 1024 * 1024,
            MemtableSkipListMaxLevel = 10,
            MemtableSkipListProbability = 0.5f,
            MemtableSyncMode = SyncMode.Interval,
            MemtableSyncIntervalUs = 50_000,
            ValueSeparationThreshold = 512,
            VlogSegmentSize = 64 * 1024 * 1024,
            MemtableL0QueueStallThreshold = 8,
            MemtableIdleFlushSeconds = 5,
            TxnTimeoutSeconds = 60
        });
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "v"));
        Assert.True(File.Exists(Path.Combine(TestDbPath, "LOG")));
    }

    [Fact]
    public void ColumnFamilyConfig_RoundTripsThroughStats()
    {
        var db = OpenDatabase();
        var pipeline = Library.IsCompressionAvailable(CompressionAlgorithm.Zstd)
            ? new[] { CompressionAlgorithm.Zstd }
            : Array.Empty<CompressionAlgorithm>();
        var config = new ColumnFamilyConfig
        {
            LevelSizeRatio = 8,
            MinLevels = 3,
            DividingLevelOffset = 2,
            KeepValuesInline = true,
            BtreeKlogBlockSize = 8192,
            EncodingPipeline = pipeline,
            EnableBloomFilter = true,
            BloomFpr = 0.005,
            DefaultIsolationLevel = IsolationLevel.Snapshot,
            L1FileCountTrigger = 6,
            TombstoneDensityTrigger = 0.25,
            TombstoneDensityMinEntries = 128
        };
        var cf = CreateCf(db, "cf", config);

        var got = cf.GetStats().Config;
        Assert.Equal(8UL, got.LevelSizeRatio);
        Assert.Equal(3, got.MinLevels);
        Assert.Equal(2, got.DividingLevelOffset);
        Assert.True(got.KeepValuesInline);
        Assert.Equal(8192UL, got.BtreeKlogBlockSize);
        Assert.Equal(pipeline, got.EncodingPipeline);
        Assert.Equal(0.005, got.BloomFpr);
        Assert.Equal(IsolationLevel.Snapshot, got.DefaultIsolationLevel);
        Assert.Equal(6, got.L1FileCountTrigger);
        Assert.Equal(0.25, got.TombstoneDensityTrigger);
        Assert.Equal(128UL, got.TombstoneDensityMinEntries);
    }

    [Fact]
    public void ColumnFamilyConfig_CompressionAlgorithmIsAOneStagePipeline()
    {
        var lz4 = new ColumnFamilyConfig { CompressionAlgorithm = CompressionAlgorithm.Lz4 };
        Assert.Equal(new[] { CompressionAlgorithm.Lz4 }, lz4.EncodingPipeline);
        var none = new ColumnFamilyConfig { CompressionAlgorithm = CompressionAlgorithm.None };
        Assert.Empty(none.EncodingPipeline);
        Assert.Equal(CompressionAlgorithm.None, none.CompressionAlgorithm);
    }

    [Fact]
    public void ColumnFamilyConfig_TooManyStages_IsRejected()
    {
        var db = OpenDatabase();
        var config = new ColumnFamilyConfig
        {
            EncodingPipeline = Enumerable.Repeat(CompressionAlgorithm.Lz4, 9).ToArray()
        };
        var ex = Assert.Throws<TidesDBException>(() => db.CreateColumnFamily("cf", config));
        Assert.Equal(ErrorCode.InvalidArgs, ex.ErrorCode);
    }

    [Fact]
    public void UpdateRuntimeConfig_InvalidConfig_IsRejected()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        var ex = Assert.Throws<TidesDBException>(() =>
            cf.UpdateRuntimeConfig(new ColumnFamilyConfig { LevelSizeRatio = 1 }));
        Assert.Equal(ErrorCode.InvalidArgs, ex.ErrorCode);
    }

    // Column family management

    [Fact]
    public void CreateColumnFamily_ExistingName_IsExists()
    {
        var db = OpenDatabase();
        CreateCf(db, "cf");
        var ex = Assert.Throws<TidesDBException>(() => db.CreateColumnFamily("cf"));
        Assert.Equal(ErrorCode.Exists, ex.ErrorCode);
    }

    [Fact]
    public void DropColumnFamily_Missing_IsNotFound()
    {
        var db = OpenDatabase();
        var ex = Assert.Throws<TidesDBException>(() => db.DropColumnFamily("missing"));
        Assert.Equal(ErrorCode.NotFound, ex.ErrorCode);
    }

    [Fact]
    public void CloneColumnFamily_IsAPointInTimeCopy()
    {
        var db = OpenDatabase();
        var src = CreateCf(db, "src");
        PutAll(db, src, ("a", "1"));
        db.CloneColumnFamily("src", "copy");
        PutAll(db, src, ("b", "2"));

        var copy = db.GetColumnFamily("copy")!;
        Assert.Equal("copy", copy.Name);
        using var read = db.BeginTransaction();
        Assert.Equal("1", S(read.Get(copy, B("a"))));
        Assert.Null(read.Get(copy, B("b")));

        var ex = Assert.Throws<TidesDBException>(() => db.CloneColumnFamily("src", "copy"));
        Assert.Equal(ErrorCode.Exists, ex.ErrorCode);
    }

    [Fact]
    public void RenameColumnFamily_KeepsExistingHandlesValid()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "before");
        PutAll(db, cf, ("k", "v"));
        db.RenameColumnFamily("before", "after");

        Assert.Equal("before", cf.Name);
        using var read = db.BeginTransaction();
        Assert.Equal("v", S(read.Get(cf, B("k"))));
        Assert.Contains("after", db.ListColumnFamilies());
        Assert.DoesNotContain("before", db.ListColumnFamilies());
    }

    [Fact]
    public void ColumnFamilies_PersistAcrossReopen()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "persist", new ColumnFamilyConfig { L1FileCountTrigger = 7 });
        PutAll(db, cf, ("k", "v"));
        db.Dispose();

        db = OpenDatabase();
        cf = db.GetColumnFamily("persist")!;
        Assert.Equal(7, cf.GetStats().Config.L1FileCountTrigger);
        using var read = db.BeginTransaction();
        Assert.Equal("v", S(read.Get(cf, B("k"))));
    }

    [Fact]
    public void Backup_IsDirectlyOpenable()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "v"));

        var backupPath = NewTempPath("backup");
        db.Backup(backupPath);

        using var restored = TidesDb.Open(new Config { DbPath = backupPath, LogLevel = LogLevel.Warn });
        var restoredCf = restored.GetColumnFamily("cf")!;
        using var read = restored.BeginTransaction();
        Assert.Equal("v", S(read.Get(restoredCf, B("k"))));
    }

    // Maintenance

    [Fact]
    public void Compact_RunsAndKeepsTheData()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        for (int batch = 0; batch < 3; batch++)
        {
            using (var txn = db.BeginTransaction())
            {
                for (int i = 0; i < 50; i++)
                {
                    txn.Put(cf, B($"k{batch}-{i:D3}"), B("v"));
                }
                txn.Commit();
            }
            db.FlushMemtable();
        }
        WaitForFlush(db);

        RetryWhileLocked(cf.Compact);
        Assert.True(cf.GetStats().CompactionCount >= 1);
        Assert.True(db.GetDbStats().CompactionCount >= 1);

        using var read = db.BeginTransaction();
        Assert.NotNull(read.Get(cf, B("k1-025")));
    }

    // Statistics

    [Fact]
    public void CfStats_TrackUnflushedAndFlushedKeys()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        using (var txn = db.BeginTransaction())
        {
            for (int i = 0; i < 100; i++)
            {
                txn.Put(cf, B($"key{i:D4}"), B($"value{i}"));
            }
            txn.Commit();
        }

        Assert.Equal(100UL, cf.GetStats().UnflushedKeyCount);

        db.FlushMemtable();
        WaitForFlush(db);

        var stats = cf.GetStats();
        Assert.Equal(100UL, stats.TotalKeys);
        Assert.Equal(0UL, stats.UnflushedKeyCount);
        Assert.True(stats.NumLevels >= 1);
        Assert.Equal(stats.NumLevels, stats.LevelSizes.Length);
        Assert.Equal(stats.NumLevels, stats.LevelNumSstables.Length);
        Assert.True(stats.LevelSizes.Sum(s => (decimal)s) == stats.TotalDataSize);
        Assert.True(stats.UserBytesWritten > 0);
        Assert.True(stats.FlushBytesWritten > 0);
        Assert.True(stats.AvgKeySize > 0);
        Assert.True(stats.BtreeTotalNodes > 0);
    }

    [Fact]
    public void DbStats_DescribeTheSharedStructures()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        CreateCf(db, "cf2");
        PutAll(db, cf, ("k", "v"));

        var stats = db.GetDbStats();
        Assert.Equal(2, stats.NumColumnFamilies);
        Assert.True(stats.GlobalSeq > 0);
        Assert.True(stats.MemtableBytes > 0);
        Assert.True(stats.UserBytesWritten > 0);
        Assert.True(stats.WalBytesWritten > 0);
        Assert.True(stats.NextCfIndex >= 2);

        db.FlushMemtable();
        WaitForFlush(db);
        stats = db.GetDbStats();
        Assert.True(stats.FlushCount >= 1);
        Assert.True(stats.TotalSstableCount >= 1);
        Assert.False(stats.IsFlushing);
    }

    [Fact]
    public void DbStats_CountActiveTransactionsAndSnapshots()
    {
        var db = OpenDatabase();
        CreateCf(db, "cf");
        using var txn = db.BeginTransaction(IsolationLevel.RepeatableRead);
        var stats = db.GetDbStats();
        Assert.True(stats.ActiveTxnCount >= 1);
        Assert.True(stats.MinSnapshotSeq <= txn.ReadSnapshot);
    }

    [Fact]
    public void CacheStats_AreReadable()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "v"));
        db.FlushMemtable();
        WaitForFlush(db);
        using (var read = db.BeginTransaction())
        {
            Assert.NotNull(read.Get(cf, B("k")));
        }

        var stats = db.GetCacheStats();
        Assert.True(stats.Enabled);
        Assert.True(stats.NumPartitions > 0);
        Assert.InRange(stats.HitRate, 0.0, 1.0);
    }

    [Fact]
    public void StallStats_ReportEveryReason()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "v"));

        var stalls = db.GetStallStats();
        Assert.Equal(5, stalls.All.Count);
        foreach (var (reason, stat) in stalls.All)
        {
            Assert.Equal(stat, stalls[reason]);
            Assert.True(stat.MaxUs <= stat.TotalUs || stat.Count == 0);
        }
    }

    [Fact]
    public void IoStats_CountSstableWritesAfterAFlush()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        PutAll(db, cf, ("k", "v"));
        db.Checkpoint();

        var io = db.GetIoStats();
        Assert.Equal(3, io.All.Count);
        Assert.True(io[IoClass.Sstable].Ops > 0);
        Assert.True(io[IoClass.Sstable].Bytes > 0);
        Assert.True(io[IoClass.Wal].Bytes > 0);
    }

    [Fact]
    public void KlogEncodingStats_ReportThePipelineUsed()
    {
        var db = OpenDatabase();
        var algorithm = Library.IsCompressionAvailable(CompressionAlgorithm.Lz4)
            ? CompressionAlgorithm.Lz4
            : CompressionAlgorithm.None;
        var cf = CreateCf(db, "cf", new ColumnFamilyConfig { CompressionAlgorithm = algorithm });
        using (var txn = db.BeginTransaction())
        {
            for (int i = 0; i < 200; i++)
            {
                txn.Put(cf, B($"key{i:D4}"), B(new string('x', 64)));
            }
            txn.Commit();
        }
        db.FlushMemtable();
        WaitForFlush(db);

        var stats = db.GetKlogEncodingStats();
        Assert.NotEmpty(stats);
        var expected = algorithm == CompressionAlgorithm.None ? Array.Empty<byte>() : new[] { (byte)algorithm };
        var entry = Assert.Single(stats, s => s.Ids.SequenceEqual(expected));
        Assert.True(entry.ItemCount >= 1);
        Assert.True(entry.LogicalBytes > 0);
        Assert.True(entry.StoredBytes > 0);
        Assert.True(entry.Ratio > 0);
    }

    [Fact]
    public void VlogEncodingStats_ReportSeparatedValues()
    {
        var db = OpenDatabase(new Config { DbPath = TestDbPath, ValueSeparationThreshold = 256, LogLevel = LogLevel.Warn });
        var cf = CreateCf(db, "cf");
        using (var txn = db.BeginTransaction())
        {
            for (int i = 0; i < 20; i++)
            {
                txn.Put(cf, B($"big{i:D2}"), new byte[4096]);
            }
            txn.Commit();
        }
        db.FlushMemtable();
        WaitForFlush(db);

        var stats = db.GetVlogEncodingStats();
        Assert.NotEmpty(stats);
        Assert.True(stats.Sum(s => (decimal)s.ItemCount) >= 20);
        Assert.True(db.GetDbStats().VlogValueCount >= 20);

        using var read = db.BeginTransaction();
        Assert.Equal(4096, read.Get(cf, B("big05"))!.Length);
    }

    [Fact]
    public void RangeStats_CountTheLiveKeysInTheRange()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        using (var txn = db.BeginTransaction())
        {
            for (int i = 0; i < 100; i++)
            {
                txn.Put(cf, B($"k{i:D3}"), B("v"));
            }
            txn.Commit();
        }

        var inMemory = cf.GetRangeStats(B("k010"), B("k020"));
        Assert.Equal(10UL, inMemory.EstimatedKeys);
        Assert.True(inMemory.KeysExact);

        db.FlushMemtable();
        WaitForFlush(db);
        var flushed = cf.GetRangeStats(B("k010"), B("k020"));
        Assert.True(flushed.SstablesOverlapping >= 1);
        if (flushed.KeysExact)
        {
            Assert.Equal(10UL, flushed.EstimatedKeys);
        }
        else
        {
            Assert.True(flushed.EstimatedKeys > 0);
        }
    }

    [Fact]
    public void EstimateCardinality_IsNearTheDistinctKeyCount()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        using (var txn = db.BeginTransaction())
        {
            for (int i = 0; i < 1000; i++)
            {
                txn.Put(cf, B($"key{i:D5}"), B("v"));
            }
            txn.Commit();
        }
        db.FlushMemtable();
        WaitForFlush(db);

        var estimate = cf.EstimateCardinality();
        Assert.InRange(estimate, 500UL, 2000UL);
    }

    [Fact]
    public void IsCompacting_IsFalseWhenIdle()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        Assert.False(cf.IsCompacting());
    }

    [Fact]
    public void Dispose_ThenUse_ThrowsObjectDisposed()
    {
        var db = OpenDatabase();
        var cf = CreateCf(db, "cf");
        db.Dispose();
        Assert.Throws<ObjectDisposedException>(() => db.BeginTransaction());
        Assert.Throws<ObjectDisposedException>(() => cf.GetStats());
    }
}
