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

using TidesDB.Native;

namespace TidesDB;

/// <summary>
/// Configuration for opening a TidesDB instance. The memtable, write-ahead log, value log, block
/// cache and worker pool are shared by every column family, so their settings live here. Every
/// property starts at the native library's default (tidesdb_default_config), so the binding tracks
/// the engine's defaults rather than duplicating them. A numeric field set to 0 is resolved to the
/// library default at open for the thread counts, the block cache size, the open sstable budget,
/// the value separation threshold, the value log segment size, the memtable write buffer size and
/// the memtable skip list settings.
/// </summary>
public sealed class Config
{
    private static readonly NativeConfig s_defaults = NativeMethods.tidesdb_default_config();

    /// <summary>
    /// Path to the database directory.
    /// </summary>
    public required string DbPath { get; init; }

    /// <summary>
    /// Number of flush worker threads.
    /// </summary>
    public int NumFlushThreads { get; init; } = s_defaults.NumFlushThreads;

    /// <summary>
    /// Number of compaction worker threads.
    /// </summary>
    public int NumCompactionThreads { get; init; } = s_defaults.NumCompactionThreads;

    /// <summary>
    /// Minimum severity to log. Logging is process-wide, so the most recently opened database
    /// sets it.
    /// </summary>
    public LogLevel LogLevel { get; init; } = (LogLevel)s_defaults.LogLevel;

    /// <summary>
    /// Size in bytes of the block cache for hot sstable blocks.
    /// </summary>
    public ulong BlockCacheSize { get; init; } = s_defaults.BlockCacheSize;

    /// <summary>
    /// Maximum number of concurrently open SSTable file handles. Lowered at open to what the
    /// process's open-file ceiling allows; raise the ceiling first with
    /// <see cref="Library.RaiseOpenFileLimit"/> if the larger figure is wanted.
    /// </summary>
    public ulong MaxOpenSstables { get; init; } = s_defaults.MaxOpenSstables;

    /// <summary>
    /// Write the log to a file named LOG inside the database directory instead of stderr. The sink
    /// is process-wide, so the last database opened with this set owns it until it closes.
    /// </summary>
    public bool LogToFile { get; init; } = s_defaults.LogToFile != 0;

    /// <summary>
    /// Size in bytes past which the log file is truncated and reopened (0 = never). Ignored unless
    /// <see cref="LogToFile"/> is set.
    /// </summary>
    public ulong LogTruncationAt { get; init; } = s_defaults.LogTruncationAt;

    /// <summary>
    /// Memory the active memtable may occupy before it is rotated (0 = auto). This is a memory
    /// budget, which counts per entry overhead as well as key and value bytes.
    /// </summary>
    public ulong MemtableWriteBufferSize { get; init; } = s_defaults.MemtableWriteBufferSize;

    /// <summary>
    /// Memtable skip list max level (0 = library default).
    /// </summary>
    public int MemtableSkipListMaxLevel { get; init; } = s_defaults.MemtableSkipListMaxLevel;

    /// <summary>
    /// Memtable skip list level probability (0 = library default).
    /// </summary>
    public float MemtableSkipListProbability { get; init; } = s_defaults.MemtableSkipListProbability;

    /// <summary>
    /// Durability mode for the write-ahead log.
    /// </summary>
    public SyncMode MemtableSyncMode { get; init; } = (SyncMode)s_defaults.MemtableSyncMode;

    /// <summary>
    /// fsync interval in microseconds for <see cref="SyncMode.Interval"/> (0 = one second).
    /// Ignored under the other sync modes.
    /// </summary>
    public ulong MemtableSyncIntervalUs { get; init; } = s_defaults.MemtableSyncIntervalUs;

    /// <summary>
    /// Values at or above this size in bytes are stored in the shared value log and referenced
    /// from the key log (0 = library default). Keep it at or under a quarter of a column family's
    /// <see cref="ColumnFamilyConfig.BtreeKlogBlockSize"/>.
    /// </summary>
    public ulong ValueSeparationThreshold { get; init; } = s_defaults.ValueSeparationThreshold;

    /// <summary>
    /// Size in bytes at which the value log seals its active segment and opens a new one
    /// (0 = library default).
    /// </summary>
    public ulong VlogSegmentSize { get; init; } = s_defaults.VlogSegmentSize;

    /// <summary>
    /// Immutable memtable queue depth at which writes stall for backpressure (0 = never stall).
    /// </summary>
    public int MemtableL0QueueStallThreshold { get; init; } = s_defaults.MemtableL0QueueStallThreshold;

    /// <summary>
    /// Seconds the active memtable may sit unwritten before the engine rotates it on its own
    /// (0 = never).
    /// </summary>
    public int MemtableIdleFlushSeconds { get; init; } = s_defaults.MemtableIdleFlushSeconds;

    /// <summary>
    /// Seconds a transaction may stay active before its next operation expires it (0 = no
    /// timeout). Override it for one transaction with <see cref="Transaction.SetTimeout(long)"/>.
    /// </summary>
    public long TxnTimeoutSeconds { get; init; } = s_defaults.TxnTimeoutSeconds;

    /// <summary>
    /// Creates a default configuration with the specified database path.
    /// </summary>
    public static Config Default(string dbPath) => new()
    {
        DbPath = dbPath
    };

    internal NativeConfig ToNative(nint dbPathPtr) => new()
    {
        DbPath = dbPathPtr,
        NumFlushThreads = NumFlushThreads,
        NumCompactionThreads = NumCompactionThreads,
        LogLevel = (int)LogLevel,
        BlockCacheSize = (nuint)BlockCacheSize,
        MaxOpenSstables = (nuint)MaxOpenSstables,
        LogToFile = LogToFile ? 1 : 0,
        LogTruncationAt = (nuint)LogTruncationAt,
        MemtableWriteBufferSize = (nuint)MemtableWriteBufferSize,
        MemtableSkipListMaxLevel = MemtableSkipListMaxLevel,
        MemtableSkipListProbability = MemtableSkipListProbability,
        MemtableSyncMode = (int)MemtableSyncMode,
        MemtableSyncIntervalUs = MemtableSyncIntervalUs,
        ValueSeparationThreshold = (nuint)ValueSeparationThreshold,
        VlogSegmentSize = (nuint)VlogSegmentSize,
        MemtableL0QueueStallThreshold = MemtableL0QueueStallThreshold,
        MemtableIdleFlushSeconds = MemtableIdleFlushSeconds,
        TxnTimeoutSeconds = TxnTimeoutSeconds
    };
}

/// <summary>
/// Configuration for a column family. Every property starts at the native library's default
/// (tidesdb_default_column_family_config), and every property can be changed at runtime with
/// <see cref="ColumnFamily.UpdateRuntimeConfig"/>, since keys are always ordered byte-wise.
/// </summary>
public sealed class ColumnFamilyConfig
{
    private static readonly NativeColumnFamilyConfig s_defaults = NativeMethods.tidesdb_default_column_family_config();

    private readonly CompressionAlgorithm[] _encodingPipeline = PipelineFromNative(s_defaults);

    /// <summary>
    /// Target size ratio between successive levels.
    /// </summary>
    public ulong LevelSizeRatio { get; init; } = s_defaults.LevelSizeRatio;

    /// <summary>
    /// Floor on the level count; the tree sheds levels as data is deleted but not below this.
    /// </summary>
    public int MinLevels { get; init; } = s_defaults.MinLevels;

    /// <summary>
    /// How far above the largest level the dividing level sits.
    /// </summary>
    public int DividingLevelOffset { get; init; } = s_defaults.DividingLevelOffset;

    /// <summary>
    /// Keep every value in the key log whatever its size, ignoring the database's
    /// <see cref="Config.ValueSeparationThreshold"/>.
    /// </summary>
    public bool KeepValuesInline { get; init; } = s_defaults.KeepValuesInline != 0;

    /// <summary>
    /// Target size in bytes of a btree key log node (0 = let the btree choose its own, larger,
    /// default).
    /// </summary>
    public ulong BtreeKlogBlockSize { get; init; } = s_defaults.BtreeKlogBlockSize;

    /// <summary>
    /// Encodings applied in order to key log nodes and separated values, at most eight stages.
    /// Empty stores data verbatim. <see cref="CompressionAlgorithm.None"/> entries are skipped.
    /// </summary>
    public IReadOnlyList<CompressionAlgorithm> EncodingPipeline
    {
        get => _encodingPipeline;
        init => _encodingPipeline = value.Where(a => a != CompressionAlgorithm.None).ToArray();
    }

    /// <summary>
    /// Shorthand for a one stage <see cref="EncodingPipeline"/>. Reads the first stage, or
    /// <see cref="TidesDB.CompressionAlgorithm.None"/> when the pipeline is empty; setting
    /// <see cref="TidesDB.CompressionAlgorithm.None"/> clears the pipeline.
    /// </summary>
    public CompressionAlgorithm CompressionAlgorithm
    {
        get => _encodingPipeline.Length > 0 ? _encodingPipeline[0] : CompressionAlgorithm.None;
        init => _encodingPipeline = value == CompressionAlgorithm.None ? [] : [value];
    }

    /// <summary>
    /// Build bloom filters for point lookup pruning.
    /// </summary>
    public bool EnableBloomFilter { get; init; } = s_defaults.EnableBloomFilter != 0;

    /// <summary>
    /// Target bloom filter false positive rate.
    /// </summary>
    public double BloomFpr { get; init; } = s_defaults.BloomFpr;

    /// <summary>
    /// Isolation level for transactions begun with <see cref="TidesDb.BeginTransaction(ColumnFamily)"/>.
    /// </summary>
    public IsolationLevel DefaultIsolationLevel { get; init; } = (IsolationLevel)s_defaults.DefaultIsolationLevel;

    /// <summary>
    /// L1 SSTable count that triggers compaction.
    /// </summary>
    public int L1FileCountTrigger { get; init; } = s_defaults.L1FileCountTrigger;

    /// <summary>
    /// Per SSTable tombstone density (tombstone count over entries) at or above which compaction
    /// escalates. Range [0.0, 1.0]; 0 disables the check.
    /// </summary>
    public double TombstoneDensityTrigger { get; init; } = s_defaults.TombstoneDensityTrigger;

    /// <summary>
    /// Minimum entry count for an SSTable to be judged by the tombstone density trigger
    /// (0 = no minimum).
    /// </summary>
    public ulong TombstoneDensityMinEntries { get; init; } = s_defaults.TombstoneDensityMinEntries;

    /// <summary>
    /// Creates a default column family configuration from the native library's defaults.
    /// </summary>
    public static ColumnFamilyConfig Default => new();

    internal unsafe NativeColumnFamilyConfig ToNative()
    {
        if (_encodingPipeline.Length > NativeConstants.EncodingPipelineMax)
        {
            throw new TidesDBException(ErrorCode.InvalidArgs, "encoding pipeline has too many stages");
        }

        var n = new NativeColumnFamilyConfig
        {
            LevelSizeRatio = (nuint)LevelSizeRatio,
            MinLevels = MinLevels,
            DividingLevelOffset = DividingLevelOffset,
            KeepValuesInline = KeepValuesInline ? 1 : 0,
            BtreeKlogBlockSize = (nuint)BtreeKlogBlockSize,
            EncodingCount = (byte)_encodingPipeline.Length,
            EnableBloomFilter = EnableBloomFilter ? 1 : 0,
            BloomFpr = BloomFpr,
            DefaultIsolationLevel = (int)DefaultIsolationLevel,
            L1FileCountTrigger = L1FileCountTrigger,
            TombstoneDensityTrigger = TombstoneDensityTrigger,
            TombstoneDensityMinEntries = TombstoneDensityMinEntries,
            CommitHookFn = nint.Zero,
            CommitHookCtx = nint.Zero
        };

        for (int i = 0; i < _encodingPipeline.Length; i++)
        {
            n.EncodingPipeline[i] = (byte)_encodingPipeline[i];
        }

        return n;
    }

    internal static ColumnFamilyConfig FromNative(NativeColumnFamilyConfig n) => new()
    {
        LevelSizeRatio = n.LevelSizeRatio,
        MinLevels = n.MinLevels,
        DividingLevelOffset = n.DividingLevelOffset,
        KeepValuesInline = n.KeepValuesInline != 0,
        BtreeKlogBlockSize = n.BtreeKlogBlockSize,
        EncodingPipeline = PipelineFromNative(n),
        EnableBloomFilter = n.EnableBloomFilter != 0,
        BloomFpr = n.BloomFpr,
        DefaultIsolationLevel = (IsolationLevel)n.DefaultIsolationLevel,
        L1FileCountTrigger = n.L1FileCountTrigger,
        TombstoneDensityTrigger = n.TombstoneDensityTrigger,
        TombstoneDensityMinEntries = n.TombstoneDensityMinEntries
    };

    private static unsafe CompressionAlgorithm[] PipelineFromNative(NativeColumnFamilyConfig n)
    {
        int count = Math.Min((int)n.EncodingCount, NativeConstants.EncodingPipelineMax);
        var pipeline = new CompressionAlgorithm[count];
        for (int i = 0; i < count; i++)
        {
            pipeline[i] = (CompressionAlgorithm)n.EncodingPipeline[i];
        }
        return pipeline;
    }
}
