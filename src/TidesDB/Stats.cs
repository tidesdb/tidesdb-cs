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
/// Statistics about a column family, returned by <see cref="ColumnFamily.GetStats"/>. Memtable
/// figures are database level and live in <see cref="DbStats"/>.
/// </summary>
public sealed record CfStats
{
    /// <summary>
    /// Deepest level that currently holds an SSTable (0 for a family with nothing flushed).
    /// </summary>
    public int NumLevels { get; init; }

    /// <summary>
    /// A copy of the column family configuration.
    /// </summary>
    public ColumnFamilyConfig Config { get; init; } = ColumnFamilyConfig.Default;

    /// <summary>
    /// On-disk size of each level in bytes; index 0 is L1. Has <see cref="NumLevels"/> entries.
    /// </summary>
    public ulong[] LevelSizes { get; init; } = [];

    /// <summary>
    /// SSTable count of each level.
    /// </summary>
    public int[] LevelNumSstables { get; init; } = [];

    /// <summary>
    /// Key count of each level.
    /// </summary>
    public ulong[] LevelKeyCounts { get; init; } = [];

    /// <summary>
    /// Tombstone count of each level.
    /// </summary>
    public ulong[] LevelTombstoneCounts { get; init; } = [];

    /// <summary>
    /// Sum of each SSTable's distinct key count. Add <see cref="UnflushedKeyCount"/> for what is
    /// still in memory.
    /// </summary>
    public ulong TotalKeys { get; init; }

    /// <summary>
    /// The family's own on-disk size, the sum of its key logs. Separated values live in the shared
    /// value log, reported as <see cref="DbStats.VlogFileSize"/>.
    /// </summary>
    public ulong TotalDataSize { get; init; }

    /// <summary>
    /// Average key length in bytes, over distinct keys.
    /// </summary>
    public double AvgKeySize { get; init; }

    /// <summary>
    /// Average value length in bytes, over distinct keys.
    /// </summary>
    public double AvgValueSize { get; init; }

    /// <summary>
    /// Point lookup read amplification, the SSTables a worst case get may probe.
    /// </summary>
    public double ReadAmp { get; init; }

    /// <summary>
    /// Total btree nodes across the column family.
    /// </summary>
    public ulong BtreeTotalNodes { get; init; }

    /// <summary>
    /// Maximum btree height.
    /// </summary>
    public uint BtreeMaxHeight { get; init; }

    /// <summary>
    /// Average btree height.
    /// </summary>
    public double BtreeAvgHeight { get; init; }

    /// <summary>
    /// Sum of tombstone counts across every SSTable in the column family.
    /// </summary>
    public ulong TotalTombstones { get; init; }

    /// <summary>
    /// Ratio of total tombstones to total keys (0.0 if no keys).
    /// </summary>
    public double TombstoneRatio { get; init; }

    /// <summary>
    /// Worst per SSTable tombstone density observed in the column family.
    /// </summary>
    public double MaxSstDensity { get; init; }

    /// <summary>
    /// 1-based level where <see cref="MaxSstDensity"/> was observed (0 if none).
    /// </summary>
    public int MaxSstDensityLevel { get; init; }

    /// <summary>
    /// This family's attributed share of the shared write-ahead log, the encoded size of its own
    /// entries. The database level figure of the same name is the measured one.
    /// </summary>
    public ulong WalBytesWritten { get; init; }

    /// <summary>
    /// On-disk bytes this column family's flushes wrote to L1.
    /// </summary>
    public ulong FlushBytesWritten { get; init; }

    /// <summary>
    /// On-disk bytes this column family's compactions wrote.
    /// </summary>
    public ulong CompactionBytesWritten { get; init; }

    /// <summary>
    /// On-disk bytes this column family's compactions read as input.
    /// </summary>
    public ulong CompactionBytesRead { get; init; }

    /// <summary>
    /// Logical key and value bytes committed to this column family.
    /// </summary>
    public ulong UserBytesWritten { get; init; }

    /// <summary>
    /// Compactions this column family has run.
    /// </summary>
    public ulong CompactionCount { get; init; }

    /// <summary>
    /// Distinct keys resident in the shared memtables for this column family and not yet in any
    /// SSTable.
    /// </summary>
    public ulong UnflushedKeyCount { get; init; }

    /// <summary>
    /// Memory this family's bloom filter directories hold outside the block cache. Zero until a
    /// table is first probed.
    /// </summary>
    public ulong FilterResidentBytes { get; init; }

    internal static unsafe CfStats FromNative(NativeCfStats n)
    {
        int levels = Math.Clamp(n.NumLevels, 0, NativeConstants.MaxLevels);
        var levelSizes = new ulong[levels];
        var levelNumSstables = new int[levels];
        var levelKeyCounts = new ulong[levels];
        var levelTombstoneCounts = new ulong[levels];

        nuint* sizes = &n.LevelSize0;
        for (int i = 0; i < levels; i++)
        {
            levelSizes[i] = sizes[i];
            levelNumSstables[i] = n.LevelNumSstables[i];
            levelKeyCounts[i] = n.LevelKeyCounts[i];
            levelTombstoneCounts[i] = n.LevelTombstoneCounts[i];
        }

        return new CfStats
        {
            NumLevels = n.NumLevels,
            Config = ColumnFamilyConfig.FromNative(n.Config),
            LevelSizes = levelSizes,
            LevelNumSstables = levelNumSstables,
            LevelKeyCounts = levelKeyCounts,
            LevelTombstoneCounts = levelTombstoneCounts,
            TotalKeys = n.TotalKeys,
            TotalDataSize = n.TotalDataSize,
            AvgKeySize = n.AvgKeySize,
            AvgValueSize = n.AvgValueSize,
            ReadAmp = n.ReadAmp,
            BtreeTotalNodes = n.BtreeTotalNodes,
            BtreeMaxHeight = n.BtreeMaxHeight,
            BtreeAvgHeight = n.BtreeAvgHeight,
            TotalTombstones = n.TotalTombstones,
            TombstoneRatio = n.TombstoneRatio,
            MaxSstDensity = n.MaxSstDensity,
            MaxSstDensityLevel = n.MaxSstDensityLevel,
            WalBytesWritten = n.WalBytesWritten,
            FlushBytesWritten = n.FlushBytesWritten,
            CompactionBytesWritten = n.CompactionBytesWritten,
            CompactionBytesRead = n.CompactionBytesRead,
            UserBytesWritten = n.UserBytesWritten,
            CompactionCount = n.CompactionCount,
            UnflushedKeyCount = n.UnflushedKeyCount,
            FilterResidentBytes = n.FilterResidentBytes
        };
    }
}

/// <summary>
/// Database level statistics, returned by <see cref="TidesDb.GetDbStats"/>. The memtable, the value
/// log and the MVCC clock are shared, so their figures live here.
/// </summary>
public sealed class DbStats
{
    /// <summary>
    /// Number of column families.
    /// </summary>
    public int NumColumnFamilies { get; init; }

    /// <summary>
    /// Immutable memtables awaiting flush (the L0 queue depth).
    /// </summary>
    public int ImmutableMemtableCount { get; init; }

    /// <summary>
    /// Compaction jobs queued for the worker pool.
    /// </summary>
    public int CompactionPendingCount { get; init; }

    /// <summary>
    /// Total SSTables across every column family and level.
    /// </summary>
    public int TotalSstableCount { get; init; }

    /// <summary>
    /// On-disk key log bytes across every column family. The value log is reported separately as
    /// <see cref="VlogFileSize"/>.
    /// </summary>
    public ulong TotalDataSizeBytes { get; init; }

    /// <summary>
    /// Currently open SSTable file handles.
    /// </summary>
    public int NumOpenSstables { get; init; }

    /// <summary>
    /// Current global sequence number (the MVCC clock).
    /// </summary>
    public ulong GlobalSeq { get; init; }

    /// <summary>
    /// The oldest frozen snapshot any live transaction holds, at repeatable read and stronger.
    /// </summary>
    public ulong MinSnapshotSeq { get; init; }

    /// <summary>
    /// Live registered transactions, read committed and stronger.
    /// </summary>
    public int ActiveTxnCount { get; init; }

    /// <summary>
    /// Bytes held by in-flight transactions.
    /// </summary>
    public long TxnMemoryBytes { get; init; }

    /// <summary>
    /// Transactions committed since the database opened, single phase and phase two together.
    /// </summary>
    public ulong TxnCommits { get; init; }

    /// <summary>
    /// Commits and prepares refused with <see cref="ErrorCode.Conflict"/> since the database opened.
    /// </summary>
    public ulong TxnConflicts { get; init; }

    /// <summary>
    /// Memory the active memtable occupies, the figure <see cref="Config.MemtableWriteBufferSize"/>
    /// is compared against.
    /// </summary>
    public ulong MemtableBytes { get; init; }

    /// <summary>
    /// Whether an immutable memtable is queued or flushing.
    /// </summary>
    public bool IsFlushing { get; init; }

    /// <summary>
    /// Next column family id to be assigned.
    /// </summary>
    public uint NextCfIndex { get; init; }

    /// <summary>
    /// Generation of the write-ahead log the active memtable appends to.
    /// </summary>
    public ulong WalGeneration { get; init; }

    /// <summary>
    /// SSTables flushed across every column family.
    /// </summary>
    public ulong FlushCount { get; init; }

    /// <summary>
    /// Compactions run across every column family.
    /// </summary>
    public ulong CompactionCount { get; init; }

    /// <summary>
    /// Flush output bytes summed across every column family.
    /// </summary>
    public ulong FlushBytesWritten { get; init; }

    /// <summary>
    /// Compaction output bytes summed across every column family.
    /// </summary>
    public ulong CompactionBytesWritten { get; init; }

    /// <summary>
    /// Compaction input bytes summed across every column family.
    /// </summary>
    public ulong CompactionBytesRead { get; init; }

    /// <summary>
    /// Framed write-ahead log bytes, measured at the append.
    /// </summary>
    public ulong WalBytesWritten { get; init; }

    /// <summary>
    /// Logical committed bytes summed across every column family (the write amplification
    /// denominator).
    /// </summary>
    public ulong UserBytesWritten { get; init; }

    /// <summary>
    /// Total value log file size in bytes.
    /// </summary>
    public ulong VlogFileSize { get; init; }

    /// <summary>
    /// Values currently indexed in the value log.
    /// </summary>
    public ulong VlogValueCount { get; init; }

    /// <summary>
    /// Uncompressed length the indexed values represent, reachable or not.
    /// </summary>
    public ulong VlogUsedBytes { get; init; }

    /// <summary>
    /// On-disk length the indexed values occupy.
    /// </summary>
    public ulong VlogStoredBytes { get; init; }

    /// <summary>
    /// Value log bytes the live SSTables still reference.
    /// </summary>
    public ulong VlogLiveBytes { get; init; }

    /// <summary>
    /// Value log segment files currently open, the one taking appends included.
    /// </summary>
    public ulong VlogSegmentCount { get; init; }

    /// <summary>
    /// Value log bytes ever appended, reclamation rewrites included.
    /// </summary>
    public ulong VlogBytesWritten { get; init; }

    /// <summary>
    /// Value log bytes beyond what the live values account for, the space a reclaim could recover.
    /// </summary>
    public ulong VlogDeadBytes { get; init; }

    /// <summary>
    /// Value log reclaims attempted.
    /// </summary>
    public ulong VlogReclaimCalls { get; init; }

    /// <summary>
    /// Value log reclaim passes that drained a segment.
    /// </summary>
    public ulong VlogReclaimPasses { get; init; }

    /// <summary>
    /// Value log segment files a reclaim has unlinked.
    /// </summary>
    public ulong VlogSegmentsRetired { get; init; }

    /// <summary>
    /// Sealed segments holding so little live data that draining them would free most of a file.
    /// </summary>
    public ulong VlogSegmentsDrainable { get; init; }

    /// <summary>
    /// Commits the L0 admission policy made dwell before admitting.
    /// </summary>
    public ulong WritesThrottled { get; init; }

    /// <summary>
    /// Commits the L0 admission policy made wait for the flush queue to drain.
    /// </summary>
    public ulong WritesBlocked { get; init; }

    /// <summary>
    /// Total microseconds commits were held in L0 admission.
    /// </summary>
    public ulong WriteStallUs { get; init; }

    /// <summary>
    /// Commits admitted only because the admission wait ceiling expired.
    /// </summary>
    public ulong WriteStallCeilingHits { get; init; }

    internal static DbStats FromNative(in NativeDbStats n) => new()
    {
        NumColumnFamilies = n.NumColumnFamilies,
        ImmutableMemtableCount = n.ImmutableMemtableCount,
        CompactionPendingCount = n.CompactionPendingCount,
        TotalSstableCount = n.TotalSstableCount,
        TotalDataSizeBytes = n.TotalDataSizeBytes,
        NumOpenSstables = n.NumOpenSstables,
        GlobalSeq = n.GlobalSeq,
        MinSnapshotSeq = n.MinSnapshotSeq,
        ActiveTxnCount = n.ActiveTxnCount,
        TxnMemoryBytes = n.TxnMemoryBytes,
        TxnCommits = n.TxnCommits,
        TxnConflicts = n.TxnConflicts,
        MemtableBytes = n.MemtableBytes,
        IsFlushing = n.IsFlushing != 0,
        NextCfIndex = n.NextCfIndex,
        WalGeneration = n.WalGeneration,
        FlushCount = n.FlushCount,
        CompactionCount = n.CompactionCount,
        FlushBytesWritten = n.FlushBytesWritten,
        CompactionBytesWritten = n.CompactionBytesWritten,
        CompactionBytesRead = n.CompactionBytesRead,
        WalBytesWritten = n.WalBytesWritten,
        UserBytesWritten = n.UserBytesWritten,
        VlogFileSize = n.VlogFileSize,
        VlogValueCount = n.VlogValueCount,
        VlogUsedBytes = n.VlogUsedBytes,
        VlogStoredBytes = n.VlogStoredBytes,
        VlogLiveBytes = n.VlogLiveBytes,
        VlogSegmentCount = n.VlogSegmentCount,
        VlogBytesWritten = n.VlogBytesWritten,
        VlogDeadBytes = n.VlogDeadBytes,
        VlogReclaimCalls = n.VlogReclaimCalls,
        VlogReclaimPasses = n.VlogReclaimPasses,
        VlogSegmentsRetired = n.VlogSegmentsRetired,
        VlogSegmentsDrainable = n.VlogSegmentsDrainable,
        WritesThrottled = n.WritesThrottled,
        WritesBlocked = n.WritesBlocked,
        WriteStallUs = n.WriteStallUs,
        WriteStallCeilingHits = n.WriteStallCeilingHits
    };
}

/// <summary>
/// Statistics about the block cache.
/// </summary>
public sealed class CacheStats
{
    /// <summary>
    /// Whether the block cache is enabled.
    /// </summary>
    public bool Enabled { get; init; }

    /// <summary>
    /// Total number of cached entries.
    /// </summary>
    public ulong TotalEntries { get; init; }

    /// <summary>
    /// Total bytes used by the cache.
    /// </summary>
    public ulong TotalBytes { get; init; }

    /// <summary>
    /// Number of cache hits.
    /// </summary>
    public ulong Hits { get; init; }

    /// <summary>
    /// Number of cache misses.
    /// </summary>
    public ulong Misses { get; init; }

    /// <summary>
    /// Hit rate (0.0 to 1.0).
    /// </summary>
    public double HitRate { get; init; }

    /// <summary>
    /// Number of cache partitions.
    /// </summary>
    public ulong NumPartitions { get; init; }
}

/// <summary>
/// How much waiting one stall reason accounted for since the database opened.
/// </summary>
/// <param name="Count">How many times a thread waited here.</param>
/// <param name="TotalUs">The summed wait in microseconds.</param>
/// <param name="MaxUs">The longest single wait in microseconds.</param>
public readonly record struct StallStat(ulong Count, ulong TotalUs, ulong MaxUs);

/// <summary>
/// Where writers have been made to wait since the database opened, returned by
/// <see cref="TidesDb.GetStallStats"/>.
/// </summary>
public sealed class StallStats
{
    private readonly StallStat[] _reasons;

    internal StallStats(in NativeStallStats n)
    {
        _reasons =
        [
            From(n.WalAppend),
            From(n.RotateLock),
            From(n.RotateWork),
            From(n.Admission),
            From(n.ManifestCommit)
        ];
    }

    /// <summary>
    /// The totals for one reason.
    /// </summary>
    public StallStat this[StallReason reason] => _reasons[(int)reason];

    /// <summary>
    /// Every reason with its totals, in enum order.
    /// </summary>
    public IReadOnlyDictionary<StallReason, StallStat> All =>
        Enum.GetValues<StallReason>().ToDictionary(r => r, r => _reasons[(int)r]);

    private static StallStat From(in NativeStallStat s) => new(s.Count, s.TotalUs, s.MaxUs);
}

/// <summary>
/// What one class of file asked of the device since the database opened.
/// </summary>
/// <param name="Ops">Writes issued.</param>
/// <param name="Bytes">Bytes written.</param>
/// <param name="TotalUs">The summed time inside those writes in microseconds.</param>
/// <param name="MaxUs">The slowest single write in microseconds.</param>
public readonly record struct IoStat(ulong Ops, ulong Bytes, ulong TotalUs, ulong MaxUs);

/// <summary>
/// What each class of file asked of the device, returned by <see cref="TidesDb.GetIoStats"/>. Only
/// files opened through the engine's descriptor manager are counted.
/// </summary>
public sealed class IoStats
{
    private readonly IoStat[] _classes;

    internal IoStats(in NativeIoStats n)
    {
        _classes = [From(n.Sstable), From(n.Wal), From(n.Vlog)];
    }

    /// <summary>
    /// The totals for one class.
    /// </summary>
    public IoStat this[IoClass ioClass] => _classes[(int)ioClass];

    /// <summary>
    /// Every class with its totals, in enum order.
    /// </summary>
    public IReadOnlyDictionary<IoClass, IoStat> All =>
        Enum.GetValues<IoClass>().ToDictionary(c => c, c => _classes[(int)c]);

    private static IoStat From(in NativeIoStat s) => new(s.Ops, s.Bytes, s.TotalUs, s.MaxUs);
}

/// <summary>
/// What one encoding chain achieved on the data it wrote, returned by
/// <see cref="TidesDb.GetKlogEncodingStats"/> and <see cref="TidesDb.GetVlogEncodingStats"/>.
/// </summary>
public sealed class EncodingStats
{
    /// <summary>
    /// The encoding ids in the order applied, empty when the data was stored verbatim. Ids 1 to 4
    /// are <see cref="CompressionAlgorithm"/> values.
    /// </summary>
    public byte[] Ids { get; init; } = [];

    /// <summary>
    /// What the data amounts to before encoding.
    /// </summary>
    public ulong LogicalBytes { get; init; }

    /// <summary>
    /// What it occupies on disk.
    /// </summary>
    public ulong StoredBytes { get; init; }

    /// <summary>
    /// Values for the value log, SSTables for the key logs.
    /// </summary>
    public ulong ItemCount { get; init; }

    /// <summary>
    /// The realised ratio, logical over stored bytes, or 0 when nothing is stored.
    /// </summary>
    public double Ratio => StoredBytes == 0 ? 0 : (double)LogicalBytes / StoredBytes;

    internal static unsafe EncodingStats FromNative(NativeEncodingStats n)
    {
        int count = Math.Clamp(n.IdCount, 0, NativeConstants.EncodingPipelineMax);
        var ids = new byte[count];
        for (int i = 0; i < count; i++)
        {
            ids[i] = n.Ids[i];
        }
        return new EncodingStats
        {
            Ids = ids,
            LogicalBytes = n.LogicalBytes,
            StoredBytes = n.StoredBytes,
            ItemCount = n.ItemCount
        };
    }
}

/// <summary>
/// What a query planner needs to know about a key range, returned by
/// <see cref="ColumnFamily.GetRangeStats"/>.
/// </summary>
public sealed class RangeStats
{
    /// <summary>
    /// Sorted runs a scan of the range would merge.
    /// </summary>
    public ulong SstablesOverlapping { get; init; }

    /// <summary>
    /// Live keys the range holds, tombstoned and superseded versions excluded.
    /// </summary>
    public ulong EstimatedKeys { get; init; }

    /// <summary>
    /// True when <see cref="EstimatedKeys"/> was counted rather than estimated from metadata.
    /// </summary>
    public bool KeysExact { get; init; }
}
