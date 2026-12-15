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

namespace TidesDB.Native;

// Every struct here mirrors one in tidesdb/db.h field for field and in the same order, so that
// sequential layout reproduces the C alignment. LayoutTests checks the sizes and offsets.

internal static class NativeConstants
{
    // TDB_MAX_CF_NAME_LEN
    internal const int MaxCfNameLen = 128;

    // TDB_ENCODING_PIPELINE_MAX
    internal const int EncodingPipelineMax = 8;

    // TDB_MAX_RANGE_BOUND_SIZE
    internal const int MaxRangeBoundSize = 256;

    // TDB_MAX_LEVELS
    internal const int MaxLevels = 8;

    // TDB_MAX_ENCODING_CHAINS
    internal const int MaxEncodingChains = 16;
}

// tidesdb_config_t
[StructLayout(LayoutKind.Sequential)]
internal struct NativeConfig
{
    public nint DbPath;
    public int NumFlushThreads;
    public int NumCompactionThreads;
    public int LogLevel;
    public nuint BlockCacheSize;
    public nuint MaxOpenSstables;
    public int LogToFile;
    public nuint LogTruncationAt;
    public nuint MemtableWriteBufferSize;
    public int MemtableSkipListMaxLevel;
    public float MemtableSkipListProbability;
    public int MemtableSyncMode;
    public ulong MemtableSyncIntervalUs;
    public nuint ValueSeparationThreshold;
    public nuint VlogSegmentSize;
    public int MemtableL0QueueStallThreshold;
    public int MemtableIdleFlushSeconds;
    public long TxnTimeoutSeconds;
}

// tidesdb_column_family_config_t
[StructLayout(LayoutKind.Sequential)]
internal unsafe struct NativeColumnFamilyConfig
{
    public fixed byte Name[NativeConstants.MaxCfNameLen];
    public nuint LevelSizeRatio;
    public int MinLevels;
    public int DividingLevelOffset;
    public int KeepValuesInline;
    public nuint BtreeKlogBlockSize;
    public fixed byte EncodingPipeline[NativeConstants.EncodingPipelineMax];
    public byte EncodingCount;
    public int EnableBloomFilter;
    public double BloomFpr;
    public int DefaultIsolationLevel;
    public int L1FileCountTrigger;
    public double TombstoneDensityTrigger;
    public ulong TombstoneDensityMinEntries;
    public nint CommitHookFn;
    public nint CommitHookCtx;
}

// tidesdb_commit_op_t
[StructLayout(LayoutKind.Sequential)]
internal struct NativeCommitOp
{
    public nint Key;
    public nuint KeySize;
    public nint Value;
    public nuint ValueSize;
    public long Ttl;
    public int IsDelete;
}

// tidesdb_cf_stats_t. The size_t level_sizes array is spelled out field by field so it keeps the
// width of size_t on every target; a fixed buffer cannot hold nuint.
[StructLayout(LayoutKind.Sequential)]
internal unsafe struct NativeCfStats
{
    public int NumLevels;
    public NativeColumnFamilyConfig Config;
    public nuint LevelSize0;
    public nuint LevelSize1;
    public nuint LevelSize2;
    public nuint LevelSize3;
    public nuint LevelSize4;
    public nuint LevelSize5;
    public nuint LevelSize6;
    public nuint LevelSize7;
    public fixed int LevelNumSstables[NativeConstants.MaxLevels];
    public fixed ulong LevelKeyCounts[NativeConstants.MaxLevels];
    public fixed ulong LevelTombstoneCounts[NativeConstants.MaxLevels];
    public ulong TotalKeys;
    public ulong TotalDataSize;
    public double AvgKeySize;
    public double AvgValueSize;
    public double ReadAmp;
    public ulong BtreeTotalNodes;
    public uint BtreeMaxHeight;
    public double BtreeAvgHeight;
    public ulong TotalTombstones;
    public double TombstoneRatio;
    public double MaxSstDensity;
    public int MaxSstDensityLevel;
    public ulong WalBytesWritten;
    public ulong FlushBytesWritten;
    public ulong CompactionBytesWritten;
    public ulong CompactionBytesRead;
    public ulong UserBytesWritten;
    public ulong CompactionCount;
    public ulong UnflushedKeyCount;
    public ulong FilterResidentBytes;
}

// tidesdb_cache_stats_t
[StructLayout(LayoutKind.Sequential)]
internal struct NativeCacheStats
{
    public int Enabled;
    public nuint TotalEntries;
    public nuint TotalBytes;
    public ulong Hits;
    public ulong Misses;
    public double HitRate;
    public nuint NumPartitions;
}

// tidesdb_encoding_stats_t
[StructLayout(LayoutKind.Sequential)]
internal unsafe struct NativeEncodingStats
{
    public fixed byte Ids[NativeConstants.EncodingPipelineMax];
    public int IdCount;
    public ulong LogicalBytes;
    public ulong StoredBytes;
    public ulong ItemCount;
}

// tidesdb_db_stats_t
[StructLayout(LayoutKind.Sequential)]
internal struct NativeDbStats
{
    public int NumColumnFamilies;
    public int ImmutableMemtableCount;
    public int CompactionPendingCount;
    public int TotalSstableCount;
    public ulong TotalDataSizeBytes;
    public int NumOpenSstables;
    public ulong GlobalSeq;
    public ulong MinSnapshotSeq;
    public int ActiveTxnCount;
    public long TxnMemoryBytes;
    public ulong TxnCommits;
    public ulong TxnConflicts;
    public nuint MemtableBytes;
    public int IsFlushing;
    public uint NextCfIndex;
    public ulong WalGeneration;
    public ulong FlushCount;
    public ulong CompactionCount;
    public ulong FlushBytesWritten;
    public ulong CompactionBytesWritten;
    public ulong CompactionBytesRead;
    public ulong WalBytesWritten;
    public ulong UserBytesWritten;
    public ulong VlogFileSize;
    public ulong VlogValueCount;
    public ulong VlogUsedBytes;
    public ulong VlogStoredBytes;
    public ulong VlogLiveBytes;
    public ulong VlogSegmentCount;
    public ulong VlogBytesWritten;
    public ulong VlogDeadBytes;
    public ulong VlogReclaimCalls;
    public ulong VlogReclaimPasses;
    public ulong VlogSegmentsRetired;
    public ulong VlogSegmentsDrainable;
    public ulong WritesThrottled;
    public ulong WritesBlocked;
    public ulong WriteStallUs;
    public ulong WriteStallCeilingHits;
}

// tidesdb_stall_stat_t
[StructLayout(LayoutKind.Sequential)]
internal struct NativeStallStat
{
    public ulong Count;
    public ulong TotalUs;
    public ulong MaxUs;
}

// tidesdb_stall_stats_t, one field per tidesdb_stall_reason_t in enum order
[StructLayout(LayoutKind.Sequential)]
internal struct NativeStallStats
{
    public NativeStallStat WalAppend;
    public NativeStallStat RotateLock;
    public NativeStallStat RotateWork;
    public NativeStallStat Admission;
    public NativeStallStat ManifestCommit;
}

// tidesdb_io_stat_t
[StructLayout(LayoutKind.Sequential)]
internal struct NativeIoStat
{
    public ulong Ops;
    public ulong Bytes;
    public ulong TotalUs;
    public ulong MaxUs;
}

// tidesdb_io_stats_t, one field per tidesdb_io_class_t in enum order
[StructLayout(LayoutKind.Sequential)]
internal struct NativeIoStats
{
    public NativeIoStat Sstable;
    public NativeIoStat Wal;
    public NativeIoStat Vlog;
}

// tidesdb_range_stats_t
[StructLayout(LayoutKind.Sequential)]
internal struct NativeRangeStats
{
    public ulong SstablesOverlapping;
    public ulong EstimatedKeys;
    public int KeysExact;
}

// tidesdb_prepared_txn_t
[StructLayout(LayoutKind.Sequential)]
internal struct NativePreparedTxn
{
    public nint Txn;
    public nint Xid;
    public nuint XidSize;
}
