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
using TidesDB.Native;
using Xunit;

namespace TidesDB.Tests;

/// <summary>
/// Checks every mirrored struct against the sizes and offsets the C compiler gives the structs in
/// tidesdb/db.h on a 64-bit target, so a field added, dropped or reordered in either the header or
/// the binding is caught here rather than as memory corruption.
/// </summary>
public class LayoutTests
{
    private static int Off<T>(string field) => (int)Marshal.OffsetOf<T>(field);

    [Fact]
    public void NativeStructs_MatchTheCHeader()
    {
        // the expected figures are those of an LP64 or LLP64 target, where size_t, pointers and
        // time_t are all eight bytes
        if (!Environment.Is64BitProcess) return;

        Assert.Equal(120, Marshal.SizeOf<NativeConfig>());
        Assert.Equal(16, Off<NativeConfig>(nameof(NativeConfig.LogLevel)));
        Assert.Equal(24, Off<NativeConfig>(nameof(NativeConfig.BlockCacheSize)));
        Assert.Equal(48, Off<NativeConfig>(nameof(NativeConfig.LogTruncationAt)));
        Assert.Equal(68, Off<NativeConfig>(nameof(NativeConfig.MemtableSkipListProbability)));
        Assert.Equal(80, Off<NativeConfig>(nameof(NativeConfig.MemtableSyncIntervalUs)));
        Assert.Equal(104, Off<NativeConfig>(nameof(NativeConfig.MemtableL0QueueStallThreshold)));
        Assert.Equal(112, Off<NativeConfig>(nameof(NativeConfig.TxnTimeoutSeconds)));

        Assert.Equal(224, Marshal.SizeOf<NativeColumnFamilyConfig>());
        Assert.Equal(128, Off<NativeColumnFamilyConfig>(nameof(NativeColumnFamilyConfig.LevelSizeRatio)));
        Assert.Equal(144, Off<NativeColumnFamilyConfig>(nameof(NativeColumnFamilyConfig.KeepValuesInline)));
        Assert.Equal(152, Off<NativeColumnFamilyConfig>(nameof(NativeColumnFamilyConfig.BtreeKlogBlockSize)));
        Assert.Equal(160, Off<NativeColumnFamilyConfig>(nameof(NativeColumnFamilyConfig.EncodingPipeline)));
        Assert.Equal(168, Off<NativeColumnFamilyConfig>(nameof(NativeColumnFamilyConfig.EncodingCount)));
        Assert.Equal(172, Off<NativeColumnFamilyConfig>(nameof(NativeColumnFamilyConfig.EnableBloomFilter)));
        Assert.Equal(176, Off<NativeColumnFamilyConfig>(nameof(NativeColumnFamilyConfig.BloomFpr)));
        Assert.Equal(184, Off<NativeColumnFamilyConfig>(nameof(NativeColumnFamilyConfig.DefaultIsolationLevel)));
        Assert.Equal(192, Off<NativeColumnFamilyConfig>(nameof(NativeColumnFamilyConfig.TombstoneDensityTrigger)));
        Assert.Equal(200, Off<NativeColumnFamilyConfig>(nameof(NativeColumnFamilyConfig.TombstoneDensityMinEntries)));
        Assert.Equal(208, Off<NativeColumnFamilyConfig>(nameof(NativeColumnFamilyConfig.CommitHookFn)));
        Assert.Equal(216, Off<NativeColumnFamilyConfig>(nameof(NativeColumnFamilyConfig.CommitHookCtx)));

        Assert.Equal(48, Marshal.SizeOf<NativeCommitOp>());
        Assert.Equal(32, Off<NativeCommitOp>(nameof(NativeCommitOp.Ttl)));
        Assert.Equal(40, Off<NativeCommitOp>(nameof(NativeCommitOp.IsDelete)));

        Assert.Equal(616, Marshal.SizeOf<NativeCfStats>());
        Assert.Equal(8, Off<NativeCfStats>(nameof(NativeCfStats.Config)));
        Assert.Equal(232, Off<NativeCfStats>(nameof(NativeCfStats.LevelSize0)));
        Assert.Equal(296, Off<NativeCfStats>(nameof(NativeCfStats.LevelNumSstables)));
        Assert.Equal(328, Off<NativeCfStats>(nameof(NativeCfStats.LevelKeyCounts)));
        Assert.Equal(392, Off<NativeCfStats>(nameof(NativeCfStats.LevelTombstoneCounts)));
        Assert.Equal(456, Off<NativeCfStats>(nameof(NativeCfStats.TotalKeys)));
        Assert.Equal(488, Off<NativeCfStats>(nameof(NativeCfStats.ReadAmp)));
        Assert.Equal(504, Off<NativeCfStats>(nameof(NativeCfStats.BtreeMaxHeight)));
        Assert.Equal(512, Off<NativeCfStats>(nameof(NativeCfStats.BtreeAvgHeight)));
        Assert.Equal(544, Off<NativeCfStats>(nameof(NativeCfStats.MaxSstDensityLevel)));
        Assert.Equal(552, Off<NativeCfStats>(nameof(NativeCfStats.WalBytesWritten)));
        Assert.Equal(600, Off<NativeCfStats>(nameof(NativeCfStats.UnflushedKeyCount)));
        Assert.Equal(608, Off<NativeCfStats>(nameof(NativeCfStats.FilterResidentBytes)));

        Assert.Equal(56, Marshal.SizeOf<NativeCacheStats>());
        Assert.Equal(8, Off<NativeCacheStats>(nameof(NativeCacheStats.TotalEntries)));
        Assert.Equal(40, Off<NativeCacheStats>(nameof(NativeCacheStats.HitRate)));
        Assert.Equal(48, Off<NativeCacheStats>(nameof(NativeCacheStats.NumPartitions)));

        Assert.Equal(40, Marshal.SizeOf<NativeEncodingStats>());
        Assert.Equal(8, Off<NativeEncodingStats>(nameof(NativeEncodingStats.IdCount)));
        Assert.Equal(16, Off<NativeEncodingStats>(nameof(NativeEncodingStats.LogicalBytes)));
        Assert.Equal(32, Off<NativeEncodingStats>(nameof(NativeEncodingStats.ItemCount)));

        Assert.Equal(288, Marshal.SizeOf<NativeDbStats>());
        Assert.Equal(16, Off<NativeDbStats>(nameof(NativeDbStats.TotalDataSizeBytes)));
        Assert.Equal(32, Off<NativeDbStats>(nameof(NativeDbStats.GlobalSeq)));
        Assert.Equal(48, Off<NativeDbStats>(nameof(NativeDbStats.ActiveTxnCount)));
        Assert.Equal(56, Off<NativeDbStats>(nameof(NativeDbStats.TxnMemoryBytes)));
        Assert.Equal(80, Off<NativeDbStats>(nameof(NativeDbStats.MemtableBytes)));
        Assert.Equal(88, Off<NativeDbStats>(nameof(NativeDbStats.IsFlushing)));
        Assert.Equal(92, Off<NativeDbStats>(nameof(NativeDbStats.NextCfIndex)));
        Assert.Equal(96, Off<NativeDbStats>(nameof(NativeDbStats.WalGeneration)));
        Assert.Equal(160, Off<NativeDbStats>(nameof(NativeDbStats.VlogFileSize)));
        Assert.Equal(280, Off<NativeDbStats>(nameof(NativeDbStats.WriteStallCeilingHits)));

        Assert.Equal(24, Marshal.SizeOf<NativeStallStat>());
        Assert.Equal(120, Marshal.SizeOf<NativeStallStats>());
        Assert.Equal(32, Marshal.SizeOf<NativeIoStat>());
        Assert.Equal(96, Marshal.SizeOf<NativeIoStats>());

        Assert.Equal(24, Marshal.SizeOf<NativeRangeStats>());
        Assert.Equal(16, Off<NativeRangeStats>(nameof(NativeRangeStats.KeysExact)));

        Assert.Equal(24, Marshal.SizeOf<NativePreparedTxn>());
        Assert.Equal(16, Off<NativePreparedTxn>(nameof(NativePreparedTxn.XidSize)));
    }

    [Fact]
    public unsafe void BlittableSizes_MatchMarshalSizes()
    {
        // the structs are passed by pointer without marshalling, so the runtime's own size must
        // agree with the marshaller's
        Assert.Equal(sizeof(NativeConfig), Marshal.SizeOf<NativeConfig>());
        Assert.Equal(sizeof(NativeColumnFamilyConfig), Marshal.SizeOf<NativeColumnFamilyConfig>());
        Assert.Equal(sizeof(NativeCfStats), Marshal.SizeOf<NativeCfStats>());
        Assert.Equal(sizeof(NativeDbStats), Marshal.SizeOf<NativeDbStats>());
        Assert.Equal(sizeof(NativeEncodingStats), Marshal.SizeOf<NativeEncodingStats>());
        Assert.Equal(sizeof(NativeStallStats), Marshal.SizeOf<NativeStallStats>());
        Assert.Equal(sizeof(NativeIoStats), Marshal.SizeOf<NativeIoStats>());
        Assert.Equal(sizeof(NativePreparedTxn), Marshal.SizeOf<NativePreparedTxn>());
    }
}
