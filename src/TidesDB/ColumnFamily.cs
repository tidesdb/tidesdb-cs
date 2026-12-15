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

namespace TidesDB;

/// <summary>
/// Represents a TidesDB column family, an isolated key space with its own configuration. Column
/// families share the database's memtable, write-ahead log, value log and block cache. The handle
/// is valid until the column family is dropped or the database is disposed.
/// </summary>
public sealed class ColumnFamily
{
    internal readonly nint Handle;
    private readonly TidesDb _db;

    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate int NativeCommitHookFn(nint ops, int numOps, ulong commitSeq, nint ctx);

    private static readonly NativeCommitHookFn s_hookBridge = CommitHookBridge;
    private static readonly nint s_hookBridgePtr = Marshal.GetFunctionPointerForDelegate(s_hookBridge);

    internal ColumnFamily(TidesDb db, nint handle, string name)
    {
        _db = db;
        Handle = handle;
        Name = name;
    }

    /// <summary>
    /// The name this handle was looked up by. A later rename does not change it.
    /// </summary>
    public string Name { get; }

    /// <summary>
    /// Sets a commit hook callback that fires synchronously after every transaction commit (and
    /// every <see cref="Transaction.CommitPrepared"/>) that touches this column family. The hook
    /// receives the column family's whole batch once the commit is logged, applied and visible; it
    /// is not a durability signal under <see cref="SyncMode.None"/> or <see cref="SyncMode.Interval"/>.
    /// The hook belongs to the column family rather than this handle, and replaces any previous
    /// hook. Replaced callbacks are kept alive until the database is disposed, since a commit on
    /// another thread may still be running one.
    /// </summary>
    /// <param name="handler">The commit hook callback.</param>
    public void SetCommitHook(CommitHookHandler handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        var dbHandle = _db.HandleForUse;

        var gcHandle = GCHandle.Alloc(handler);
        var result = NativeMethods.tidesdb_cf_set_commit_hook(
            dbHandle, Handle, s_hookBridgePtr, GCHandle.ToIntPtr(gcHandle));

        if (result != 0)
        {
            gcHandle.Free();
            TidesDBException.ThrowIfError(result, "failed to set commit hook");
        }

        _db.KeepAlive(gcHandle);
    }

    /// <summary>
    /// Clears the commit hook for this column family.
    /// </summary>
    public void ClearCommitHook()
    {
        var result = NativeMethods.tidesdb_cf_set_commit_hook(_db.HandleForUse, Handle, nint.Zero, nint.Zero);
        TidesDBException.ThrowIfError(result, "failed to clear commit hook");
    }

    private static int CommitHookBridge(nint ops, int numOps, ulong commitSeq, nint ctx)
    {
        try
        {
            var handle = GCHandle.FromIntPtr(ctx);
            var callback = (CommitHookHandler)handle.Target!;

            var count = ops == nint.Zero ? 0 : Math.Max(numOps, 0);
            var managedOps = new CommitOp[count];
            var structSize = Marshal.SizeOf<NativeCommitOp>();
            for (int i = 0; i < count; i++)
            {
                var nativeOp = Marshal.PtrToStructure<NativeCommitOp>(ops + i * structSize);
                var isDelete = nativeOp.IsDelete != 0;
                var bytes = NativeBuffer.Copy(nativeOp.Value, nativeOp.ValueSize);

                // a range or prefix delete carries its exclusive upper bound in the value
                managedOps[i] = new CommitOp
                {
                    Key = NativeBuffer.Copy(nativeOp.Key, nativeOp.KeySize),
                    Value = isDelete ? null : bytes,
                    RangeEnd = isDelete && bytes.Length > 0 ? bytes : null,
                    Ttl = nativeOp.Ttl,
                    IsDelete = isDelete
                };
            }

            callback(managedOps, commitSeq);
            return 0;
        }
        catch
        {
            return -1;
        }
    }

    /// <summary>
    /// Checks if a compaction is in progress for this column family. This is also true while a
    /// runtime configuration update or a rename holds the family.
    /// </summary>
    /// <returns>True if compaction is in progress.</returns>
    public bool IsCompacting()
    {
        _db.ThrowIfClosed();
        return NativeMethods.tidesdb_is_compacting(Handle) == 1;
    }

    /// <summary>
    /// Synchronously runs one forced compaction pass on this column family, merging even when no
    /// trigger is due. Throws with <see cref="ErrorCode.Locked"/> at once, without waiting, if a
    /// compaction already holds the family; retry later.
    /// </summary>
    public void Compact()
    {
        var result = NativeMethods.tidesdb_compact(_db.HandleForUse, Handle);
        TidesDBException.ThrowIfError(result, "failed to compact column family");
    }

    /// <summary>
    /// Synchronously compacts every SSTable whose key range overlaps [startKey, endKey), merging
    /// toward the largest level affected. Pass an empty span for either endpoint to leave it
    /// unbounded; both empty is rejected with <see cref="ErrorCode.InvalidArgs"/> (use
    /// <see cref="Compact"/>). Throws with <see cref="ErrorCode.Locked"/> if a compaction already
    /// holds the family or the layout moved while planning; retry later.
    /// </summary>
    /// <param name="startKey">Inclusive lower bound, or empty for unbounded.</param>
    /// <param name="endKey">Exclusive upper bound, or empty for unbounded.</param>
    public void CompactRange(ReadOnlySpan<byte> startKey, ReadOnlySpan<byte> endKey)
    {
        var dbHandle = _db.HandleForUse;
        int result;
        unsafe
        {
            fixed (byte* startPtr = startKey)
            fixed (byte* endPtr = endKey)
            {
                result = NativeMethods.tidesdb_compact_range(
                    dbHandle, Handle,
                    startKey.IsEmpty ? null : startPtr, (nuint)startKey.Length,
                    endKey.IsEmpty ? null : endPtr, (nuint)endKey.Length);
            }
        }
        TidesDBException.ThrowIfError(result, "failed to compact range");
    }

    /// <summary>
    /// Applies a new configuration to this column family at runtime. Every field may change,
    /// since byte-wise key ordering keeps all SSTables mergeable; the name and id are preserved.
    /// The configuration is validated as on create. Throws with <see cref="ErrorCode.Locked"/>
    /// without waiting if the family is compacting or under another reconfiguration or rename.
    /// </summary>
    /// <param name="config">The new column family configuration.</param>
    /// <param name="persistToDisk">True to persist the configuration in the manifest, false to
    /// apply it in memory only.</param>
    public void UpdateRuntimeConfig(ColumnFamilyConfig config, bool persistToDisk = true)
    {
        ArgumentNullException.ThrowIfNull(config);
        var nativeConfig = config.ToNative();
        var result = NativeMethods.tidesdb_cf_update_runtime_config(
            _db.HandleForUse, Handle, ref nativeConfig, persistToDisk ? 1 : 0);
        TidesDBException.ThrowIfError(result, "failed to update runtime config");
    }

    /// <summary>
    /// Gets statistics about this column family. Memtable figures are database level and live in
    /// <see cref="DbStats"/>.
    /// </summary>
    public CfStats GetStats()
    {
        _db.ThrowIfClosed();
        var native = new NativeCfStats();
        var result = NativeMethods.tidesdb_get_cf_stats(Handle, ref native);
        TidesDBException.ThrowIfError(result, "failed to get column family stats");
        return CfStats.FromNative(native);
    }

    /// <summary>
    /// Estimates the number of distinct keys in this column family.
    /// </summary>
    /// <returns>The estimated distinct key count.</returns>
    public ulong EstimateCardinality()
    {
        _db.ThrowIfClosed();
        var result = NativeMethods.tidesdb_cf_estimate_cardinality(Handle, out var estimate);
        TidesDBException.ThrowIfError(result, "failed to estimate cardinality");
        return estimate;
    }

    /// <summary>
    /// Describes the key range [keyA, keyB) for a query planner, reporting both what a scan of it
    /// would cost and how many live keys it holds, from one layout snapshot. The count includes
    /// data still in the memtables. A range small enough to walk is counted exactly; a wider one is
    /// estimated from SSTable metadata.
    /// </summary>
    /// <param name="keyA">Inclusive range start.</param>
    /// <param name="keyB">Exclusive range end.</param>
    /// <returns>The range statistics.</returns>
    public RangeStats GetRangeStats(ReadOnlySpan<byte> keyA, ReadOnlySpan<byte> keyB)
    {
        var dbHandle = _db.HandleForUse;
        int result;
        NativeRangeStats native;
        unsafe
        {
            fixed (byte* aPtr = keyA)
            fixed (byte* bPtr = keyB)
            {
                result = NativeMethods.tidesdb_range_stats(
                    dbHandle, Handle,
                    aPtr, (nuint)keyA.Length,
                    bPtr, (nuint)keyB.Length,
                    out native);
            }
        }
        TidesDBException.ThrowIfError(result, "failed to get range stats");
        return new RangeStats
        {
            SstablesOverlapping = native.SstablesOverlapping,
            EstimatedKeys = native.EstimatedKeys,
            KeysExact = native.KeysExact != 0
        };
    }
}
