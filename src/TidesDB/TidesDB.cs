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
/// TidesDB database instance. A database directory can be open in only one handle at a time; a
/// second open, from this process or another, fails with <see cref="ErrorCode.Locked"/>. Every
/// transaction, iterator and snapshot derived from the database must be disposed before it is.
/// </summary>
public sealed class TidesDb : IDisposable
{
    private nint _handle;
    private bool _disposed;
    private readonly List<GCHandle> _hookHandles = new();
    private readonly object _hookLock = new();

    private TidesDb(nint handle)
    {
        _handle = handle;
    }

    /// <summary>
    /// Opens or creates a TidesDB instance with the given configuration, recovering the manifest,
    /// SSTables and write-ahead log. The configuration is copied, so it need not outlive the call.
    /// Fails with <see cref="ErrorCode.RootExecution"/> when the process runs as root on a POSIX
    /// system, and with <see cref="ErrorCode.Locked"/> when another handle holds the directory.
    /// </summary>
    /// <param name="config">The database configuration.</param>
    /// <returns>A new TidesDB instance.</returns>
    public static TidesDb Open(Config config)
    {
        ArgumentNullException.ThrowIfNull(config);
        var dbPathPtr = Marshal.StringToCoTaskMemUTF8(config.DbPath);
        try
        {
            var nativeConfig = config.ToNative(dbPathPtr);
            var result = NativeMethods.tidesdb_open(ref nativeConfig, out var dbHandle);
            TidesDBException.ThrowIfError(result, "failed to open database");
            return new TidesDb(dbHandle);
        }
        finally
        {
            Marshal.FreeCoTaskMem(dbPathPtr);
        }
    }

    /// <summary>
    /// Creates a new column family with the given configuration.
    /// </summary>
    /// <param name="name">The column family name, non-empty and shorter than 128 bytes.</param>
    /// <param name="config">The column family configuration, or null for the defaults.</param>
    public void CreateColumnFamily(string name, ColumnFamilyConfig? config = null)
    {
        ThrowIfDisposed();
        config ??= ColumnFamilyConfig.Default;

        var nativeConfig = config.ToNative();
        var result = NativeMethods.tidesdb_create_column_family(_handle, name, ref nativeConfig);
        TidesDBException.ThrowIfError(result, "failed to create column family");
    }

    /// <summary>
    /// Drops a column family and all associated data. This cannot be undone, and any handle held
    /// for the column family is invalid afterwards.
    /// </summary>
    /// <param name="name">The column family name.</param>
    public void DropColumnFamily(string name)
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_drop_column_family(_handle, name);
        TidesDBException.ThrowIfError(result, "failed to drop column family");
    }

    /// <summary>
    /// Clones a column family to a new name. The whole memtable is flushed first, so the clone is
    /// a point-in-time copy of everything written before the call. A commit hook is not copied.
    /// </summary>
    /// <param name="sourceName">The source column family name.</param>
    /// <param name="destName">The destination column family name.</param>
    public void CloneColumnFamily(string sourceName, string destName)
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_clone_column_family(_handle, sourceName, destName);
        TidesDBException.ThrowIfError(result, "failed to clone column family");
    }

    /// <summary>
    /// Renames a column family atomically. Existing handles stay valid and keep referring to it.
    /// </summary>
    /// <param name="oldName">The current column family name.</param>
    /// <param name="newName">The new column family name.</param>
    public void RenameColumnFamily(string oldName, string newName)
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_rename_column_family(_handle, oldName, newName);
        TidesDBException.ThrowIfError(result, "failed to rename column family");
    }

    /// <summary>
    /// Gets a column family by name.
    /// </summary>
    /// <param name="name">The column family name.</param>
    /// <returns>The column family, or null if not found.</returns>
    public ColumnFamily? GetColumnFamily(string name)
    {
        ThrowIfDisposed();
        var cfHandle = NativeMethods.tidesdb_get_column_family(_handle, name);
        return cfHandle == nint.Zero ? null : new ColumnFamily(this, cfHandle, name);
    }

    /// <summary>
    /// Lists all column families in the database.
    /// </summary>
    /// <returns>An array of column family names.</returns>
    public string[] ListColumnFamilies()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_list_column_families(_handle, out var namesPtr, out var count);
        TidesDBException.ThrowIfError(result, "failed to list column families");

        if (count == 0 || namesPtr == nint.Zero)
        {
            return [];
        }

        var names = new string[count];
        for (int i = 0; i < count; i++)
        {
            var namePtr = Marshal.ReadIntPtr(namesPtr, i * nint.Size);
            names[i] = Marshal.PtrToStringUTF8(namePtr) ?? "";
            NativeMethods.tidesdb_free(namePtr);
        }
        NativeMethods.tidesdb_free(namesPtr);

        return names;
    }

    /// <summary>
    /// Begins a new transaction at the default isolation level (<see cref="IsolationLevel.ReadCommitted"/>).
    /// </summary>
    /// <returns>A new transaction.</returns>
    public Transaction BeginTransaction()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_txn_begin(_handle, out var txnHandle);
        TidesDBException.ThrowIfError(result, "failed to begin transaction");
        return new Transaction(txnHandle);
    }

    /// <summary>
    /// Begins a new transaction with the specified isolation level.
    /// </summary>
    /// <param name="isolation">The isolation level.</param>
    /// <returns>A new transaction.</returns>
    public Transaction BeginTransaction(IsolationLevel isolation)
    {
        ThrowIfDisposed();
        TidesDBException.ThrowIfInvalidIsolation(isolation, "failed to begin transaction with isolation");
        var result = NativeMethods.tidesdb_txn_begin_with_isolation(_handle, (int)isolation, out var txnHandle);
        TidesDBException.ThrowIfError(result, "failed to begin transaction with isolation");
        return new Transaction(txnHandle);
    }

    /// <summary>
    /// Begins a new transaction at the column family's configured
    /// <see cref="ColumnFamilyConfig.DefaultIsolationLevel"/>.
    /// </summary>
    /// <param name="cf">The column family whose default isolation level to use.</param>
    /// <returns>A new transaction.</returns>
    public Transaction BeginTransaction(ColumnFamily cf)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cf);
        var result = NativeMethods.tidesdb_txn_begin_cf(_handle, cf.Handle, out var txnHandle);
        TidesDBException.ThrowIfError(result, "failed to begin transaction for column family");
        return new Transaction(txnHandle);
    }

    /// <summary>
    /// Names the database as it stands now so it can be read again later with
    /// <see cref="BeginTransactionAtSnapshot"/>. Dispose the snapshot as soon as the point in time
    /// is no longer wanted.
    /// </summary>
    /// <returns>A new snapshot.</returns>
    public Snapshot CreateSnapshot()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_snapshot_create(_handle, out var snapshotHandle);
        TidesDBException.ThrowIfError(result, "failed to create snapshot");
        return new Snapshot(snapshotHandle);
    }

    /// <summary>
    /// Begins a transaction whose reads resolve as of a snapshot. The transaction runs at
    /// <see cref="IsolationLevel.RepeatableRead"/> pinned to the snapshot's sequence and is not
    /// read-only; its commit validates its reads against that older point in time. The snapshot
    /// must outlive the transaction.
    /// </summary>
    /// <param name="snapshot">The snapshot to read at.</param>
    /// <returns>A new transaction.</returns>
    public Transaction BeginTransactionAtSnapshot(Snapshot snapshot)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(snapshot);
        var result = NativeMethods.tidesdb_txn_begin_at_snapshot(_handle, snapshot.Handle, out var txnHandle);
        TidesDBException.ThrowIfError(result, "failed to begin transaction at snapshot");
        return new Transaction(txnHandle);
    }

    /// <summary>
    /// Begins a transaction reading as of an explicit sequence, such as one read back from
    /// <see cref="Transaction.ReadSnapshot"/>. Fails with <see cref="ErrorCode.TooOld"/> once a
    /// collection has run below the sequence; a sequence stays readable only while an open
    /// transaction or a <see cref="Snapshot"/> holds it.
    /// </summary>
    /// <param name="seq">The sequence to read at.</param>
    /// <returns>A new transaction.</returns>
    public Transaction BeginTransactionAtSeq(ulong seq)
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_txn_begin_at_seq(_handle, seq, out var txnHandle);
        TidesDBException.ThrowIfError(result, "failed to begin transaction at sequence");
        return new Transaction(txnHandle);
    }

    /// <summary>
    /// The oldest sequence <see cref="BeginTransactionAtSeq"/> still accepts. It only rises while
    /// the database is open, and is not persisted across a reopen.
    /// </summary>
    public ulong OldestReadableSeq
    {
        get
        {
            ThrowIfDisposed();
            return NativeMethods.tidesdb_oldest_readable_seq(_handle);
        }
    }

    /// <summary>
    /// Lists the transactions that were durably prepared before the last shutdown and never
    /// committed or rolled back, each in the <see cref="TxnState.Prepared"/> state, so a
    /// coordinator can finish deciding them. The set is fixed when the database opens, so calling
    /// this again before reopening lists the same transactions; resolve each entry once.
    /// </summary>
    /// <returns>The in-doubt transactions.</returns>
    public unsafe PreparedTransaction[] RecoverPrepared()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_recover_prepared(_handle, null, 0, out var count);
        TidesDBException.ThrowIfError(result, "failed to count prepared transactions");
        if (count <= 0)
        {
            return [];
        }

        var entries = new NativePreparedTxn[count];
        fixed (NativePreparedTxn* p = entries)
        {
            result = NativeMethods.tidesdb_recover_prepared(_handle, p, count, out count);
        }
        TidesDBException.ThrowIfError(result, "failed to recover prepared transactions");

        var prepared = new PreparedTransaction[count];
        for (int i = 0; i < count; i++)
        {
            prepared[i] = new PreparedTransaction(
                NativeBuffer.Copy(entries[i].Xid, entries[i].XidSize),
                new Transaction(entries[i].Txn));
        }
        return prepared;
    }

    /// <summary>
    /// Rotates and flushes the shared memtable to SSTables, waiting a bounded time for the
    /// immutable queue to drain. Fails with <see cref="ErrorCode.Locked"/> if the queue had not
    /// drained in time; the flush itself carries on.
    /// </summary>
    public void FlushMemtable()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_flush_memtable(_handle);
        TidesDBException.ThrowIfError(result, "failed to flush memtable");
    }

    /// <summary>
    /// Checks whether an immutable memtable is queued or flushing.
    /// </summary>
    /// <returns>True if a flush is in progress.</returns>
    public bool IsFlushing()
    {
        ThrowIfDisposed();
        return NativeMethods.tidesdb_is_flushing(_handle) == 1;
    }

    /// <summary>
    /// Forces an fsync of the shared write-ahead log, for explicit durability control under
    /// <see cref="SyncMode.None"/> or <see cref="SyncMode.Interval"/>.
    /// </summary>
    public void SyncWal()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_sync_wal(_handle);
        TidesDBException.ThrowIfError(result, "failed to sync WAL");
    }

    /// <summary>
    /// Writes a directly openable copy of the committed database state into a directory. The
    /// backup briefly holds commits while it captures a consistent cut; a commit or prepare held
    /// past the wait bound fails with <see cref="ErrorCode.Locked"/> and has aborted its
    /// transaction.
    /// </summary>
    /// <param name="dir">The backup directory path. Must be absent or empty.</param>
    public void Backup(string dir)
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_backup(_handle, dir);
        TidesDBException.ThrowIfError(result, "failed to backup database");
    }

    /// <summary>
    /// Establishes a durability barrier in the live database: flushes the memtable to L1, then
    /// forces the value log, the write-ahead log and the manifest to disk regardless of the sync
    /// mode. It writes no copy anywhere; use <see cref="Backup"/> for that.
    /// </summary>
    public void Checkpoint()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_checkpoint(_handle);
        TidesDBException.ThrowIfError(result, "failed to checkpoint database");
    }

    /// <summary>
    /// Gets database level statistics.
    /// </summary>
    /// <returns>Database level statistics.</returns>
    public DbStats GetDbStats()
    {
        ThrowIfDisposed();
        var nativeStats = new NativeDbStats();
        var result = NativeMethods.tidesdb_get_db_stats(_handle, ref nativeStats);
        TidesDBException.ThrowIfError(result, "failed to get database stats");
        return DbStats.FromNative(nativeStats);
    }

    /// <summary>
    /// Gets statistics about the block cache.
    /// </summary>
    /// <returns>Cache statistics.</returns>
    public CacheStats GetCacheStats()
    {
        ThrowIfDisposed();
        var nativeStats = new NativeCacheStats();
        var result = NativeMethods.tidesdb_get_cache_stats(_handle, ref nativeStats);
        TidesDBException.ThrowIfError(result, "failed to get cache stats");

        return new CacheStats
        {
            Enabled = nativeStats.Enabled != 0,
            TotalEntries = nativeStats.TotalEntries,
            TotalBytes = nativeStats.TotalBytes,
            Hits = nativeStats.Hits,
            Misses = nativeStats.Misses,
            HitRate = nativeStats.HitRate,
            NumPartitions = nativeStats.NumPartitions
        };
    }

    /// <summary>
    /// Gets where writers have been made to wait since the database opened.
    /// </summary>
    /// <returns>Stall statistics, one entry per <see cref="StallReason"/>.</returns>
    public StallStats GetStallStats()
    {
        ThrowIfDisposed();
        var nativeStats = new NativeStallStats();
        var result = NativeMethods.tidesdb_get_stall_stats(_handle, ref nativeStats);
        TidesDBException.ThrowIfError(result, "failed to get stall stats");
        return new StallStats(nativeStats);
    }

    /// <summary>
    /// Gets what each class of file asked of the device since the database opened.
    /// </summary>
    /// <returns>I/O statistics, one entry per <see cref="IoClass"/>.</returns>
    public IoStats GetIoStats()
    {
        ThrowIfDisposed();
        var nativeStats = new NativeIoStats();
        var result = NativeMethods.tidesdb_get_io_stats(_handle, ref nativeStats);
        TidesDBException.ThrowIfError(result, "failed to get io stats");
        return new IoStats(nativeStats);
    }

    /// <summary>
    /// Gets what each encoding chain achieved on the key logs, one entry per chain the live
    /// SSTables were written with.
    /// </summary>
    /// <returns>The per chain statistics.</returns>
    public EncodingStats[] GetKlogEncodingStats() => GetEncodingStats(klog: true);

    /// <summary>
    /// Gets what each encoding chain achieved on the separated values in the value log.
    /// </summary>
    /// <returns>The per chain statistics.</returns>
    public EncodingStats[] GetVlogEncodingStats() => GetEncodingStats(klog: false);

    private unsafe EncodingStats[] GetEncodingStats(bool klog)
    {
        ThrowIfDisposed();
        var entries = new NativeEncodingStats[NativeConstants.MaxEncodingChains];
        int result;
        nuint count;
        fixed (NativeEncodingStats* p = entries)
        {
            result = klog
                ? NativeMethods.tidesdb_get_klog_encoding_stats(_handle, p, (nuint)entries.Length, out count)
                : NativeMethods.tidesdb_get_vlog_encoding_stats(_handle, p, (nuint)entries.Length, out count);
        }
        TidesDBException.ThrowIfError(result, "failed to get encoding stats");

        var n = (int)Math.Min(count, (nuint)entries.Length);
        var stats = new EncodingStats[n];
        for (int i = 0; i < n; i++)
        {
            stats[i] = EncodingStats.FromNative(entries[i]);
        }
        return stats;
    }

    internal nint HandleForUse
    {
        get
        {
            ThrowIfDisposed();
            return _handle;
        }
    }

    internal void ThrowIfClosed() => ThrowIfDisposed();

    // commit hook callbacks stay alive until the database closes, since a commit on another
    // thread may still be running one after it is replaced or cleared
    internal void KeepAlive(GCHandle handle)
    {
        lock (_hookLock)
        {
            _hookHandles.Add(handle);
        }
    }

    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
    }

    /// <summary>
    /// Flushes, stops the background workers and closes the database. Every transaction, iterator
    /// and snapshot derived from it must already be disposed. Closing reports no I/O error; call
    /// <see cref="SyncWal"/> or <see cref="Checkpoint"/> first when the data must be on the device.
    /// </summary>
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        if (_handle != nint.Zero)
        {
            NativeMethods.tidesdb_close(_handle);
            _handle = nint.Zero;
        }

        lock (_hookLock)
        {
            foreach (var handle in _hookHandles)
            {
                if (handle.IsAllocated) handle.Free();
            }
            _hookHandles.Clear();
        }
    }
}
