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
/// Represents a TidesDB transaction. All reads and writes go through a transaction; writes are
/// buffered until <see cref="Commit"/>, and disposing an uncommitted transaction rolls it back. A
/// transaction may be used by one thread at a time; <see cref="RequestAbort"/> is the one call that
/// may be made from another thread.
/// </summary>
public sealed class Transaction : IDisposable
{
    private nint _handle;
    private bool _disposed;

    internal Transaction(nint handle)
    {
        _handle = handle;
    }

    /// <summary>
    /// Puts a key-value pair into the transaction.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <param name="key">The key; must not be empty.</param>
    /// <param name="value">The value. May be empty, which stores the key present with no value,
    /// a state distinct from an absent key.</param>
    /// <param name="ttl">How long the entry lives, in seconds from now. Zero or negative never
    /// expires. The engine converts it to an absolute deadline when the write is buffered.</param>
    public void Put(ColumnFamily cf, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, long ttl = 0)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cf);
        int result;
        unsafe
        {
            byte empty = 0;
            fixed (byte* keyPtr = key)
            fixed (byte* valuePtr = value)
            {
                // an empty value still needs a non-null pointer, which the engine reads as present
                result = NativeMethods.tidesdb_txn_put(
                    _handle, cf.Handle,
                    keyPtr, (nuint)key.Length,
                    value.IsEmpty ? &empty : valuePtr, (nuint)value.Length,
                    ttl);
            }
        }
        TidesDBException.ThrowIfError(result, "failed to put key-value pair");
    }

    /// <summary>
    /// Puts a key-value pair that expires after <paramref name="ttl"/>, rounded up to whole seconds.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <param name="key">The key; must not be empty.</param>
    /// <param name="value">The value.</param>
    /// <param name="ttl">How long the entry lives; must be positive.</param>
    public void Put(ColumnFamily cf, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, TimeSpan ttl)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(ttl, TimeSpan.Zero);
        Put(cf, key, value, WholeSeconds(ttl));
    }

    /// <summary>
    /// Gets a value at the transaction's snapshot, recording the read for conflict detection at
    /// <see cref="IsolationLevel.RepeatableRead"/> and <see cref="IsolationLevel.Serializable"/>.
    /// A transaction reads its own uncommitted writes.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <param name="key">The key.</param>
    /// <returns>The value, or null if the key is absent, deleted or expired.</returns>
    public byte[]? Get(ColumnFamily cf, ReadOnlySpan<byte> key) => GetCore(cf, key, track: true);

    /// <summary>
    /// Gets a value at the transaction's snapshot without recording the read, for existence probes
    /// such as uniqueness checks that should not cause a conflict.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <param name="key">The key.</param>
    /// <returns>The value, or null if the key is absent, deleted or expired.</returns>
    public byte[]? GetNoTrack(ColumnFamily cf, ReadOnlySpan<byte> key) => GetCore(cf, key, track: false);

    private byte[]? GetCore(ColumnFamily cf, ReadOnlySpan<byte> key, bool track)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cf);
        int result;
        nint valuePtr;
        nuint valueSize;

        unsafe
        {
            fixed (byte* keyPtr = key)
            {
                result = track
                    ? NativeMethods.tidesdb_txn_get(_handle, cf.Handle, keyPtr, (nuint)key.Length, out valuePtr, out valueSize)
                    : NativeMethods.tidesdb_txn_get_notrack(_handle, cf.Handle, keyPtr, (nuint)key.Length, out valuePtr, out valueSize);
            }
        }

        if (result == (int)ErrorCode.NotFound)
        {
            return null;
        }

        TidesDBException.ThrowIfError(result, "failed to get value");
        return NativeBuffer.Take(valuePtr, valueSize);
    }

    /// <summary>
    /// Checks whether a key exists at the transaction's snapshot, without recording the read.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <param name="key">The key.</param>
    /// <returns>True if the key is present.</returns>
    public bool Contains(ColumnFamily cf, ReadOnlySpan<byte> key)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cf);
        int result;
        unsafe
        {
            fixed (byte* keyPtr = key)
            {
                result = NativeMethods.tidesdb_txn_contains(_handle, cf.Handle, keyPtr, (nuint)key.Length);
            }
        }

        if (result == (int)ErrorCode.NotFound)
        {
            return false;
        }

        TidesDBException.ThrowIfError(result, "failed to check key");
        return true;
    }

    /// <summary>
    /// Reads the visible key's expiry, including this transaction's pending writes, recording the
    /// read like <see cref="Get"/>.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <param name="key">The key; must not be empty.</param>
    /// <returns>The absolute expiry as a Unix timestamp in seconds, -1 if the key never expires,
    /// or null if the key is absent, deleted or expired.</returns>
    public long? GetTtl(ColumnFamily cf, ReadOnlySpan<byte> key)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cf);
        int result;
        long ttl;
        unsafe
        {
            fixed (byte* keyPtr = key)
            {
                result = NativeMethods.tidesdb_txn_get_ttl(_handle, cf.Handle, keyPtr, (nuint)key.Length, out ttl);
            }
        }

        if (result == (int)ErrorCode.NotFound)
        {
            return null;
        }

        TidesDBException.ThrowIfError(result, "failed to get ttl");
        return ttl;
    }

    /// <summary>
    /// Reads the newest committed version of a key instead of the snapshot's, for a caller that
    /// holds its own lock on the key. The transaction's own write is returned as in
    /// <see cref="Get"/>. Below <see cref="IsolationLevel.Snapshot"/> this is <see cref="Get"/>
    /// with a sequence of 0.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <param name="key">The key; must not be empty.</param>
    /// <returns>The newest committed value, or null when the key is absent, and the sequence to
    /// pass to <see cref="SetWriteBase"/>, which is set in both cases.</returns>
    public (byte[]? Value, ulong Seq) GetLatest(ColumnFamily cf, ReadOnlySpan<byte> key)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cf);
        int result;
        nint valuePtr;
        nuint valueSize;
        ulong seq;
        unsafe
        {
            fixed (byte* keyPtr = key)
            {
                result = NativeMethods.tidesdb_txn_get_latest(
                    _handle, cf.Handle, keyPtr, (nuint)key.Length,
                    out valuePtr, out valueSize, out seq);
            }
        }

        if (result == (int)ErrorCode.NotFound)
        {
            return (null, seq);
        }

        TidesDBException.ThrowIfError(result, "failed to get latest value");
        return (NativeBuffer.Take(valuePtr, valueSize), seq);
    }

    /// <summary>
    /// After writing a key from a <see cref="GetLatest"/> read, checks the write at commit against
    /// versions committed after <paramref name="baseSeq"/> instead of after the snapshot. Also valid
    /// for a key every writer commits together with such a key, such as a row's index entries. The
    /// lowest base for a key is kept, it is capped at the first <see cref="GetLatest"/> of the key,
    /// and a rollback to a savepoint drops the bases noted after it. Below
    /// <see cref="IsolationLevel.Snapshot"/> this does nothing. A base above what has committed is
    /// refused with <see cref="ErrorCode.InvalidArgs"/>; <see cref="ErrorCode.Memory"/> aborts the
    /// transaction.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <param name="key">The key; must not be empty.</param>
    /// <param name="baseSeq">The sequence returned by <see cref="GetLatest"/>.</param>
    public void SetWriteBase(ColumnFamily cf, ReadOnlySpan<byte> key, ulong baseSeq)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cf);
        int result;
        unsafe
        {
            fixed (byte* keyPtr = key)
            {
                result = NativeMethods.tidesdb_txn_set_write_base(_handle, cf.Handle, keyPtr, (nuint)key.Length, baseSeq);
            }
        }
        TidesDBException.ThrowIfError(result, "failed to set write base");
    }

    /// <summary>
    /// The sequence ceiling this transaction's reads filter at: <see cref="ulong.MaxValue"/> for
    /// <see cref="IsolationLevel.ReadUncommitted"/>, the current sequence for
    /// <see cref="IsolationLevel.ReadCommitted"/>, and the sequence frozen at begin for
    /// <see cref="IsolationLevel.RepeatableRead"/> and stronger. Pass it to
    /// <see cref="TidesDb.BeginTransactionAtSeq"/> to read at the same point later.
    /// </summary>
    public ulong ReadSnapshot
    {
        get
        {
            ThrowIfDisposed();
            return NativeMethods.tidesdb_txn_read_snapshot(_handle);
        }
    }

    /// <summary>
    /// The transaction's lifecycle state. An expired transaction reports
    /// <see cref="TxnState.Active"/> until its next operation notices the deadline.
    /// </summary>
    public TxnState State
    {
        get
        {
            ThrowIfDisposed();
            var result = NativeMethods.tidesdb_txn_state(_handle, out var state);
            TidesDBException.ThrowIfError(result, "failed to get transaction state");
            return (TxnState)state;
        }
    }

    /// <summary>
    /// Deletes a key-value pair from the transaction.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <param name="key">The key.</param>
    public void Delete(ColumnFamily cf, ReadOnlySpan<byte> key)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cf);
        int result;
        unsafe
        {
            fixed (byte* keyPtr = key)
            {
                result = NativeMethods.tidesdb_txn_delete(
                    _handle, cf.Handle,
                    keyPtr, (nuint)key.Length);
            }
        }
        TidesDBException.ThrowIfError(result, "failed to delete key");
    }

    /// <summary>
    /// Writes a single-delete tombstone for a key. Read semantics match <see cref="Delete"/>,
    /// but the caller promises the key was put at most once since its previous single-delete
    /// (or since it was created), so compaction can drop the put and the tombstone together.
    /// The engine does not verify the promise, and breaking it can leave older puts visible.
    /// When in doubt, use Delete.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <param name="key">The key.</param>
    public void SingleDelete(ColumnFamily cf, ReadOnlySpan<byte> key)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cf);
        int result;
        unsafe
        {
            fixed (byte* keyPtr = key)
            {
                result = NativeMethods.tidesdb_txn_single_delete(
                    _handle, cf.Handle,
                    keyPtr, (nuint)key.Length);
            }
        }
        TidesDBException.ThrowIfError(result, "failed to single-delete key");
    }

    /// <summary>
    /// Deletes every key in [lo, hi) with one entry, however many keys it covers. It covers keys
    /// written before it, not only the keys present now, and a newer write inside the range
    /// survives it. Each bound is at most 256 bytes. At <see cref="IsolationLevel.Snapshot"/> and
    /// above the commit conflicts when a key in the range was written after the snapshot.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <param name="lo">Inclusive lower bound; must not be empty.</param>
    /// <param name="hi">Exclusive upper bound, or empty to run to the end of the column family.</param>
    public void DeleteRange(ColumnFamily cf, ReadOnlySpan<byte> lo, ReadOnlySpan<byte> hi)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cf);
        int result;
        unsafe
        {
            fixed (byte* loPtr = lo)
            fixed (byte* hiPtr = hi)
            {
                result = NativeMethods.tidesdb_txn_delete_range(
                    _handle, cf.Handle,
                    loPtr, (nuint)lo.Length,
                    hi.IsEmpty ? null : hiPtr, (nuint)hi.Length);
            }
        }
        TidesDBException.ThrowIfError(result, "failed to delete range");
    }

    /// <summary>
    /// Deletes every key that begins with <paramref name="prefix"/> with one entry, the one bound
    /// form of <see cref="DeleteRange"/>.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <param name="prefix">The prefix; must not be empty and at most 256 bytes.</param>
    public void DeletePrefix(ColumnFamily cf, ReadOnlySpan<byte> prefix)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cf);
        int result;
        unsafe
        {
            fixed (byte* prefixPtr = prefix)
            {
                result = NativeMethods.tidesdb_txn_delete_prefix(_handle, cf.Handle, prefixPtr, (nuint)prefix.Length);
            }
        }
        TidesDBException.ThrowIfError(result, "failed to delete prefix");
    }

    /// <summary>
    /// Commits the transaction. <see cref="ErrorCode.Conflict"/> means another transaction
    /// committed a conflicting write first, and <see cref="ErrorCode.Locked"/> means a backup held
    /// commits past its wait bound; both have aborted the transaction, so the whole transaction is
    /// what is retried.
    /// </summary>
    public void Commit()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_txn_commit(_handle);
        TidesDBException.ThrowIfError(result, "failed to commit transaction");
    }

    /// <summary>
    /// Rolls back the transaction, discarding its buffered writes.
    /// </summary>
    public void Rollback()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_txn_rollback(_handle);
        TidesDBException.ThrowIfError(result, "failed to rollback transaction");
    }

    /// <summary>
    /// Bounds how long this transaction may stay active, overriding
    /// <see cref="Config.TxnTimeoutSeconds"/>. The deadline is measured from this call, so calling
    /// it again extends it. The transaction is not aborted in the background; its next operation
    /// notices the deadline and fails with <see cref="ErrorCode.TxnExpired"/>.
    /// </summary>
    /// <param name="seconds">Seconds from now, or &lt;= 0 to clear any timeout.</param>
    public void SetTimeout(long seconds)
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_txn_set_timeout(_handle, seconds);
        TidesDBException.ThrowIfError(result, "failed to set transaction timeout");
    }

    /// <summary>
    /// Bounds how long this transaction may stay active, rounded up to whole seconds. A zero or
    /// negative span clears any timeout.
    /// </summary>
    /// <param name="timeout">The time from now at which the transaction expires.</param>
    public void SetTimeout(TimeSpan timeout)
    {
        SetTimeout(timeout <= TimeSpan.Zero ? 0 : WholeSeconds(timeout));
    }

    /// <summary>
    /// Aborts this transaction from another thread. It only sets a flag; the owning thread's next
    /// operation on the transaction, its commit included, aborts it and fails with
    /// <see cref="ErrorCode.TxnAborted"/>. A prepared transaction is not affected, and aborting a
    /// resolved transaction does nothing. The caller must not dispose the transaction concurrently.
    /// </summary>
    public void RequestAbort()
    {
        var handle = _handle;
        if (_disposed || handle == nint.Zero) return;
        NativeMethods.tidesdb_txn_request_abort(handle);
    }

    /// <summary>
    /// Two-phase commit phase one. Runs the same conflict checks as <see cref="Commit"/> and durably
    /// logs the write batch under <paramref name="xid"/>, leaving the writes invisible until
    /// <see cref="CommitPrepared"/> or <see cref="RollbackPrepared"/>. A prepare that fails with
    /// <see cref="ErrorCode.Locked"/> behind a backup has aborted the transaction, as a conflict does.
    /// </summary>
    /// <param name="xid">The transaction id to record; must not be empty.</param>
    public void Prepare(ReadOnlySpan<byte> xid)
    {
        ThrowIfDisposed();
        int result;
        unsafe
        {
            fixed (byte* xidPtr = xid)
            {
                result = NativeMethods.tidesdb_txn_prepare(_handle, xidPtr, (nuint)xid.Length);
            }
        }
        TidesDBException.ThrowIfError(result, "failed to prepare transaction");
    }

    /// <summary>
    /// Two-phase commit phase two: commits a prepared transaction and makes its writes visible. A
    /// transient I/O failure, or <see cref="ErrorCode.Locked"/> behind a backup, leaves the
    /// transaction prepared so the call can be retried.
    /// </summary>
    public void CommitPrepared()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_txn_commit_prepared(_handle);
        TidesDBException.ThrowIfError(result, "failed to commit prepared transaction");
    }

    /// <summary>
    /// Two-phase commit phase two: rolls back a prepared transaction and releases what it held.
    /// </summary>
    public void RollbackPrepared()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_txn_rollback_prepared(_handle);
        TidesDBException.ThrowIfError(result, "failed to rollback prepared transaction");
    }

    /// <summary>
    /// Creates a savepoint within the transaction.
    /// </summary>
    /// <param name="name">The savepoint name.</param>
    public void Savepoint(string name)
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_txn_savepoint(_handle, name);
        TidesDBException.ThrowIfError(result, "failed to create savepoint");
    }

    /// <summary>
    /// Rolls back the writes buffered since a savepoint. The savepoint itself is kept, and any
    /// created after it are discarded.
    /// </summary>
    /// <param name="name">The savepoint name.</param>
    public void RollbackToSavepoint(string name)
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_txn_rollback_to_savepoint(_handle, name);
        TidesDBException.ThrowIfError(result, "failed to rollback to savepoint");
    }

    /// <summary>
    /// Releases a savepoint without rolling back.
    /// </summary>
    /// <param name="name">The savepoint name.</param>
    public void ReleaseSavepoint(string name)
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_txn_release_savepoint(_handle, name);
        TidesDBException.ThrowIfError(result, "failed to release savepoint");
    }

    /// <summary>
    /// Discards the transaction's state, committed or not, and begins it again at a new isolation
    /// level and a fresh snapshot. Iterators still open under it are detached.
    /// </summary>
    /// <param name="isolation">The new isolation level for the reset transaction.</param>
    public void Reset(IsolationLevel isolation)
    {
        ThrowIfDisposed();
        TidesDBException.ThrowIfInvalidIsolation(isolation, "failed to reset transaction");
        var result = NativeMethods.tidesdb_txn_reset(_handle, (int)isolation);
        TidesDBException.ThrowIfError(result, "failed to reset transaction");
    }

    /// <summary>
    /// Creates an iterator over a column family at the transaction's snapshot. At
    /// <see cref="IsolationLevel.RepeatableRead"/> and <see cref="IsolationLevel.Serializable"/> the
    /// scanned range is recorded for conflict detection when the iterator is disposed, so dispose
    /// it before committing.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <returns>A new iterator.</returns>
    public Iterator NewIterator(ColumnFamily cf)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cf);
        var result = NativeMethods.tidesdb_iter_new(_handle, cf.Handle, out var iterHandle);
        TidesDBException.ThrowIfError(result, "failed to create iterator");
        return new Iterator(iterHandle);
    }

    /// <summary>
    /// Creates an iterator that opens only the SSTables overlapping [lower, upper], which is much
    /// cheaper than <see cref="NewIterator"/> for a narrow scan of a large column family. The range
    /// is a promise, not a fence: results are defined only inside it, and seeking or stepping
    /// outside it may report a key that exists as absent. Seek inside the range and stop at the
    /// bound yourself.
    /// </summary>
    /// <param name="cf">The column family.</param>
    /// <param name="lower">Inclusive range start.</param>
    /// <param name="upper">Range end, inclusive for choosing SSTables, so an exclusive end may be
    /// passed unchanged.</param>
    /// <returns>A new iterator.</returns>
    public Iterator NewRangeIterator(ColumnFamily cf, ReadOnlySpan<byte> lower, ReadOnlySpan<byte> upper)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(cf);
        int result;
        nint iterHandle;
        unsafe
        {
            fixed (byte* lowerPtr = lower)
            fixed (byte* upperPtr = upper)
            {
                result = NativeMethods.tidesdb_iter_new_range(
                    _handle, cf.Handle,
                    lowerPtr, (nuint)lower.Length,
                    upperPtr, (nuint)upper.Length,
                    out iterHandle);
            }
        }
        TidesDBException.ThrowIfError(result, "failed to create range iterator");
        return new Iterator(iterHandle);
    }

    private static long WholeSeconds(TimeSpan span) => (long)Math.Ceiling(span.TotalSeconds);

    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
    }

    /// <summary>
    /// Frees the transaction, rolling it back if still open and detaching iterators still open
    /// under it. A prepared transaction disposed without being resolved stays in doubt on disk and
    /// is listed by <see cref="TidesDb.RecoverPrepared"/> after the next open.
    /// </summary>
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        if (_handle != nint.Zero)
        {
            NativeMethods.tidesdb_txn_free(_handle);
            _handle = nint.Zero;
        }
    }
}
