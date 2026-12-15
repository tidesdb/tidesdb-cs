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
/// A named point in time that transactions can read at, created with
/// <see cref="TidesDb.CreateSnapshot"/>. While it lives it holds the reclamation floor at its
/// sequence, which keeps the versions it resolves to from being compacted away at the same cost as
/// a long-running transaction, so dispose it as soon as the point in time is no longer wanted.
/// Every transaction begun at it must be disposed first. Many threads may begin transactions at
/// one snapshot.
/// </summary>
public sealed class Snapshot : IDisposable
{
    private nint _handle;
    private bool _disposed;

    internal Snapshot(nint handle)
    {
        _handle = handle;
    }

    internal nint Handle
    {
        get
        {
            ThrowIfDisposed();
            return _handle;
        }
    }

    /// <summary>
    /// The sequence the snapshot reads at.
    /// </summary>
    public ulong Seq => NativeMethods.tidesdb_snapshot_seq(Handle);

    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        if (_handle != nint.Zero)
        {
            NativeMethods.tidesdb_snapshot_release(_handle);
            _handle = nint.Zero;
        }
    }
}

/// <summary>
/// A transaction that was durably prepared before the last shutdown and never resolved, as listed
/// by <see cref="TidesDb.RecoverPrepared"/>.
/// </summary>
public sealed class PreparedTransaction
{
    internal PreparedTransaction(byte[] xid, Transaction transaction)
    {
        Xid = xid;
        Transaction = transaction;
    }

    /// <summary>
    /// The transaction id the coordinator prepared it under.
    /// </summary>
    public byte[] Xid { get; }

    /// <summary>
    /// The transaction, in the <see cref="TxnState.Prepared"/> state. Resolve it with
    /// <see cref="TidesDB.Transaction.CommitPrepared"/> or <see cref="TidesDB.Transaction.RollbackPrepared"/>
    /// and dispose it like any other transaction.
    /// </summary>
    public Transaction Transaction { get; }
}
