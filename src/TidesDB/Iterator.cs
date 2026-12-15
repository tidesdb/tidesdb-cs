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
/// Bidirectional cursor over a column family at its transaction's snapshot. Positioning calls
/// succeed when they run off either end of the column family and leave the iterator invalid, so
/// check <see cref="Valid"/> after each one. Any call may fail with <see cref="ErrorCode.Locked"/>,
/// which leaves the position unchanged and is retried. Disposing or resetting the transaction
/// detaches the iterator, after which <see cref="Valid"/> is false and the other calls fail with
/// <see cref="ErrorCode.InvalidArgs"/>.
/// </summary>
public sealed class Iterator : IDisposable
{
    private nint _handle;
    private bool _disposed;

    internal Iterator(nint handle)
    {
        _handle = handle;
    }

    /// <summary>
    /// Positions the iterator at the first key.
    /// </summary>
    public void SeekToFirst()
    {
        ThrowIfDisposed();
        CheckPosition(NativeMethods.tidesdb_iter_seek_to_first(_handle), "failed to seek to first");
    }

    /// <summary>
    /// Positions the iterator at the last key.
    /// </summary>
    public void SeekToLast()
    {
        ThrowIfDisposed();
        CheckPosition(NativeMethods.tidesdb_iter_seek_to_last(_handle), "failed to seek to last");
    }

    /// <summary>
    /// Positions the iterator at the first key &gt;= target key.
    /// </summary>
    public void Seek(ReadOnlySpan<byte> key)
    {
        ThrowIfDisposed();
        int result;
        unsafe
        {
            fixed (byte* keyPtr = key)
            {
                result = NativeMethods.tidesdb_iter_seek(_handle, keyPtr, (nuint)key.Length);
            }
        }
        CheckPosition(result, "failed to seek");
    }

    /// <summary>
    /// Positions the iterator at the last key &lt;= target key.
    /// </summary>
    public void SeekForPrev(ReadOnlySpan<byte> key)
    {
        ThrowIfDisposed();
        int result;
        unsafe
        {
            fixed (byte* keyPtr = key)
            {
                result = NativeMethods.tidesdb_iter_seek_for_prev(_handle, keyPtr, (nuint)key.Length);
            }
        }
        CheckPosition(result, "failed to seek for prev");
    }

    /// <summary>
    /// Returns true if the iterator is positioned at a valid entry.
    /// </summary>
    public bool Valid()
    {
        ThrowIfDisposed();
        return NativeMethods.tidesdb_iter_valid(_handle) != 0;
    }

    /// <summary>
    /// Moves the iterator to the next entry.
    /// </summary>
    public void Next()
    {
        ThrowIfDisposed();
        CheckPosition(NativeMethods.tidesdb_iter_next(_handle), "failed to move to next");
    }

    /// <summary>
    /// Moves the iterator to the previous entry.
    /// </summary>
    public void Prev()
    {
        ThrowIfDisposed();
        CheckPosition(NativeMethods.tidesdb_iter_prev(_handle), "failed to move to prev");
    }

    /// <summary>
    /// Gets the current key. Fails with <see cref="ErrorCode.NotFound"/> when not positioned.
    /// </summary>
    public byte[] Key()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_iter_key(_handle, out var keyPtr, out var keySize);
        TidesDBException.ThrowIfError(result, "failed to get key");
        return NativeBuffer.Take(keyPtr, keySize);
    }

    /// <summary>
    /// Gets both the current key and value in a single call.
    /// More efficient than calling Key() and Value() separately.
    /// </summary>
    public (byte[] Key, byte[] Value) KeyValue()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_iter_key_value(
            _handle, out var keyPtr, out var keySize, out var valuePtr, out var valueSize);
        TidesDBException.ThrowIfError(result, "failed to get key-value pair");
        return (NativeBuffer.Take(keyPtr, keySize), NativeBuffer.Take(valuePtr, valueSize));
    }

    /// <summary>
    /// Gets the current value. Fails with <see cref="ErrorCode.NotFound"/> when not positioned.
    /// </summary>
    public byte[] Value()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_iter_value(_handle, out var valuePtr, out var valueSize);
        TidesDBException.ThrowIfError(result, "failed to get value");
        return NativeBuffer.Take(valuePtr, valueSize);
    }

    /// <summary>
    /// Gets the current entry's expiry without another lookup.
    /// </summary>
    /// <returns>The absolute expiry as a Unix timestamp in seconds, or -1 if the entry never
    /// expires.</returns>
    public long Ttl()
    {
        ThrowIfDisposed();
        var result = NativeMethods.tidesdb_iter_ttl(_handle, out var ttl);
        TidesDBException.ThrowIfError(result, "failed to get ttl");
        return ttl;
    }

    // a positioning call that finds no entry reports NOT_FOUND, which is an invalid iterator
    // rather than an error
    private static void CheckPosition(int result, string context)
    {
        if (result != 0 && result != (int)ErrorCode.NotFound)
        {
            TidesDBException.ThrowIfError(result, context);
        }
    }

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
            NativeMethods.tidesdb_iter_free(_handle);
            _handle = nint.Zero;
        }
    }
}
