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

namespace TidesDB;

/// <summary>
/// Represents a single operation in a committed transaction batch.
/// Passed to the commit hook callback.
/// </summary>
public sealed class CommitOp
{
    /// <summary>
    /// The key, or the inclusive lower bound of a range or prefix delete.
    /// </summary>
    public byte[] Key { get; init; } = [];

    /// <summary>
    /// The value. Null for every kind of delete.
    /// </summary>
    public byte[]? Value { get; init; }

    /// <summary>
    /// The exclusive upper bound of a range or prefix delete, so every key in
    /// [<see cref="Key"/>, RangeEnd) was deleted. Null for every other operation, and for a range
    /// delete with no upper bound, which arrives like a point delete of its lower bound.
    /// </summary>
    public byte[]? RangeEnd { get; init; }

    /// <summary>
    /// The absolute expiry as a Unix timestamp in seconds, as the engine stored it rather than the
    /// lifetime passed to <see cref="Transaction.Put(ColumnFamily, ReadOnlySpan{byte}, ReadOnlySpan{byte}, long)"/>,
    /// or -1 when the entry never expires.
    /// </summary>
    public long Ttl { get; init; }

    /// <summary>
    /// True for a delete of any kind (point, single, range or prefix), false for a put.
    /// </summary>
    public bool IsDelete { get; init; }
}

/// <summary>
/// Callback invoked synchronously on the committing thread after a transaction commits to a column
/// family, with the full batch of operations for that column family. Commits on different threads
/// may run the hook concurrently, so calls can arrive out of <paramref name="commitSeq"/> order.
/// An exception thrown by the callback is reported to the engine as a failure, which it logs; the
/// commit is not undone.
/// </summary>
/// <param name="ops">Array of committed operations.</param>
/// <param name="commitSeq">Monotonic commit sequence number.</param>
public delegate void CommitHookHandler(CommitOp[] ops, ulong commitSeq);
