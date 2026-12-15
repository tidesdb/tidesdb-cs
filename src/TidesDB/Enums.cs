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
/// Compression algorithms, used as the stages of a column family's encoding pipeline. Every value
/// is always defined, but a backend is only usable when the native library was built with it; ask
/// <see cref="Library.IsCompressionAvailable"/> first.
/// </summary>
public enum CompressionAlgorithm
{
    None = 0,
    Snappy = 1,
    Lz4 = 2,
    Zstd = 3,
    Lz4Fast = 4
}

/// <summary>
/// Durability sync modes for the write-ahead log, which is shared by every column family.
/// </summary>
public enum SyncMode
{
    /// <summary>
    /// Nothing at commit. Fastest; a crash of the process or the machine may lose commits.
    /// </summary>
    None = 0,

    /// <summary>
    /// fsync every commit. Slowest; no commit is lost on a crash.
    /// </summary>
    Full = 1,

    /// <summary>
    /// fsync on a background interval; only a machine crash can lose the last interval.
    /// </summary>
    Interval = 2
}

/// <summary>
/// Logging levels. A level is the threshold a message must meet or exceed to be emitted, so a
/// higher level emits fewer lines.
/// </summary>
public enum LogLevel
{
    /// <summary>
    /// No logging.
    /// </summary>
    None = 0,

    /// <summary>
    /// Highly detailed messages for technical debugging, and everything above.
    /// </summary>
    Trace = 1,

    /// <summary>
    /// Engine status and operations, and everything above.
    /// </summary>
    Info = 2,

    /// <summary>
    /// Non-imminent errors that require awareness, and errors.
    /// </summary>
    Warn = 3,

    /// <summary>
    /// Failed operations only.
    /// </summary>
    Error = 4
}

/// <summary>
/// Transaction isolation levels, weakest to strongest.
/// </summary>
public enum IsolationLevel
{
    /// <summary>
    /// Every version is visible, including sequences still in progress.
    /// </summary>
    ReadUncommitted = 0,

    /// <summary>
    /// The newest committed version, with the ceiling re-read on every operation.
    /// </summary>
    ReadCommitted = 1,

    /// <summary>
    /// Frozen snapshot; a commit validates that every key read still holds the version read and
    /// that no key appeared inside a scanned range.
    /// </summary>
    RepeatableRead = 2,

    /// <summary>
    /// Frozen snapshot; a commit claims each key it writes on a first-committer-wins basis.
    /// </summary>
    Snapshot = 3,

    /// <summary>
    /// Both of the checks above.
    /// </summary>
    Serializable = 4
}

/// <summary>
/// Transaction lifecycle state, as reported by <see cref="Transaction.State"/>.
/// </summary>
public enum TxnState
{
    /// <summary>
    /// Buffering writes, not yet resolved.
    /// </summary>
    Active = 0,

    /// <summary>
    /// Durably prepared under an xid, awaiting commit or rollback.
    /// </summary>
    Prepared = 1,

    /// <summary>
    /// Committed and applied.
    /// </summary>
    Committed = 2,

    /// <summary>
    /// Rolled back, aborted or expired.
    /// </summary>
    Aborted = 3
}

/// <summary>
/// The places a writer's own thread can be made to wait inside a write, as reported by
/// <see cref="TidesDb.GetStallStats"/>.
/// </summary>
public enum StallReason
{
    /// <summary>
    /// Waiting on the write-ahead log, for staging space or, under a syncing mode, for the write.
    /// </summary>
    WalAppend = 0,

    /// <summary>
    /// Waiting to take the rotation lock while another committer rotated.
    /// </summary>
    RotateLock = 1,

    /// <summary>
    /// Performing a memtable rotation on everyone's behalf.
    /// </summary>
    RotateWork = 2,

    /// <summary>
    /// Held by write admission because the unflushed backlog was too deep.
    /// </summary>
    Admission = 3,

    /// <summary>
    /// Inside a manifest commit.
    /// </summary>
    ManifestCommit = 4
}

/// <summary>
/// The kinds of file the engine writes, as reported by <see cref="TidesDb.GetIoStats"/>.
/// </summary>
public enum IoClass
{
    /// <summary>
    /// Key logs, written by flush and compaction.
    /// </summary>
    Sstable = 0,

    /// <summary>
    /// The write-ahead log.
    /// </summary>
    Wal = 1,

    /// <summary>
    /// Value log segments.
    /// </summary>
    Vlog = 2
}

/// <summary>
/// TidesDB error codes, the TDB_ERR_* values of the native library.
/// </summary>
public enum ErrorCode
{
    Success = 0,
    Memory = -1,
    InvalidArgs = -2,
    NotFound = -3,
    Io = -4,
    Corruption = -5,
    Exists = -6,

    /// <summary>
    /// Another transaction committed a conflicting write first; retry the whole transaction.
    /// </summary>
    Conflict = -7,

    /// <summary>
    /// A value does not fit the space that has to hold it.
    /// </summary>
    TooLarge = -8,
    MemoryLimit = -9,

    /// <summary>
    /// Invalid database handle, or the database is closing.
    /// </summary>
    InvalidDb = -10,
    Unknown = -11,

    /// <summary>
    /// Transient contention. Nothing was written and the call should be retried; it never means
    /// absence or data loss. A commit or a prepare that reports it behind a backup has already
    /// aborted its transaction, so the whole transaction is retried.
    /// </summary>
    Locked = -12,

    /// <summary>
    /// Read-only database. Defined by the library but returned by no operation.
    /// </summary>
    Readonly = -13,

    /// <summary>
    /// The transaction outlived its timeout and was aborted.
    /// </summary>
    TxnExpired = -14,

    /// <summary>
    /// The device or filesystem is out of space; the operation succeeds once space is freed.
    /// </summary>
    NoSpace = -15,

    /// <summary>
    /// The transaction was aborted from another thread through <see cref="Transaction.RequestAbort"/>.
    /// </summary>
    TxnAborted = -16,

    /// <summary>
    /// The point in time asked for is no longer reconstructable.
    /// </summary>
    TooOld = -17,

    /// <summary>
    /// The open was made as root and refused; open as an unprivileged user.
    /// </summary>
    RootExecution = -18
}
