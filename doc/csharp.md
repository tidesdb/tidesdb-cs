---
title: TidesDB C# API Reference
description: C# API reference for TidesDB
---

<div class="no-print">

If you want to download the source of this document, you can find it [here](https://github.com/tidesdb/tidesdb-cs/blob/master/doc/csharp.md).

<hr/>

</div>

## Getting Started

The `TidesDB` NuGet package provides C# bindings for TidesDB, an embeddable key-value storage engine based on a log-structured merge-tree. This release (package 0.7.1) binds **TidesDB 10.3.0**. It is a P/Invoke wrapper over the native `libtidesdb` shared library, which is installed separately.

### Versioning

| Package | TidesDB |
|---------|---------|
| 0.6.x | 9.x |
| 0.7.x | 10.x, at least 10.3.0 |

`Library.TidesDbVersion` is the release the binding was written against:

```csharp
Console.WriteLine(TidesDB.Library.TidesDbVersion); // "10.3.0"
```

The package does not ship the native library, so make sure the `libtidesdb` your process loads is TidesDB 10.3.0 or a later 10.x release. A 9.x library, or a 10.x release before 10.3.0, is missing functions the binding calls and fails with `EntryPointNotFoundException` the first time one of them is used.

### Prerequisites

- .NET 8 SDK or newer (the package targets `net8.0`)
- The TidesDB 10.3.0 shared library (`libtidesdb.so`, `libtidesdb.dylib` or `libtidesdb.dll`)
- A 64-bit process

### Installing from NuGet

```bash
dotnet add package TidesDB
```

### Building the Native Library

TidesDB needs a C compiler and CMake. Compression backends are optional; install the ones you want:

- Debian/Ubuntu · `sudo apt install build-essential cmake pkg-config libzstd-dev liblz4-dev libsnappy-dev`
- macOS · `brew install cmake zstd lz4 snappy`
- Windows (MSYS2 MINGW64) · `pacman -S mingw-w64-x86_64-gcc mingw-w64-x86_64-cmake mingw-w64-x86_64-pkgconf mingw-w64-x86_64-zstd mingw-w64-x86_64-lz4 mingw-w64-x86_64-snappy`

```bash
git clone --depth 1 --branch v10.3.0 https://github.com/tidesdb/tidesdb.git
cd tidesdb
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DTIDESDB_BUILD_TESTS=OFF -DBUILD_SHARED_LIBS=ON
cmake --build build --config Release
sudo cmake --install build
sudo ldconfig   # Linux
```

Each codec can be left out with `-DTIDESDB_WITH_SNAPPY=OFF`, `-DTIDESDB_WITH_LZ4=OFF` or `-DTIDESDB_WITH_ZSTD=OFF`; `Library.IsCompressionAvailable` reports at runtime what the loaded library supports (see [Compression](#compression)).

### How the Library Is Found

The binding asks the operating system for `libtidesdb` first, so `LD_LIBRARY_PATH` on Linux, `DYLD_LIBRARY_PATH` on macOS and `PATH` on Windows are honoured. If that fails it looks in the application directory and the current directory, and then in the usual system locations (`/usr/lib`, `/usr/local/lib`, Homebrew, MSYS2). Set `TIDESDB_DEBUG=1` to log every path it tries.

When several TidesDB versions are installed, point the loader at the one you want:

```bash
LD_LIBRARY_PATH=/opt/tidesdb-10.3.0/lib dotnet run
```

## Migrating from 0.6.x

Version 0.7.0 targets TidesDB 10.x and is a breaking change throughout. The on-disk format is new as well: **a 9.x database is not readable by 10.x**, and there is no migration tool. To keep your data, read it out with a program built against package 0.6.x and TidesDB 9, and write it into a new database with a program built against 0.7.0 and TidesDB 10. Both native libraries export the same `tidesdb_*` symbols, so use two processes. Commit in batches for large data sets. Package 0.6.x cannot read a key's expiry back, so keys written with a TTL come across as permanent unless your application knows their lifetimes.

### Removed

| Removed | Why / what to use instead |
|---|---|
| `ObjectStoreConfig`, `ObjectStoreConnectorType`, `Config.ObjectStoreConfig` | Object store mode and the S3 connector are not part of TidesDB 10. |
| `TidesDb.PromoteToPrimary()` | Removed with replica mode. |
| `TidesDb.RegisterComparator()`, `RegisterBuiltInComparator()`, `GetComparator()`, `ComparatorFunction`, `BuiltInComparator`, `ColumnFamilyConfig.ComparatorName` | Keys are always ordered byte-wise; encode keys to be memcomparable instead (big-endian integers, sign-flipped signed integers, inverted bytes for descending order). |
| `ColumnFamilyConfig.LoadFromIni()`, `SaveToIni()` | INI configuration files are gone; configure in code. |
| `Library.Initialize()`, `Library.Shutdown()` | The library needs no process-wide initialization. |
| `TidesDb.Purge()`, `ColumnFamily.Purge()` | Use `TidesDb.FlushMemtable()` and `ColumnFamily.Compact()`. |
| `TidesDb.CancelBackgroundWork()` | Removed; `Dispose()` handles shutdown. |
| `TidesDb.DeleteColumnFamily(ColumnFamily)` | Use `DropColumnFamily(string)`. |
| `ColumnFamily.RangeCost()` | Replaced by `GetRangeStats()`, which reports real figures rather than an opaque score. |
| `Stats` | Replaced by `CfStats`. `MemtableSize`, `HitRate`, `UseBtree` and `FlushCount` are gone. |
| `Config.MaxMemoryUsage`, `UnifiedMemtable`, `MaxConcurrentFlushes`, `FinishCompactionsOnClose` | No longer configurable; the memtable is always shared. |
| `ColumnFamilyConfig.EnableBlockIndexes`, `IndexSampleRatio`, `BlockIndexPrefixLen`, `MinDiskSpace`, `UseBtree`, `ObjectLazyCompaction`, `ObjectPrefetchCompaction` | The key log is always a btree and these settings no longer exist. |
| `ErrorCode.Busy`, `ErrorCode.Precondition` | Their values now mean `TxnExpired` (-14) and `NoSpace` (-15). |
| `DbStats` memory, unified memtable, object store, replica and epoch fields | Not reported by TidesDB 10; see [Database Statistics](#database-statistics) for what is. |

### Moved

The memtable and the write-ahead log are database level now, so the operations and settings for them moved from the column family to the database:

| 0.6.x | 0.7.0 |
|---|---|
| `cf.FlushMemtable()` | `db.FlushMemtable()` |
| `cf.IsFlushing()` | `db.IsFlushing()` |
| `cf.SyncWal()` | `db.SyncWal()` |
| `cf.RangeCost(a, b)` | `cf.GetRangeStats(a, b)` |
| `cf.GetStats()` returning `Stats` | `cf.GetStats()` returning `CfStats` |
| `db.Checkpoint(dir)` | `db.Checkpoint()`, a durability barrier in the live database rather than a copy; use `db.Backup(dir)` for a copy |
| `ColumnFamilyConfig.WriteBufferSize` | `Config.MemtableWriteBufferSize` |
| `ColumnFamilyConfig.SyncMode`, `SyncIntervalUs` | `Config.MemtableSyncMode`, `MemtableSyncIntervalUs` |
| `ColumnFamilyConfig.SkipListMaxLevel`, `SkipListProbability` | `Config.MemtableSkipListMaxLevel`, `MemtableSkipListProbability` |
| `ColumnFamilyConfig.L0QueueStallThreshold` | `Config.MemtableL0QueueStallThreshold` |
| `ColumnFamilyConfig.KlogValueThreshold` | `Config.ValueSeparationThreshold` |
| `Config.UnifiedMemtable*` | `Config.Memtable*` |

### Changed

- **TTL is now relative.** `txn.Put(cf, key, value, ttl)` takes seconds from now, and zero or negative never expires; the default is 0. It was an absolute Unix timestamp with `-1` for no expiry. A `TimeSpan` overload is added. `CommitOp.Ttl` remains an absolute timestamp, `-1` when the entry never expires.
- **`LogLevel` values changed** to `None` (0), `Trace` (1), `Info` (2), `Warn` (3) and `Error` (4). `Debug` and `Fatal` are gone.
- **Compression is an encoding pipeline.** `ColumnFamilyConfig.EncodingPipeline` lists up to eight stages; `ColumnFamilyConfig.CompressionAlgorithm` is kept as shorthand for a one stage pipeline. The default pipeline is empty, which stores data verbatim.
- **Defaults come from the library.** Every `Config` and `ColumnFamilyConfig` property now starts at the native default, so `new ColumnFamilyConfig()` and `ColumnFamilyConfig.Default` are the same.
- **Iterator positioning no longer throws at the end of a range.** `Seek`, `SeekForPrev`, `SeekToFirst` and `SeekToLast` leave the iterator invalid instead, matching `Next` and `Prev`. Check `Valid()`.
- **Iterator `Key()`, `Value()` and `KeyValue()` free the native buffers** they copy from, which 0.6.x leaked.
- **`ColumnFamily` carries its `Name`** and belongs to the database it came from; the maintenance calls on it (`Compact`, `CompactRange`, `UpdateRuntimeConfig`, `SetCommitHook`) use that database.
- **Commit hooks see range and prefix deletes**, with the exclusive upper bound in the new `CommitOp.RangeEnd`. A replaced or cleared hook stays alive until the database is disposed.
- **`ErrorCode.Locked` is transient contention.** It is retried, never treated as absence or as a failure. A commit or a prepare that reports it behind a backup has already aborted its transaction, so the whole transaction is retried, while `CommitPrepared` leaves the transaction prepared. `TidesDBException.IsRetryable` tells you.
- **New error codes** `TxnExpired` (-14), `NoSpace` (-15), `TxnAborted` (-16), `TooOld` (-17) and `RootExecution` (-18). TidesDB 10 refuses to open a database as root on POSIX systems.

### Added

Snapshots and point-in-time reads (`CreateSnapshot`, `BeginTransactionAtSnapshot`, `BeginTransactionAtSeq`, `OldestReadableSeq`), transactions at a column family's default isolation (`BeginTransaction(ColumnFamily)`), the latest read and the write base (`GetLatest`, `SetWriteBase`), two-phase commit (`Prepare`, `CommitPrepared`, `RollbackPrepared`, `RecoverPrepared`), transaction state, read snapshot, timeouts and cross-thread aborts (`State`, `ReadSnapshot`, `SetTimeout`, `RequestAbort`), range and prefix deletes (`DeleteRange`, `DeletePrefix`), non-tracking reads and existence checks (`GetNoTrack`, `Contains`), expiry reads (`GetTtl`, `Iterator.Ttl`), range iterators (`NewRangeIterator`), cardinality estimates and range statistics, the stall, I/O and encoding statistics families, and `Library.StrError`, `StallReasonName` and `IoClassName`.

## Usage

### Opening and Closing a Database

```csharp
using TidesDB;

var config = new Config
{
    DbPath = "./mydb",
    NumFlushThreads = 2,
    NumCompactionThreads = 2,
    LogLevel = LogLevel.Warn,
    BlockCacheSize = 64 * 1024 * 1024,
    MaxOpenSstables = 256,
    MemtableWriteBufferSize = 64 * 1024 * 1024,
    MemtableSyncMode = SyncMode.Interval,
    MemtableSyncIntervalUs = 100_000
};

using var db = TidesDb.Open(config);
Console.WriteLine("Database opened");
// the database closes when `db` is disposed
```

Every `Config` property you leave out keeps the C library's default (`tidesdb_default_config()`), so the binding tracks the engine's defaults. `Config.Default(path)` is a configuration with only the path set. See the [Database Configuration Reference](#database-configuration-reference) for every property.

A database directory can be open in only one handle at a time. Opening it again, from this process or another, fails with `ErrorCode.Locked`:

```csharp
using var db = TidesDb.Open(Config.Default("./mydb"));
try
{
    TidesDb.Open(Config.Default("./mydb"));
}
catch (TidesDBException e) when (e.ErrorCode == ErrorCode.Locked)
{
    Console.WriteLine("already open");
}
```

TidesDB refuses to open a database as root on POSIX systems and fails with `ErrorCode.RootExecution`, because files root creates would later be unreadable by the intended user. Run as an unprivileged user, after a `chown` of the directory if root already created it.

`Dispose` flushes, stops the background workers and closes the database. Every `Transaction`, `Iterator` and `Snapshot` derived from it must be disposed first, and no other thread may be inside a call on it. Closing reports no I/O error, so call `SyncWal()` or `Checkpoint()` first when the data must be on the device.

### Column Families

Column families are isolated key spaces with their own configuration. They share the database's memtable, write-ahead log, value log and block cache.

#### Creating and Getting

```csharp
db.CreateColumnFamily("users");

db.CreateColumnFamily("orders", new ColumnFamilyConfig
{
    LevelSizeRatio = 10,
    EnableBloomFilter = true,
    BloomFpr = 0.01,
    DefaultIsolationLevel = IsolationLevel.Snapshot
});

ColumnFamily users = db.GetColumnFamily("users")!;
Console.WriteLine($"handle for {users.Name}");
```

`CreateColumnFamily` fails with `ErrorCode.Exists` if the name is taken. `GetColumnFamily` returns `null` if the column family does not exist. Names are non-empty and shorter than 128 bytes.

#### Listing

```csharp
foreach (var name in db.ListColumnFamilies())
{
    Console.WriteLine(name);
}
```

#### Renaming

```csharp
db.RenameColumnFamily("old_name", "new_name");
```

The column family is renamed in place, so existing handles stay valid and keep referring to it, but `ColumnFamily.Name` keeps the name the handle was looked up by. The rename flushes the shared memtable and fails with `ErrorCode.Locked` if the family stays under compaction for the whole wait; retry it.

#### Cloning

```csharp
db.CloneColumnFamily("users", "users_copy");
var copy = db.GetColumnFamily("users_copy")!;
```

The clone is a point-in-time copy: everything written to the source before the call is included, and later writes to the source are not. Cloning a missing source fails with `NotFound`, and cloning onto an existing name with `Exists`. The clone flushes the memtable first and fails with `Locked` if it cannot claim the source in time; retry it. A commit hook on the source is not copied.

#### Dropping

```csharp
db.DropColumnFamily("scratch");
```

Dropping deletes all of the column family's data and cannot be undone. Any `ColumnFamily` handle for it is invalid afterwards and must not be used again. Dropping a missing column family fails with `NotFound`.

### Reading and Writing

All reads and writes go through a transaction. Writes are buffered until `Commit`; disposing an uncommitted transaction rolls it back.

#### Writing Data

```csharp
var cf = db.GetColumnFamily("my_cf")!;

using var txn = db.BeginTransaction();
txn.Put(cf, "key"u8, "value"u8);
txn.Put(cf, "empty"u8, ReadOnlySpan<byte>.Empty); // empty values are allowed
txn.Commit();
```

Keys must be non-empty; an empty key fails with `InvalidArgs`. An empty value is allowed and is distinct from an absent key: reads return it as an empty array.

#### Writing with TTL

```csharp
using var txn = db.BeginTransaction();
txn.Put(cf, "session:abc"u8, "token"u8, ttl: 60);                    // seconds from now
txn.Put(cf, "session:def"u8, "token"u8, TimeSpan.FromMinutes(5));    // rounded up to whole seconds
txn.Commit();
```

The lifetime is relative. The engine converts it to an absolute deadline when the write is buffered, so recovery cannot extend it. A `ttl` of zero or less never expires (the default); a zero or negative `TimeSpan` fails with `ArgumentOutOfRangeException`. Once the deadline passes the key reads as absent. Expiry is checked against a one second clock, so a key can outlive its deadline by up to about a second.

#### Reading Data

```csharp
using var txn = db.BeginTransaction();

byte[]? value = txn.Get(cf, "key"u8);
Console.WriteLine(value is null ? "not found" : Encoding.UTF8.GetString(value));
```

`Get` returns `null` when the key is absent, deleted or expired. A transaction reads its own uncommitted writes, including its own deletes and range deletes.

| Method | Returns | Conflict tracking |
|--------|---------|-------------------|
| `Get(cf, key)` | `byte[]?`, `null` when absent | Records the read for conflict detection |
| `GetNoTrack(cf, key)` | `byte[]?`, `null` when absent | Does not record the read |
| `Contains(cf, key)` | `bool` | Does not record the read |
| `GetTtl(cf, key)` | `long?`: absolute expiry in Unix seconds, `-1` if it never expires, `null` if the key is absent | Records the read for conflict detection |

Reads are only recorded at `RepeatableRead` and `Serializable`; at weaker levels nothing is tracked. `GetNoTrack` and `Contains` are meant for existence probes, such as uniqueness checks, that should not add to the transaction's read set and so cannot cause a conflict.

```csharp
using var txn = db.BeginTransaction();
if (!txn.Contains(cf, "user:42"u8))
{
    Console.WriteLine("free");
}
if (txn.GetTtl(cf, "session:abc"u8) is long expiresAt and >= 0)
{
    Console.WriteLine($"expires at unix time {expiresAt}");
}
```

#### Reading the Latest Version

At `Snapshot` isolation a transaction reads from its snapshot, and a write it commits is checked against every version committed after that snapshot. A caller that holds its own lock on a key, such as a SQL layer doing a locking read, can instead read the newest committed version and have the write checked from there.

| Method | Returns | Notes |
|--------|---------|-------|
| `GetLatest(cf, key)` | `(byte[]? Value, ulong Seq)` | The newest committed value (`null` when absent) and the sequence to pass to `SetWriteBase`, which is set in both cases. The transaction's own write is returned as in `Get`. Below `Snapshot` this is `Get` with a sequence of 0 |
| `SetWriteBase(cf, key, baseSeq)` | | Checks the write of `key` at commit against versions committed after `baseSeq` instead of after the snapshot. Below `Snapshot` it does nothing |

The lowest base noted for a key is kept, it is capped at the first `GetLatest` of the key, and a rollback to a savepoint drops the bases noted after it. A base is also valid for a key every writer commits together with such a key, such as a row's index entries. A base above what has committed fails with `InvalidArgs`. `ErrorCode.Memory` from `SetWriteBase` aborts the transaction.

```csharp
using var txn = db.BeginTransaction(IsolationLevel.Snapshot);
// the caller already holds its own lock on "row:7"
var (current, seq) = txn.GetLatest(cf, "row:7"u8);
byte next = (byte)(current is null ? 1 : current[0] + 1);
txn.Put(cf, "row:7"u8, new[] { next });
txn.SetWriteBase(cf, "row:7"u8, seq);
txn.Commit(); // succeeds even though "row:7" changed after the snapshot
```

A commit to the key after the sequence `GetLatest` returned still conflicts.

#### Deleting Data

```csharp
using var txn = db.BeginTransaction();
txn.Delete(cf, "key"u8);
txn.Commit();
```

#### Single-Delete

`SingleDelete` writes a tombstone that reads the same as `Delete`, but lets compaction drop the put and the tombstone together:

```csharp
using var txn = db.BeginTransaction();
txn.SingleDelete(cf, "once"u8);
txn.Commit();
```

:::caution[Contract]
You promise the key was put **at most once** since its previous single-delete (or since it was created). The engine does not verify this; breaking the contract can leave older puts visible. When in doubt, use `Delete`.
:::

#### Range and Prefix Deletes

```csharp
using var txn = db.BeginTransaction();

// every key in ["b", "d")
txn.DeleteRange(cf, "b"u8, "d"u8);

// every key from "x" to the end of the column family
txn.DeleteRange(cf, "x"u8, ReadOnlySpan<byte>.Empty);

// every key beginning with "user:"
txn.DeletePrefix(cf, "user:"u8);

txn.Commit();
```

A range or prefix delete costs one entry however many keys it covers. It covers keys written before it, not merely the keys present when it is called, and a newer write inside the range survives it, whether buffered after it in the same transaction or committed later. The lower bound (or prefix) must be non-empty and each bound is at most 256 bytes; otherwise the call fails with `InvalidArgs`. Pass an empty upper bound for no upper bound. The covered keys stay on disk until a compaction rewrites the range. At `Snapshot` and above the commit conflicts when a key in the range was written after the transaction's snapshot.

#### Multi-Column-Family Transactions

A transaction can write to several column families and commits them atomically:

```csharp
var users = db.GetColumnFamily("users")!;
var orders = db.GetColumnFamily("orders")!;

using var txn = db.BeginTransaction();
txn.Put(users, "u1"u8, "alice"u8);
txn.Put(orders, "o1"u8, "u1"u8);
txn.Commit();
```

#### Rollback

```csharp
using var txn = db.BeginTransaction();
txn.Put(cf, "k"u8, "v"u8);
txn.Rollback(); // nothing is written
```

Disposing a transaction without committing also rolls it back.

### Transactions

#### Isolation Levels

```csharp
using var txn = db.BeginTransaction(IsolationLevel.Serializable);
```

| Level | Behavior |
|-------|----------|
| `IsolationLevel.ReadUncommitted` | Every version is visible, including sequences still in progress |
| `IsolationLevel.ReadCommitted` | The newest committed version, re-read on every operation (default) |
| `IsolationLevel.RepeatableRead` | Frozen snapshot; commit validates that every key read is unchanged and that no key appeared inside a scanned range |
| `IsolationLevel.Snapshot` | Frozen snapshot; commit claims each written key first-committer-wins |
| `IsolationLevel.Serializable` | Both of the checks above |

`BeginTransaction()` uses `ReadCommitted`. `BeginTransaction(cf)` uses the column family's configured `DefaultIsolationLevel`:

```csharp
db.CreateColumnFamily("rr", new ColumnFamilyConfig { DefaultIsolationLevel = IsolationLevel.RepeatableRead });
var rr = db.GetColumnFamily("rr")!;
using var txn = db.BeginTransaction(rr); // RepeatableRead
```

#### Handling Conflicts

`Commit` fails with `ErrorCode.Conflict` when another transaction committed a conflicting write first. Even at `ReadCommitted`, a commit is refused with `Conflict` if it writes a key that a prepared but not yet resolved two-phase transaction read. The transaction is over at that point, so retry the whole transaction:

```csharp
while (true)
{
    using var txn = db.BeginTransaction(IsolationLevel.Snapshot);
    var current = txn.Get(cf, "counter"u8);
    ulong n = current is null ? 0 : BinaryPrimitives.ReadUInt64BigEndian(current);
    var next = new byte[8];
    BinaryPrimitives.WriteUInt64BigEndian(next, n + 1);
    txn.Put(cf, "counter"u8, next);
    try
    {
        txn.Commit();
        break;
    }
    catch (TidesDBException e) when (e.ErrorCode == ErrorCode.Conflict || e.IsRetryable)
    {
        // retry the whole transaction
    }
}
```

A commit that fails with `ErrorCode.Locked` because a backup held commits past its wait bound has also ended its transaction, so it is retried the same way. `DbStats.TxnConflicts` counts commits and prepares refused with a conflict.

#### Savepoints

Savepoints allow partial rollback within a transaction:

```csharp
using var txn = db.BeginTransaction();
txn.Put(cf, "key1"u8, "value1"u8);

txn.Savepoint("sp1");
txn.Put(cf, "key2"u8, "value2"u8);

// key2 is discarded, key1 remains
txn.RollbackToSavepoint("sp1");

txn.Savepoint("sp2");
txn.ReleaseSavepoint("sp2"); // forget it without rolling back

txn.Put(cf, "key3"u8, "value3"u8);
txn.Commit(); // writes key1 and key3
```

Rolling back to or releasing a savepoint that does not exist fails with `ErrorCode.NotFound`. Rolling back to a savepoint keeps that savepoint and discards any created after it.

#### Transaction Reset

`Reset` discards a transaction's state, committed or not, and begins it again at a new isolation level and a fresh snapshot. Iterators still open under it are detached. A level outside `IsolationLevel`, such as a cast integer, fails with `ErrorCode.InvalidArgs` and leaves the transaction as it was, and `BeginTransaction` refuses one the same way. The `Transaction` object is reused, but this is a convenience rather than an optimisation:

```csharp
using var txn = db.BeginTransaction();
txn.Put(cf, "a"u8, "1"u8);
txn.Commit();

txn.Reset(IsolationLevel.Serializable);
txn.Put(cf, "b"u8, "2"u8);
txn.Commit();
```

#### Transaction State

```csharp
using var txn = db.BeginTransaction();
Console.WriteLine(txn.State); // Active
txn.Put(cf, "k"u8, "v"u8);
txn.Commit();
Console.WriteLine(txn.State); // Committed
```

| `TxnState` | Meaning |
|------------|---------|
| `Active` | Buffering writes, not yet resolved |
| `Prepared` | Durably prepared under an xid, awaiting commit or rollback |
| `Committed` | Committed and applied |
| `Aborted` | Rolled back, aborted or expired |

#### Timeouts

A transaction can be bounded in time, either for every transaction with `Config.TxnTimeoutSeconds`, or for one transaction with `SetTimeout`, which overrides the database default:

```csharp
using var txn = db.BeginTransaction();
txn.SetTimeout(5);                         // seconds, measured from this call
txn.SetTimeout(TimeSpan.FromSeconds(5));   // the same, rounded up to whole seconds
txn.Put(cf, "k"u8, "v"u8);

try
{
    txn.Commit();
}
catch (TidesDBException e) when (e.ErrorCode == ErrorCode.TxnExpired)
{
    Console.WriteLine("took too long");
}
```

The transaction is not aborted in the background: its next operation notices the deadline and fails with `ErrorCode.TxnExpired`, and until then `State` still reports `Active`. Calling `SetTimeout` again extends the deadline. `SetTimeout(0)` removes the timeout altogether; it does not fall back to `Config.TxnTimeoutSeconds`. An abandoned transaction holds its snapshot, which stops compaction dropping old versions, so bound transactions that may be left unresolved.

:::note[Timing]
Deadlines are checked against the engine's one second clock, so expiry can land up to about two seconds after the nominal deadline.
:::

#### Aborting from Another Thread

`RequestAbort` is the one call that may be made on a transaction from a thread other than the one using it:

```csharp
using var txn = db.BeginTransaction();
txn.Put(cf, "k"u8, "v"u8);

var other = new Thread(() => txn.RequestAbort());
other.Start();
other.Join();

try
{
    txn.Commit();
}
catch (TidesDBException e) when (e.ErrorCode == ErrorCode.TxnAborted)
{
    Console.WriteLine("aborted from outside");
}
```

`RequestAbort` only sets a flag: the owning thread's next operation on the transaction, its commit included, aborts it and fails with `ErrorCode.TxnAborted`, which is distinct from the engine's own `Conflict`. A transaction that has already prepared is not affected, and aborting a committed transaction does nothing. Do not dispose the transaction while another thread may call `RequestAbort` on it.

### Snapshots and Point-in-Time Reads

#### Snapshots

A `Snapshot` names a point in time that transactions can read at:

```csharp
using var snapshot = db.CreateSnapshot();
Console.WriteLine($"snapshot at sequence {snapshot.Seq}");

// ... more writes happen ...

using var old = db.BeginTransactionAtSnapshot(snapshot);
var value = old.Get(cf, "k"u8); // value as of the snapshot
```

The transaction runs at `RepeatableRead` with its snapshot pinned to the snapshot's sequence. It is not read-only: writes are accepted, and its commit validates its reads against that older point in time, so it is likely to conflict if anything it read has changed since. Every transaction begun at a snapshot must be disposed before the snapshot. Several threads may begin transactions at the same snapshot.

:::caution[Cost]
While a snapshot lives, the versions it can see are protected from compaction, which costs the same as a long-running transaction. Dispose it as soon as the point in time is no longer needed.
:::

#### Reading at a Sequence Number

Every transaction reads below a sequence ceiling, `Transaction.ReadSnapshot`:

- `ulong.MaxValue` for `ReadUncommitted`
- the current sequence for `ReadCommitted`
- the sequence frozen at begin for `RepeatableRead` and stronger

That sequence can be used later to begin a transaction that reads at the same point (a `RepeatableRead` transaction, like one begun at a `Snapshot`):

```csharp
// hold the point in time open with a repeatable read transaction
using var holder = db.BeginTransaction(IsolationLevel.RepeatableRead);
ulong seq = holder.ReadSnapshot;

// ... more writes happen ...

using var at = db.BeginTransactionAtSeq(seq);
var value = at.Get(cf, "k"u8);
```

`BeginTransactionAtSeq` fails with `ErrorCode.TooOld` once compaction has discarded the versions that sequence resolves to. A sequence stays readable only while an open transaction or a `Snapshot` holds it. `OldestReadableSeq` is the oldest sequence it still accepts; it only rises while the database is open, and is not persisted, so do not keep sequence numbers across a restart and expect `TooOld` to protect you.

### Two-Phase Commit

`Prepare` runs the commit's conflict checks and durably logs the write batch under a transaction id (`xid`), leaving the writes invisible until `CommitPrepared` or `RollbackPrepared`:

```csharp
using var txn = db.BeginTransaction();
txn.Put(cf, "k"u8, "v"u8);

txn.Prepare("xid-1"u8);
Console.WriteLine(txn.State); // Prepared

// ... coordinator decides ...
txn.CommitPrepared();     // or: txn.RollbackPrepared();
```

`CommitPrepared` on a transaction that was not prepared fails with `ErrorCode.InvalidArgs`. A transient I/O failure in `CommitPrepared`, or `ErrorCode.Locked` behind a backup, leaves the transaction prepared so the call can be retried. A `Prepare` that fails with `Locked` behind a backup has ended its transaction, as a conflict does. The xid must be non-empty.

#### Recovering Prepared Transactions

Disposing a prepared transaction without resolving it leaves it in doubt on disk. After the next open, `RecoverPrepared` lists every such transaction as a `PreparedTransaction` with its `Xid` and a `Transaction` in the `Prepared` state:

```csharp
using var db = TidesDb.Open(Config.Default("./mydb"));

// `ShouldCommit` stands for your coordinator's decision for this xid
foreach (var p in db.RecoverPrepared())
{
    using var txn = p.Transaction;
    if (ShouldCommit(p.Xid))
    {
        txn.CommitPrepared();
    }
    else
    {
        txn.RollbackPrepared();
    }
}
```

:::caution[Resolve each entry once]
The set is fixed when the database opens: calling `RecoverPrepared` again before reopening lists the same transactions, including ones already resolved. Resolve each entry once.
:::

### Iterating Over Data

Iterators are bidirectional cursors over a column family at the transaction's snapshot, including the transaction's own uncommitted writes. Positioning calls (`SeekToFirst`, `SeekToLast`, `Seek`, `SeekForPrev`, `Next`, `Prev`) succeed when they run off either end; check `Valid()` to see whether the iterator is on an entry.

#### Forward Iteration

```csharp
using var txn = db.BeginTransaction();
using var iter = txn.NewIterator(cf);

iter.SeekToFirst();
while (iter.Valid())
{
    var (key, value) = iter.KeyValue();
    Console.WriteLine($"{Encoding.UTF8.GetString(key)} = {Encoding.UTF8.GetString(value)}");
    iter.Next();
}
```

#### Backward Iteration

```csharp
using var iter = txn.NewIterator(cf);
iter.SeekToLast();
while (iter.Valid())
{
    Console.WriteLine(Encoding.UTF8.GetString(iter.Key()));
    iter.Prev();
}
```

#### Seek Operations

```csharp
using var iter = txn.NewIterator(cf);

// first key >= "user:"
iter.Seek("user:"u8);
while (iter.Valid())
{
    var key = iter.Key();
    if (!key.AsSpan().StartsWith("user:"u8)) break;
    Console.WriteLine(Encoding.UTF8.GetString(key));
    iter.Next();
}

// last key <= "m"
iter.SeekForPrev("m"u8);
if (iter.Valid())
{
    Console.WriteLine(Encoding.UTF8.GetString(iter.Key()));
}
```

#### Iterator Methods

| Method | Description |
|--------|-------------|
| `SeekToFirst()` | Position at the first key |
| `SeekToLast()` | Position at the last key |
| `Seek(key)` | Position at the first key >= `key` |
| `SeekForPrev(key)` | Position at the last key <= `key` |
| `Next()` / `Prev()` | Move to the next / previous entry |
| `Valid()` | Whether the iterator is on an entry |
| `Key()` | `byte[]`, the current key |
| `Value()` | `byte[]`, the current value |
| `KeyValue()` | `(byte[] Key, byte[] Value)`, both in one call |
| `Ttl()` | `long`, the current entry's absolute expiry in Unix seconds, `-1` if it never expires |

Calling `Key()`, `Value()` or the others when the iterator is not valid fails with `NotFound`. Any call may fail with `ErrorCode.Locked` when the files it needs are being moved by compaction; the position did not change, and the call is retried.

#### Range Iterators

`NewRangeIterator(cf, lower, upper)` only opens the SSTables overlapping `[lower, upper]` (both inclusive for choosing SSTables; the memtables are always included), which is much cheaper than `NewIterator` for a narrow scan of a large column family:

```csharp
using var txn = db.BeginTransaction();
using var iter = txn.NewRangeIterator(cf, "k010"u8, "k019"u8);

iter.Seek("k010"u8);
while (iter.Valid())
{
    var key = iter.Key();
    if (key.AsSpan().SequenceCompareTo("k019"u8) > 0) break; // stop at the upper bound yourself
    Console.WriteLine(Encoding.UTF8.GetString(key));
    iter.Next();
}
```

Both bounds must be non-empty; a missing one fails with `InvalidArgs`.

:::caution[A promise, not a fence]
The range is a promise, not a fence: results are only defined inside it, and seeking or stepping outside it may report a key that exists as absent. Seek inside the range and stop at the bound yourself.
:::

#### Iterators and Commit

At `RepeatableRead` and `Serializable`, a scan is also what records the scanned range for conflict detection, and the range is recorded when the iterator is disposed. Dispose iterators before committing:

```csharp
using var txn = db.BeginTransaction(IsolationLevel.Serializable);
using (var iter = txn.NewIterator(cf))
{
    iter.SeekToFirst();
    while (iter.Valid())
    {
        // ... inspect entries ...
        iter.Next();
    }
} // iter disposed, range recorded
txn.Put(cf, "summary"u8, "done"u8);
txn.Commit();
```

An iterator may outlive its transaction. Disposing or resetting the transaction detaches every iterator still open under it, after which `Valid()` is false, every other call fails with `InvalidArgs`, and `Dispose` is all that is left to do with it.

### Commit Hooks (Change Data Capture)

A commit hook is a callback that receives every committed batch for a column family:

```csharp
cf.SetCommitHook((ops, commitSeq) =>
{
    foreach (var op in ops)
    {
        if (op.RangeEnd is not null)
            Console.WriteLine($"[{commitSeq}] delete range [{Encoding.UTF8.GetString(op.Key)}, {Encoding.UTF8.GetString(op.RangeEnd)})");
        else if (op.IsDelete)
            Console.WriteLine($"[{commitSeq}] delete {Encoding.UTF8.GetString(op.Key)}");
        else
            Console.WriteLine($"[{commitSeq}] put {Encoding.UTF8.GetString(op.Key)} (expires {op.Ttl})");
    }
});

// ... commits ...

cf.ClearCommitHook();
```

`CommitOp` properties:

| Property | Type | Description |
|----------|------|-------------|
| `Key` | `byte[]` | The key, or the inclusive lower bound of a range or prefix delete |
| `Value` | `byte[]?` | The value; `null` for every kind of delete |
| `RangeEnd` | `byte[]?` | The exclusive upper bound of a range or prefix delete (every key in `[Key, RangeEnd)` was deleted); `null` otherwise |
| `Ttl` | `long` | Absolute expiry in Unix seconds as the engine stored it (not the lifetime passed to `Put`); `-1` if it never expires |
| `IsDelete` | `bool` | Whether this is a delete (point, single, range or prefix) |

How each write arrives:

| Write | `Key` | `Value` | `RangeEnd` | `IsDelete` |
|-------|-------|---------|------------|------------|
| `Put` | the key | the value | `null` | `false` |
| `Delete`, `SingleDelete` | the key | `null` | `null` | `true` |
| `DeleteRange(lo, hi)` | `lo` | `null` | `hi` | `true` |
| `DeletePrefix(p)` | `p` | `null` | the first key past `p`, e.g. `user;` for `user:` | `true` |
| `DeleteRange(lo, empty)` | `lo` | `null` | `null` | `true` |

A consumer replicating the hook's operations applies a range delete as "delete every key in `[Key, RangeEnd)`".

Behavior:

- The hook fires synchronously on the committing thread after every commit (and every `CommitPrepared`) that touches the column family, with the column family's whole batch, once the commit is logged, applied and visible. It is not a durability signal: under `SyncMode.None` or `SyncMode.Interval` the write-ahead log may not be on disk yet.
- Each commit gets a larger `commitSeq` than the one before it, but commits on different threads may run the hook concurrently, so calls can arrive out of `commitSeq` order. The handler must be thread-safe.
- A range delete with no upper bound (and a prefix delete of a prefix made only of `0xFF` bytes, which has no key past it) arrives exactly like a point delete of its lower bound: the C library passes nothing that tells them apart. A `SingleDelete` arrives like a `Delete`.
- An exception thrown by the handler is caught and reported to the engine as a failure, which it logs; it does not undo the commit.
- The hook belongs to the column family, not the handle: it stays installed until it is replaced, cleared, or the database closes. `SetCommitHook` replaces any existing hook. Replaced and cleared handlers are kept alive until the database is disposed, because a commit on another thread may still be running one.

## Maintenance

### Memtable Flush

The memtable is shared by every column family, so flushing is a database operation:

```csharp
db.FlushMemtable(); // rotate and flush; waits a bounded time for the queue to drain
if (db.IsFlushing())
{
    Console.WriteLine("a flush is in progress");
}
```

`FlushMemtable` fails with `ErrorCode.Locked` if the flush queue has not drained when its wait expires; the flush itself carries on. `IsFlushing` is true while an immutable memtable is queued or being flushed.

### Compaction

```csharp
// one forced compaction pass, merging even when no trigger is due
try
{
    cf.Compact();
}
catch (TidesDBException e) when (e.IsRetryable)
{
    Console.WriteLine("a compaction is already running");
}

// compact every SSTable overlapping ["a", "n")
cf.CompactRange("a"u8, "n"u8);

// from "m" to the end
cf.CompactRange("m"u8, ReadOnlySpan<byte>.Empty);

if (cf.IsCompacting())
{
    Console.WriteLine("compaction in progress");
}
```

Both calls run synchronously, and both fail with `ErrorCode.Locked` without waiting if the column family is already compacting or being reconfigured or renamed; retry later. `CompactRange` also fails with `Locked` if the SSTable layout changes while it plans. `CompactRange` with both bounds empty fails with `InvalidArgs`; use `Compact()` instead. `IsCompacting` reports the same claim, so it is also true during a runtime configuration update or a rename.

### WAL Sync

```csharp
db.SyncWal();
```

Forces an fsync of the write-ahead log, for explicit durability control under `SyncMode.None` or `SyncMode.Interval`.

### Checkpoint

```csharp
db.Checkpoint();
```

`Checkpoint` is a durability barrier: it flushes the memtable to L1, then forces the value log, the write-ahead log and the manifest to disk regardless of the configured sync mode. It does not write a copy anywhere; use `Backup` for that. It fails with `Locked` if the flush it begins with could not drain the immutable queue in time.

### Backup

```csharp
db.Backup("./mydb-backup");

// the backup is a regular database directory
using var restored = TidesDb.Open(Config.Default("./mydb-backup"));
```

Writes a consistent, directly openable copy of the database into the directory, which must be absent or empty.

The backup cuts between complete transactions, so it briefly holds commits. A commit or a prepare held past the wait bound fails with `ErrorCode.Locked` and has aborted its transaction, as a conflict does, so the whole transaction is what is retried. A `CommitPrepared` held the same way leaves the transaction prepared and can be called again.

### Runtime Configuration Updates

```csharp
var updated = new ColumnFamilyConfig
{
    L1FileCountTrigger = 8,
    BloomFpr = 0.005
};
cf.UpdateRuntimeConfig(updated, persistToDisk: true);
```

Every `ColumnFamilyConfig` property can be changed at runtime, since keys are always ordered byte-wise and SSTables stay mergeable. With `persistToDisk: true` (the default) the configuration is written to the manifest; with `false` it lasts until the database is reopened. Unset properties take the library defaults, so start from `cf.GetStats().Config` and copy what you want to keep.

The update fails with `ErrorCode.Locked` without waiting if the column family is compacting or under another reconfiguration or rename. The new configuration is validated as on create, and `InvalidArgs` means one of: `LevelSizeRatio` below 2, `MinLevels` of 0 or less, `BloomFpr` outside `(0, 1)` with bloom filters enabled, `TombstoneDensityTrigger` outside `[0, 1]`, more than eight pipeline stages, or a codec this build does not support.

### Open File Limit

```csharp
long ceiling = Library.RaiseOpenFileLimit(8192);
Console.WriteLine($"open-file ceiling is now {ceiling}");
using var db = TidesDb.Open(new Config { DbPath = "./mydb", MaxOpenSstables = 4096 });
```

TidesDB reads the process's open-file ceiling at open and lowers `MaxOpenSstables` to fit it. `RaiseOpenFileLimit(desired)` raises the ceiling toward `desired` and returns the ceiling in effect afterwards; call it before `TidesDb.Open`. Passing 0 or a negative value only reports the current ceiling. TidesDB never raises the limit on its own, and a failed or partial raise is not an error.

## Statistics

### Column Family Statistics

```csharp
CfStats stats = cf.GetStats();

Console.WriteLine($"levels: {stats.NumLevels}");
Console.WriteLine($"keys: {stats.TotalKeys} (unflushed: {stats.UnflushedKeyCount})");
Console.WriteLine($"data size: {stats.TotalDataSize} bytes");
Console.WriteLine($"read amp: {stats.ReadAmp:F2}");

for (int i = 0; i < stats.NumLevels; i++)
{
    Console.WriteLine($"L{i + 1}: {stats.LevelSizes[i]} bytes, {stats.LevelNumSstables[i]} sstables, {stats.LevelKeyCounts[i]} keys");
}
```

`CfStats` properties:

| Property | Type | Description |
|----------|------|-------------|
| `NumLevels` | `int` | Deepest level that currently holds an SSTable (0 for a column family with nothing flushed) |
| `Config` | `ColumnFamilyConfig` | A copy of the column family configuration |
| `LevelSizes` | `ulong[]` | On-disk size of each level; index 0 is L1 |
| `LevelNumSstables` | `int[]` | SSTable count of each level |
| `LevelKeyCounts` | `ulong[]` | Key count of each level |
| `LevelTombstoneCounts` | `ulong[]` | Tombstone count of each level |
| `TotalKeys` | `ulong` | Sum of each SSTable's distinct key count |
| `TotalDataSize` | `ulong` | The column family's own on-disk size (the sum of its key logs); separated values are counted in `DbStats.VlogFileSize` |
| `AvgKeySize` | `double` | Average key length in bytes |
| `AvgValueSize` | `double` | Average value length in bytes |
| `ReadAmp` | `double` | Point lookup read amplification (SSTables a worst case get may probe) |
| `BtreeTotalNodes` | `ulong` | Total btree nodes |
| `BtreeMaxHeight` | `uint` | Maximum btree height |
| `BtreeAvgHeight` | `double` | Average btree height |
| `TotalTombstones` | `ulong` | Total tombstones across every SSTable |
| `TombstoneRatio` | `double` | `TotalTombstones / TotalKeys` |
| `MaxSstDensity` | `double` | Worst per SSTable tombstone density observed |
| `MaxSstDensityLevel` | `int` | 1-based level of `MaxSstDensity`, 0 if none |
| `WalBytesWritten` | `ulong` | This column family's attributed share of write-ahead log bytes |
| `FlushBytesWritten` | `ulong` | On-disk bytes this column family's flushes wrote |
| `CompactionBytesWritten` | `ulong` | On-disk bytes this column family's compactions wrote |
| `CompactionBytesRead` | `ulong` | On-disk bytes this column family's compactions read |
| `UserBytesWritten` | `ulong` | Logical key and value bytes committed to this column family |
| `CompactionCount` | `ulong` | Compactions this column family has run |
| `UnflushedKeyCount` | `ulong` | Distinct keys still only in the shared memtables |
| `FilterResidentBytes` | `ulong` | Memory held by this column family's bloom filter directories outside the block cache |

The `Level*` arrays all have `NumLevels` entries. Memtable figures are database level and live in `DbStats`.

### Cardinality and Range Statistics

```csharp
ulong distinct = cf.EstimateCardinality();
Console.WriteLine($"about {distinct} distinct keys");

RangeStats rs = cf.GetRangeStats("k000"u8, "k100"u8); // [keyA, keyB)
Console.WriteLine($"{rs.SstablesOverlapping} sorted runs, {rs.EstimatedKeys} keys ({(rs.KeysExact ? "exact" : "estimated")})");
```

`GetRangeStats` describes the key range `[keyA, keyB)` for a query planner, from one layout snapshot. The count includes data still in the memtables. A range small enough to walk is counted exactly; a wider one is estimated from SSTable metadata, so the call stays cheap whatever the range covers.

| `RangeStats` property | Type | Description |
|-----------------------|------|-------------|
| `SstablesOverlapping` | `ulong` | SSTables a scan of the range would merge |
| `EstimatedKeys` | `ulong` | Live keys the range holds |
| `KeysExact` | `bool` | Whether `EstimatedKeys` was counted exactly rather than estimated |

### Database Statistics

```csharp
DbStats s = db.GetDbStats();
Console.WriteLine($"column families: {s.NumColumnFamilies}");
Console.WriteLine($"sequence: {s.GlobalSeq}");
Console.WriteLine($"commits: {s.TxnCommits}  conflicts: {s.TxnConflicts}");
Console.WriteLine($"memtable: {s.MemtableBytes} bytes, flushing: {s.IsFlushing}");
Console.WriteLine($"vlog: {s.VlogFileSize} bytes in {s.VlogSegmentCount} segments");
```

`DbStats` properties:

| Property | Type | Description |
|----------|------|-------------|
| `NumColumnFamilies` | `int` | Number of column families |
| `ImmutableMemtableCount` | `int` | Immutable memtables awaiting flush (the L0 queue depth) |
| `CompactionPendingCount` | `int` | Compaction jobs queued |
| `TotalSstableCount` | `int` | Total SSTables across every column family and level |
| `TotalDataSizeBytes` | `ulong` | On-disk key log bytes across every column family |
| `NumOpenSstables` | `int` | Currently open SSTable file handles |
| `GlobalSeq` | `ulong` | Current global sequence number (the MVCC clock) |
| `MinSnapshotSeq` | `ulong` | Oldest frozen snapshot any live transaction holds |
| `ActiveTxnCount` | `int` | Live registered transactions (read committed and stronger) |
| `TxnMemoryBytes` | `long` | Bytes held by in-flight transactions |
| `TxnCommits` | `ulong` | Transactions committed since open |
| `TxnConflicts` | `ulong` | Commits and prepares refused with a conflict since open |
| `MemtableBytes` | `ulong` | Memory the active memtable occupies |
| `IsFlushing` | `bool` | Whether an immutable memtable is queued or flushing |
| `NextCfIndex` | `uint` | Next column family id to be assigned |
| `WalGeneration` | `ulong` | Generation of the active write-ahead log |
| `FlushCount` | `ulong` | SSTables flushed across every column family |
| `CompactionCount` | `ulong` | Compactions run across every column family |
| `FlushBytesWritten` | `ulong` | Flush output bytes |
| `CompactionBytesWritten` | `ulong` | Compaction output bytes |
| `CompactionBytesRead` | `ulong` | Compaction input bytes |
| `WalBytesWritten` | `ulong` | Framed write-ahead log bytes, measured at the append |
| `UserBytesWritten` | `ulong` | Logical committed bytes |
| `VlogFileSize` | `ulong` | Total value log file size |
| `VlogValueCount` | `ulong` | Values currently indexed in the value log |
| `VlogUsedBytes` | `ulong` | Uncompressed length the indexed values represent |
| `VlogStoredBytes` | `ulong` | On-disk length of the indexed values |
| `VlogLiveBytes` | `ulong` | Value log bytes the live SSTables still reference |
| `VlogSegmentCount` | `ulong` | Open value log segment files |
| `VlogBytesWritten` | `ulong` | Value log bytes ever appended, reclamation rewrites included |
| `VlogDeadBytes` | `ulong` | Value log bytes beyond what live values account for |
| `VlogReclaimCalls` | `ulong` | Value log reclaims attempted |
| `VlogReclaimPasses` | `ulong` | Value log reclaim passes that drained a segment |
| `VlogSegmentsRetired` | `ulong` | Value log segment files a reclaim has unlinked |
| `VlogSegmentsDrainable` | `ulong` | Sealed segments worth draining |
| `WritesThrottled` | `ulong` | Commits the L0 admission policy made dwell |
| `WritesBlocked` | `ulong` | Commits the L0 admission policy made wait for the flush queue |
| `WriteStallUs` | `ulong` | Total microseconds commits were held in L0 admission |
| `WriteStallCeilingHits` | `ulong` | Commits admitted only because the admission wait ceiling expired |

### Cache Statistics

```csharp
CacheStats c = db.GetCacheStats();
if (c.Enabled)
{
    Console.WriteLine($"{c.TotalEntries} entries, {c.TotalBytes} bytes, hit rate {c.HitRate:P1} ({c.Hits} hits / {c.Misses} misses), {c.NumPartitions} partitions");
}
```

| Property | Type | Description |
|----------|------|-------------|
| `Enabled` | `bool` | Whether the cache is enabled |
| `TotalEntries` | `ulong` | Number of cached entries |
| `TotalBytes` | `ulong` | Bytes used by the cache |
| `Hits` | `ulong` | Cache hits |
| `Misses` | `ulong` | Cache misses |
| `HitRate` | `double` | `Hits / (Hits + Misses)`, 0 before any lookup |
| `NumPartitions` | `ulong` | Number of cache shards |

### Stall Statistics

`GetStallStats` reports where writers have been made to wait since the database opened. Each reason is a `StallStat(Count, TotalUs, MaxUs)`: the number of waits, the summed wait in microseconds and the longest single wait in microseconds.

```csharp
StallStats stalls = db.GetStallStats();
foreach (var (reason, stat) in stalls.All)
{
    Console.WriteLine($"{Library.StallReasonName(reason),16}: {stat.Count} waits, {stat.TotalUs} us total, {stat.MaxUs} us max");
}
Console.WriteLine($"admission waits: {stalls[StallReason.Admission].Count}");
```

| `StallReason` | Description |
|---------------|-------------|
| `WalAppend` | Waiting on the write-ahead log (staging space or, under a syncing mode, the write) |
| `RotateLock` | Waiting to take the rotation lock while another committer rotated |
| `RotateWork` | Performing a memtable rotation on everyone's behalf |
| `Admission` | Held by write admission because the unflushed backlog was too deep |
| `ManifestCommit` | Inside a manifest commit |

`Library.StallReasonName` returns the library's stable short name for each reason, for logging or a stats table.

### I/O Statistics

`GetIoStats` reports what each class of file asked of the device since the database opened. Each class is an `IoStat(Ops, Bytes, TotalUs, MaxUs)`: writes issued, bytes written, summed time inside those writes and the slowest single write, times in microseconds.

```csharp
IoStats io = db.GetIoStats();
foreach (var (ioClass, stat) in io.All)
{
    Console.WriteLine($"{Library.IoClassName(ioClass),8}: {stat.Ops} writes, {stat.Bytes} bytes, {stat.MaxUs} us max");
}
```

| `IoClass` | Description |
|-----------|-------------|
| `Sstable` | Key logs, written by flush and compaction |
| `Wal` | The write-ahead log |
| `Vlog` | Value log segments |

Only files the engine opens through its descriptor manager are counted, which is every key log and every write-ahead log.

### Encoding Statistics

`GetKlogEncodingStats` reports what each encoding chain achieved on the key logs, one entry per chain the live SSTables were written with. `GetVlogEncodingStats` does the same for the separated values in the value log.

```csharp
foreach (var e in db.GetKlogEncodingStats())
{
    var chain = string.Join(" > ", e.Ids.Select(id => (CompressionAlgorithm)id));
    Console.WriteLine($"[{chain}]: {e.LogicalBytes} -> {e.StoredBytes} bytes over {e.ItemCount} items, ratio {e.Ratio:F2}");
}
```

| `EncodingStats` property | Type | Description |
|--------------------------|------|-------------|
| `Ids` | `byte[]` | Encoding ids in the order applied; empty when stored verbatim. Ids 1 to 4 are `CompressionAlgorithm` values |
| `LogicalBytes` | `ulong` | Size of the data before encoding |
| `StoredBytes` | `ulong` | Size of the data on disk |
| `ItemCount` | `ulong` | Values for the value log, SSTables for the key logs |
| `Ratio` | `double` | `LogicalBytes / StoredBytes`, or 0 when nothing is stored |

## Configuration

### Sync Modes

The write-ahead log is shared, so durability is set once per database with `Config.MemtableSyncMode`:

```csharp
var config = new Config
{
    DbPath = "./mydb",
    MemtableSyncMode = SyncMode.Interval,
    MemtableSyncIntervalUs = 100_000 // 100 ms
};
```

| `SyncMode` | Behavior |
|------------|----------|
| `SyncMode.None` | Nothing at commit; fastest, a crash of the process or the machine may lose commits (default) |
| `SyncMode.Full` | fsync every commit; slowest, no commit loss on crash |
| `SyncMode.Interval` | fsync on a background interval (`MemtableSyncIntervalUs`); only a machine crash can lose the last interval |

Under `None` or `Interval`, call `db.SyncWal()` or `db.Checkpoint()` to force durability at a point of your choosing. A clean close loses nothing in any mode.

### Compression

Compression is configured per column family as an **encoding pipeline**: up to eight stages applied in order to key log nodes and separated values. The default pipeline is empty, which stores data verbatim.

```csharp
// one stage
var lz4 = new ColumnFamilyConfig { CompressionAlgorithm = CompressionAlgorithm.Lz4 };

// explicit pipeline
var zstd = new ColumnFamilyConfig { EncodingPipeline = new[] { CompressionAlgorithm.Zstd } };

// no compression (clears the pipeline)
var plain = new ColumnFamilyConfig { CompressionAlgorithm = CompressionAlgorithm.None };
```

| `CompressionAlgorithm` | Build option |
|------------------------|--------------|
| `None` | always available |
| `Snappy` | `TIDESDB_WITH_SNAPPY` |
| `Lz4` | `TIDESDB_WITH_LZ4` |
| `Lz4Fast` | `TIDESDB_WITH_LZ4` |
| `Zstd` | `TIDESDB_WITH_ZSTD` |

Every value is always defined, but a codec is only usable when the native library was built with it. Check before choosing one:

```csharp
var algorithm = Library.IsCompressionAvailable(CompressionAlgorithm.Zstd)
    ? CompressionAlgorithm.Zstd
    : CompressionAlgorithm.None;
db.CreateColumnFamily("logs", new ColumnFamilyConfig { CompressionAlgorithm = algorithm });
```

A pipeline of more than eight stages fails with `InvalidArgs` when the column family is created or updated; `None` entries in a pipeline are skipped.

### Log Levels

| `LogLevel` | Emits |
|------------|-------|
| `LogLevel.None` | Nothing |
| `LogLevel.Trace` | Highly detailed messages for technical debugging, and everything below |
| `LogLevel.Info` | Engine status and operations, and everything below (default) |
| `LogLevel.Warn` | Non-imminent errors that require awareness, and errors |
| `LogLevel.Error` | Failed operations only |

Logs go to stderr unless `LogToFile` is set, in which case they go to `<DbPath>/LOG`. Logging is process-wide: the level is set by the most recently opened database, and the last database opened with `LogToFile` owns the log file until it closes. `LogTruncationAt` only applies with `LogToFile`.

## Database Configuration Reference

`Config` holds the settings shared by every column family: the memtable, write-ahead log, value log, block cache and worker pool. `DbPath` is required; every other property starts at the C library's default.

A numeric property set to 0 is resolved to the library default at open for the thread counts, `BlockCacheSize`, `MaxOpenSstables`, `ValueSeparationThreshold`, `VlogSegmentSize`, `MemtableWriteBufferSize` and the memtable skip list settings.

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `DbPath` | `string` | required | Path to the database directory |
| `NumFlushThreads` | `int` | 2 | Number of flush worker threads |
| `NumCompactionThreads` | `int` | 2 | Number of compaction worker threads |
| `LogLevel` | `LogLevel` | `Info` | Minimum severity to log (process-wide; the last database opened sets it) |
| `BlockCacheSize` | `ulong` | 64 MiB | Size in bytes of the block cache for hot SSTable blocks |
| `MaxOpenSstables` | `ulong` | 1024 | Maximum concurrently open SSTable file handles; lowered at open to fit the process's open-file ceiling |
| `LogToFile` | `bool` | `false` | Write the log to `<DbPath>/LOG` instead of stderr (process-wide sink) |
| `LogTruncationAt` | `ulong` | 0 | Size in bytes past which the log file is truncated (0 = never; only with `LogToFile`) |
| `MemtableWriteBufferSize` | `ulong` | 64 MiB | Memory the active memtable may occupy before it is rotated (0 = auto) |
| `MemtableSkipListMaxLevel` | `int` | 12 | Memtable skip list max level (0 = default) |
| `MemtableSkipListProbability` | `float` | 0.25 | Memtable skip list level probability (0 = default) |
| `MemtableSyncMode` | `SyncMode` | `None` | Durability mode for the write-ahead log |
| `MemtableSyncIntervalUs` | `ulong` | 1,000,000 (1 s) | fsync interval in microseconds for `SyncMode.Interval` |
| `ValueSeparationThreshold` | `ulong` | 1024 | Values at or above this size go to the shared value log (0 = default). Keep it at or under a quarter of a column family's `BtreeKlogBlockSize` |
| `VlogSegmentSize` | `ulong` | 256 MiB | Size at which the value log seals a segment and opens a new one (0 = default) |
| `MemtableL0QueueStallThreshold` | `int` | 16 | Immutable memtable queue depth at which writes stall for backpressure (0 = never) |
| `MemtableIdleFlushSeconds` | `int` | 30 | Seconds the active memtable may sit unwritten before it is rotated (0 = never) |
| `TxnTimeoutSeconds` | `long` | 0 | Seconds a transaction may stay active before its next operation expires it (0 = no timeout); override per transaction with `SetTimeout` |

The defaults listed are those of TidesDB 10.3.0 and are read from the library at runtime.

## Column Family Configuration Reference

Every property starts at the C library's default, and every property can be changed at runtime with `ColumnFamily.UpdateRuntimeConfig`.

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `LevelSizeRatio` | `ulong` | 10 | Target size ratio between successive levels |
| `MinLevels` | `int` | 1 | Floor on the level count |
| `DividingLevelOffset` | `int` | 1 | How far above the largest level the dividing level sits |
| `KeepValuesInline` | `bool` | `false` | Keep every value in the key log regardless of the database's `ValueSeparationThreshold` |
| `BtreeKlogBlockSize` | `ulong` | 4096 | Target btree key log node size in bytes (0 = let the btree choose its own, larger, default) |
| `EncodingPipeline` | `IReadOnlyList<CompressionAlgorithm>` | empty | Encodings applied in order to key log nodes and separated values, at most 8 stages; empty stores data verbatim |
| `CompressionAlgorithm` | `CompressionAlgorithm` | `None` | Shorthand for a one stage `EncodingPipeline`; `None` clears it |
| `EnableBloomFilter` | `bool` | `true` | Build bloom filters for point lookup pruning |
| `BloomFpr` | `double` | 0.01 | Target bloom filter false positive rate |
| `DefaultIsolationLevel` | `IsolationLevel` | `ReadCommitted` | Isolation level for transactions begun with `BeginTransaction(cf)` |
| `L1FileCountTrigger` | `int` | 4 | L1 SSTable count that triggers compaction |
| `TombstoneDensityTrigger` | `double` | 0.5 | Tombstone density in `[0, 1]` at or above which an SSTable escalates compaction (0 = disabled) |
| `TombstoneDensityMinEntries` | `ulong` | 4096 | Minimum entries for an SSTable to be judged by the density trigger (0 = no minimum) |

The column family name is given to `CreateColumnFamily`, not set in the configuration.

## Error Handling

Failed calls throw `TidesDBException`. Absence is not an error: `Get` and the other reads return `null` or `false` for a missing key.

```csharp
try
{
    txn.Commit();
}
catch (TidesDBException e) when (e.ErrorCode == ErrorCode.Conflict)
{
    // retry the transaction
}
catch (TidesDBException e) when (e.IsRetryable)
{
    // transient contention; retry
}
catch (TidesDBException e) when (e.ErrorCode == ErrorCode.NoSpace)
{
    Console.Error.WriteLine("disk full; retry once space is freed");
}
```

### `TidesDBException`

| Member | Description |
|--------|-------------|
| `ErrorCode` | The library error code |
| `IsRetryable` | `ErrorCode == ErrorCode.Locked`: transient contention that should be retried |
| `Message` | `"<context>: <message> (code: <n>)"` |

A disposed `TidesDb`, `Transaction`, `Iterator` or `Snapshot` throws `ObjectDisposedException`, and a `null` argument where an object is required throws `ArgumentNullException`. `Library.StrError(code)` returns the native library's own description of any code.

### `ErrorCode`

| Value | C code | Meaning |
|-------|--------|---------|
| `Success` | 0 | Success |
| `Memory` | -1 | Memory allocation failed |
| `InvalidArgs` | -2 | Invalid arguments provided |
| `NotFound` | -3 | Key or resource not found |
| `Io` | -4 | I/O error occurred |
| `Corruption` | -5 | Data corruption detected |
| `Exists` | -6 | Resource already exists |
| `Conflict` | -7 | Another transaction committed a conflicting write first; retry the transaction |
| `TooLarge` | -8 | A value does not fit the space that has to hold it |
| `MemoryLimit` | -9 | Memory limit exceeded |
| `InvalidDb` | -10 | Invalid database handle, or the database is closing |
| `Unknown` | -11 | Unknown error |
| `Locked` | -12 | Transient contention: nothing was written, retry. Never means absence or data loss. Also returned when opening a directory another handle has open. A commit or a prepare that returns it behind a backup has ended its transaction, so the whole transaction is retried, while `CommitPrepared` leaves the transaction prepared |
| `Readonly` | -13 | Read-only database; defined by TidesDB 10 but not returned by any operation |
| `TxnExpired` | -14 | The transaction outlived its timeout and was aborted |
| `NoSpace` | -15 | The device or filesystem is out of space; retrying succeeds once space is freed |
| `TxnAborted` | -16 | The transaction was aborted from another thread with `RequestAbort` |
| `TooOld` | -17 | The requested point in time is no longer reconstructable |
| `RootExecution` | -18 | The database was opened by a process running as root, refused on POSIX systems |

## Complete Example

```csharp
using System.Text;
using TidesDB;

var config = new Config
{
    DbPath = "./example_db",
    LogLevel = LogLevel.Warn,
    MemtableSyncMode = SyncMode.Interval,
    MemtableSyncIntervalUs = 100_000
};
using var db = TidesDb.Open(config);

var algorithm = Library.IsCompressionAvailable(CompressionAlgorithm.Lz4)
    ? CompressionAlgorithm.Lz4
    : CompressionAlgorithm.None;
db.CreateColumnFamily("users", new ColumnFamilyConfig
{
    CompressionAlgorithm = algorithm,
    BloomFpr = 0.01
});
var cf = db.GetColumnFamily("users")!;

// write
using (var txn = db.BeginTransaction())
{
    txn.Put(cf, "user:1"u8, "Alice"u8);
    txn.Put(cf, "user:2"u8, "Bob"u8);
    txn.Put(cf, "session:abc"u8, "temp"u8, TimeSpan.FromSeconds(30));
    txn.Commit();
}

// read and scan
using (var txn = db.BeginTransaction(IsolationLevel.RepeatableRead))
{
    Console.WriteLine($"user:1 = {Encoding.UTF8.GetString(txn.Get(cf, "user:1"u8)!)}");

    using var iter = txn.NewIterator(cf);
    iter.Seek("user:"u8);
    while (iter.Valid())
    {
        var (key, value) = iter.KeyValue();
        if (!key.AsSpan().StartsWith("user:"u8)) break;
        Console.WriteLine($"  {Encoding.UTF8.GetString(key)} = {Encoding.UTF8.GetString(value)}");
        iter.Next();
    }
}

// maintenance and stats
db.FlushMemtable();
var stats = cf.GetStats();
Console.WriteLine($"levels: {stats.NumLevels}, keys: {stats.TotalKeys}");
Console.WriteLine($"commits: {db.GetDbStats().TxnCommits}");
```

## Thread Safety

| Type | Shared between threads | Notes |
|------|------------------------|-------|
| `TidesDb` | yes | Any thread may begin transactions, manage column families and read statistics. Do not dispose it while another thread is inside a call on it |
| `ColumnFamily` | yes | A handle can be used from any thread until the column family is dropped |
| `Snapshot` | yes | Many threads may begin transactions at one snapshot |
| `Transaction` | no | Use from one thread at a time; `RequestAbort` is the one call that may come from another thread |
| `Iterator` | no | Use on the thread that owns its transaction |

```csharp
using var db = TidesDb.Open(Config.Default("./mydb"));
db.CreateColumnFamily("my_cf");
var cf = db.GetColumnFamily("my_cf")!;

Parallel.For(0, 4, t =>
{
    for (int i = 0; i < 100; i++)
    {
        using var txn = db.BeginTransaction();
        txn.Put(cf, Encoding.UTF8.GetBytes($"t{t}-{i}"), "v"u8);
        txn.Commit();
    }
});
```

## Utility Functions

| Member | Description |
|--------|-------------|
| `Library.TidesDbVersion` | The TidesDB release the binding is written against (`"10.3.0"`) |
| `Library.RaiseOpenFileLimit(long desired)` | See [Open File Limit](#open-file-limit) |
| `Library.IsCompressionAvailable(CompressionAlgorithm)` | Whether the loaded library can use a codec |
| `Library.StrError(ErrorCode)` | The native library's short description of a result code |
| `Library.StallReasonName(StallReason)` | Stable short name of a stall reason |
| `Library.IoClassName(IoClass)` | Stable short name of an I/O class |

## Testing

The tests need the TidesDB 10.3.0 shared library. Point the loader at it when another version is installed in a system path:

```bash
# Run all tests
LD_LIBRARY_PATH=/path/to/tidesdb/lib dotnet test

# Run one test class
dotnet test --filter "FullyQualifiedName~TransactionTests"

# Release build
dotnet test --configuration Release

# Log native library resolution
TIDESDB_DEBUG=1 dotnet test
```

`LayoutTests` checks every mirrored struct's size and field offsets against the C header, and `FfiCoverageTests.LoadedLibrary_ExportsTheTargetedApi` fails if the loaded library predates TidesDB 10.3.0. Test databases are created under the system temp directory, which `TMPDIR` overrides on Linux and macOS.

## Building from Source

```bash
git clone https://github.com/tidesdb/tidesdb-cs.git
cd tidesdb-cs
dotnet build --configuration Release
dotnet pack src/TidesDB/TidesDB.csproj --configuration Release
```
