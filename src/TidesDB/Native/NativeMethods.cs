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

// Declarations for every function in tidesdb/db.h, in the order the header lists them. Enums are
// passed as int, time_t as long (the binding targets 64-bit processes, where time_t is 64 bits),
// and C long as CLong so its width follows the platform.
internal static partial class NativeMethods
{
    private const string LibraryName = "libtidesdb";

    // Capabilities and error text
    [LibraryImport(LibraryName, EntryPoint = "tidesdb_compression_available")]
    internal static partial int tidesdb_compression_available(int type);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_strerror")]
    internal static partial nint tidesdb_strerror(int code);

    // Defaults
    [LibraryImport(LibraryName, EntryPoint = "tidesdb_default_column_family_config")]
    internal static partial NativeColumnFamilyConfig tidesdb_default_column_family_config();

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_default_config")]
    internal static partial NativeConfig tidesdb_default_config();

    // Process limits
    [LibraryImport(LibraryName, EntryPoint = "tidesdb_raise_open_file_limit")]
    internal static partial CLong tidesdb_raise_open_file_limit(CLong desired);

    // Database lifecycle
    [LibraryImport(LibraryName, EntryPoint = "tidesdb_open")]
    internal static partial int tidesdb_open(ref NativeConfig config, out nint db);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_close")]
    internal static partial int tidesdb_close(nint db);

    // Column families
    [LibraryImport(LibraryName, EntryPoint = "tidesdb_create_column_family", StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int tidesdb_create_column_family(nint db, string name, ref NativeColumnFamilyConfig config);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_drop_column_family", StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int tidesdb_drop_column_family(nint db, string name);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_rename_column_family", StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int tidesdb_rename_column_family(nint db, string oldName, string newName);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_clone_column_family", StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int tidesdb_clone_column_family(nint db, string sourceName, string destName);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_get_column_family", StringMarshalling = StringMarshalling.Utf8)]
    internal static partial nint tidesdb_get_column_family(nint db, string name);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_list_column_families")]
    internal static partial int tidesdb_list_column_families(nint db, out nint names, out int count);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_cf_update_runtime_config")]
    internal static partial int tidesdb_cf_update_runtime_config(nint db, nint cf, ref NativeColumnFamilyConfig config, int persistToDisk);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_cf_set_commit_hook")]
    internal static partial int tidesdb_cf_set_commit_hook(nint db, nint cf, nint fn, nint ctx);

    // Transactions
    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_begin")]
    internal static partial int tidesdb_txn_begin(nint db, out nint txn);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_begin_with_isolation")]
    internal static partial int tidesdb_txn_begin_with_isolation(nint db, int isolation, out nint txn);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_snapshot_create")]
    internal static partial int tidesdb_snapshot_create(nint db, out nint snapshot);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_snapshot_release")]
    internal static partial void tidesdb_snapshot_release(nint snapshot);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_snapshot_seq")]
    internal static partial ulong tidesdb_snapshot_seq(nint snapshot);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_begin_at_snapshot")]
    internal static partial int tidesdb_txn_begin_at_snapshot(nint db, nint snapshot, out nint txn);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_begin_at_seq")]
    internal static partial int tidesdb_txn_begin_at_seq(nint db, ulong seq, out nint txn);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_oldest_readable_seq")]
    internal static partial ulong tidesdb_oldest_readable_seq(nint db);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_begin_cf")]
    internal static partial int tidesdb_txn_begin_cf(nint db, nint cf, out nint txn);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_put")]
    internal static unsafe partial int tidesdb_txn_put(nint txn, nint cf, byte* key, nuint keySize, byte* value, nuint valueSize, long ttl);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_get")]
    internal static unsafe partial int tidesdb_txn_get(nint txn, nint cf, byte* key, nuint keySize, out nint value, out nuint valueSize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_get_ttl")]
    internal static unsafe partial int tidesdb_txn_get_ttl(nint txn, nint cf, byte* key, nuint keySize, out long ttl);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_get_latest")]
    internal static unsafe partial int tidesdb_txn_get_latest(nint txn, nint cf, byte* key, nuint keySize, out nint value, out nuint valueSize, out ulong seq);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_set_write_base")]
    internal static unsafe partial int tidesdb_txn_set_write_base(nint txn, nint cf, byte* key, nuint keySize, ulong baseSeq);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_get_notrack")]
    internal static unsafe partial int tidesdb_txn_get_notrack(nint txn, nint cf, byte* key, nuint keySize, out nint value, out nuint valueSize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_read_snapshot")]
    internal static partial ulong tidesdb_txn_read_snapshot(nint txn);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_contains")]
    internal static unsafe partial int tidesdb_txn_contains(nint txn, nint cf, byte* key, nuint keySize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_delete_range")]
    internal static unsafe partial int tidesdb_txn_delete_range(nint txn, nint cf, byte* lo, nuint loSize, byte* hi, nuint hiSize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_delete_prefix")]
    internal static unsafe partial int tidesdb_txn_delete_prefix(nint txn, nint cf, byte* prefix, nuint prefixSize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_delete")]
    internal static unsafe partial int tidesdb_txn_delete(nint txn, nint cf, byte* key, nuint keySize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_single_delete")]
    internal static unsafe partial int tidesdb_txn_single_delete(nint txn, nint cf, byte* key, nuint keySize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_commit")]
    internal static partial int tidesdb_txn_commit(nint txn);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_rollback")]
    internal static partial int tidesdb_txn_rollback(nint txn);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_set_timeout")]
    internal static partial int tidesdb_txn_set_timeout(nint txn, long seconds);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_request_abort")]
    internal static partial void tidesdb_txn_request_abort(nint txn);

    // Two-phase commit
    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_prepare")]
    internal static unsafe partial int tidesdb_txn_prepare(nint txn, byte* xid, nuint xidSize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_commit_prepared")]
    internal static partial int tidesdb_txn_commit_prepared(nint txn);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_rollback_prepared")]
    internal static partial int tidesdb_txn_rollback_prepared(nint txn);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_recover_prepared")]
    internal static unsafe partial int tidesdb_recover_prepared(nint db, NativePreparedTxn* output, int max, out int count);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_state")]
    internal static partial int tidesdb_txn_state(nint txn, out int state);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_reset")]
    internal static partial int tidesdb_txn_reset(nint txn, int isolation);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_free")]
    internal static partial void tidesdb_txn_free(nint txn);

    // Savepoints
    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_savepoint", StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int tidesdb_txn_savepoint(nint txn, string name);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_rollback_to_savepoint", StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int tidesdb_txn_rollback_to_savepoint(nint txn, string name);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_txn_release_savepoint", StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int tidesdb_txn_release_savepoint(nint txn, string name);

    // Iterators
    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_new")]
    internal static partial int tidesdb_iter_new(nint txn, nint cf, out nint iter);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_new_range")]
    internal static unsafe partial int tidesdb_iter_new_range(nint txn, nint cf, byte* lower, nuint lowerSize, byte* upper, nuint upperSize, out nint iter);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_seek")]
    internal static unsafe partial int tidesdb_iter_seek(nint iter, byte* key, nuint keySize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_seek_for_prev")]
    internal static unsafe partial int tidesdb_iter_seek_for_prev(nint iter, byte* key, nuint keySize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_seek_to_first")]
    internal static partial int tidesdb_iter_seek_to_first(nint iter);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_seek_to_last")]
    internal static partial int tidesdb_iter_seek_to_last(nint iter);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_next")]
    internal static partial int tidesdb_iter_next(nint iter);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_prev")]
    internal static partial int tidesdb_iter_prev(nint iter);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_valid")]
    internal static partial int tidesdb_iter_valid(nint iter);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_key")]
    internal static partial int tidesdb_iter_key(nint iter, out nint key, out nuint keySize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_value")]
    internal static partial int tidesdb_iter_value(nint iter, out nint value, out nuint valueSize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_ttl")]
    internal static partial int tidesdb_iter_ttl(nint iter, out long ttl);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_key_value")]
    internal static partial int tidesdb_iter_key_value(nint iter, out nint key, out nuint keySize, out nint value, out nuint valueSize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_iter_free")]
    internal static partial void tidesdb_iter_free(nint iter);

    // Maintenance
    [LibraryImport(LibraryName, EntryPoint = "tidesdb_compact")]
    internal static partial int tidesdb_compact(nint db, nint cf);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_compact_range")]
    internal static unsafe partial int tidesdb_compact_range(nint db, nint cf, byte* startKey, nuint startKeySize, byte* endKey, nuint endKeySize);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_flush_memtable")]
    internal static partial int tidesdb_flush_memtable(nint db);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_is_flushing")]
    internal static partial int tidesdb_is_flushing(nint db);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_is_compacting")]
    internal static partial int tidesdb_is_compacting(nint cf);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_sync_wal")]
    internal static partial int tidesdb_sync_wal(nint db);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_backup", StringMarshalling = StringMarshalling.Utf8)]
    internal static partial int tidesdb_backup(nint db, string dir);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_checkpoint")]
    internal static partial int tidesdb_checkpoint(nint db);

    // Statistics
    [LibraryImport(LibraryName, EntryPoint = "tidesdb_get_cf_stats")]
    internal static partial int tidesdb_get_cf_stats(nint cf, ref NativeCfStats stats);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_cf_estimate_cardinality")]
    internal static partial int tidesdb_cf_estimate_cardinality(nint cf, out ulong estimate);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_get_db_stats")]
    internal static partial int tidesdb_get_db_stats(nint db, ref NativeDbStats stats);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_get_klog_encoding_stats")]
    internal static unsafe partial int tidesdb_get_klog_encoding_stats(nint db, NativeEncodingStats* output, nuint max, out nuint count);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_get_vlog_encoding_stats")]
    internal static unsafe partial int tidesdb_get_vlog_encoding_stats(nint db, NativeEncodingStats* output, nuint max, out nuint count);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_get_cache_stats")]
    internal static partial int tidesdb_get_cache_stats(nint db, ref NativeCacheStats stats);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_stall_reason_name")]
    internal static partial nint tidesdb_stall_reason_name(int reason);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_get_stall_stats")]
    internal static partial int tidesdb_get_stall_stats(nint db, ref NativeStallStats stats);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_io_class_name")]
    internal static partial nint tidesdb_io_class_name(int cls);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_get_io_stats")]
    internal static partial int tidesdb_get_io_stats(nint db, ref NativeIoStats stats);

    [LibraryImport(LibraryName, EntryPoint = "tidesdb_range_stats")]
    internal static unsafe partial int tidesdb_range_stats(nint db, nint cf, byte* keyA, nuint keyASize, byte* keyB, nuint keyBSize, out NativeRangeStats stats);

    // Memory
    [LibraryImport(LibraryName, EntryPoint = "tidesdb_free")]
    internal static partial void tidesdb_free(nint ptr);
}
