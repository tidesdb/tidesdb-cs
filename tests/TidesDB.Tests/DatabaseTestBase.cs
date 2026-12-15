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

using System.Text;

namespace TidesDB.Tests;

/// <summary>
/// Opens a database in a fresh directory under the temp path and removes it afterwards.
/// </summary>
public abstract class DatabaseTestBase : IDisposable
{
    protected readonly string TestDbPath;
    private readonly List<string> _extraDirs = new();
    protected TidesDb? Db;

    protected DatabaseTestBase()
    {
        TestDbPath = NewTempPath("db");
    }

    protected string NewTempPath(string tag)
    {
        var path = Path.Combine(Path.GetTempPath(), $"tidesdb_{tag}_{Guid.NewGuid()}");
        _extraDirs.Add(path);
        return path;
    }

    protected TidesDb OpenDatabase(Config? config = null)
    {
        Db = TidesDb.Open(config ?? new Config { DbPath = TestDbPath, LogLevel = LogLevel.Warn });
        return Db;
    }

    protected ColumnFamily CreateCf(TidesDb db, string name, ColumnFamilyConfig? config = null)
    {
        db.CreateColumnFamily(name, config);
        return db.GetColumnFamily(name)!;
    }

    protected static byte[] B(string s) => Encoding.UTF8.GetBytes(s);

    protected static string S(byte[]? b) => b is null ? "<null>" : Encoding.UTF8.GetString(b);

    protected static void PutAll(TidesDb db, ColumnFamily cf, params (string Key, string Value)[] pairs)
    {
        using var txn = db.BeginTransaction();
        foreach (var (key, value) in pairs)
        {
            txn.Put(cf, B(key), B(value));
        }
        txn.Commit();
    }

    protected static void WaitForFlush(TidesDb db)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (db.IsFlushing() && DateTime.UtcNow < deadline)
        {
            Thread.Sleep(20);
        }
    }

    /// <summary>
    /// Runs an action, retrying it while it reports the transient Locked code, which a background
    /// compaction holding the column family's claim produces.
    /// </summary>
    internal static void RetryWhileLocked(Action action)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (true)
        {
            try
            {
                action();
                return;
            }
            catch (TidesDBException e) when (e.IsRetryable && DateTime.UtcNow < deadline)
            {
                Thread.Sleep(20);
            }
        }
    }

    public void Dispose()
    {
        Db?.Dispose();
        foreach (var dir in _extraDirs)
        {
            if (Directory.Exists(dir))
            {
                Directory.Delete(dir, true);
            }
        }
        GC.SuppressFinalize(this);
    }
}
