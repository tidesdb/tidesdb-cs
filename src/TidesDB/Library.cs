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
/// Process-wide TidesDB helpers that need no open database.
/// </summary>
public static class Library
{
    /// <summary>
    /// The TidesDB release this binding is written against.
    /// </summary>
    public const string TidesDbVersion = "10.3.0";

    /// <summary>
    /// Raises this process's open-file ceiling toward <paramref name="desired"/> descriptors so a
    /// database can keep more SSTables open. Call it before <see cref="TidesDb.Open"/>, which lowers
    /// <see cref="Config.MaxOpenSstables"/> to fit the ceiling it finds. TidesDB never raises the
    /// limit on its own. A failed or partial raise is not an error.
    /// </summary>
    /// <param name="desired">Target descriptor count; values &lt;= 0 just report the current ceiling.</param>
    /// <returns>The open-file ceiling in effect after the attempt.</returns>
    public static long RaiseOpenFileLimit(long desired)
    {
        return NativeMethods.tidesdb_raise_open_file_limit(new CLong(checked((nint)desired))).Value;
    }

    /// <summary>
    /// Reports whether the loaded native library can compress and decompress with an algorithm.
    /// <see cref="CompressionAlgorithm.None"/> is always available; the rest depend on how the
    /// library was built.
    /// </summary>
    /// <param name="algorithm">The compression algorithm to query.</param>
    /// <returns>True if the algorithm can be used in this build.</returns>
    public static bool IsCompressionAvailable(CompressionAlgorithm algorithm)
    {
        return NativeMethods.tidesdb_compression_available((int)algorithm) == 1;
    }

    /// <summary>
    /// The native library's short description of a result code. An unrecognised code describes
    /// itself as unknown rather than failing.
    /// </summary>
    /// <param name="code">Any error code.</param>
    /// <returns>The description.</returns>
    public static string StrError(ErrorCode code)
    {
        return NativeBuffer.StaticString(NativeMethods.tidesdb_strerror((int)code));
    }

    /// <summary>
    /// The library's stable short name for a stall reason, for logging and table labels.
    /// </summary>
    /// <param name="reason">The stall reason.</param>
    /// <returns>The name, or "unknown" for a value outside the enum.</returns>
    public static string StallReasonName(StallReason reason)
    {
        return NativeBuffer.StaticString(NativeMethods.tidesdb_stall_reason_name((int)reason));
    }

    /// <summary>
    /// The library's stable short name for an I/O class, for logging and table labels.
    /// </summary>
    /// <param name="ioClass">The I/O class.</param>
    /// <returns>The name, or "unknown" for a value outside the enum.</returns>
    public static string IoClassName(IoClass ioClass)
    {
        return NativeBuffer.StaticString(NativeMethods.tidesdb_io_class_name((int)ioClass));
    }
}
