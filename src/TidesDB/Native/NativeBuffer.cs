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

/// <summary>
/// Copies buffers the native library hands to the caller into managed arrays.
/// </summary>
internal static class NativeBuffer
{
    /// <summary>
    /// Copies a buffer the library allocated for the caller and frees it with tidesdb_free.
    /// </summary>
    internal static byte[] Take(nint ptr, nuint size)
    {
        var bytes = Copy(ptr, size);
        if (ptr != nint.Zero)
        {
            NativeMethods.tidesdb_free(ptr);
        }
        return bytes;
    }

    /// <summary>
    /// Copies a borrowed buffer, treating a null pointer or a zero size as empty.
    /// </summary>
    internal static byte[] Copy(nint ptr, nuint size)
    {
        if (ptr == nint.Zero || size == 0)
        {
            return [];
        }
        var bytes = new byte[checked((int)size)];
        Marshal.Copy(ptr, bytes, 0, bytes.Length);
        return bytes;
    }

    /// <summary>
    /// Reads a static string the library owns, such as an error description.
    /// </summary>
    internal static string StaticString(nint ptr) => Marshal.PtrToStringUTF8(ptr) ?? "";
}
