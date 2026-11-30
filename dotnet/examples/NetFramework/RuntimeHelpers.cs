// Copyright 2026 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

namespace System.Runtime.CompilerServices;

/// <summary>
/// <c>GetSubArray</c>, which the compiler calls to slice an array (<c>args[1..]</c>); .NET Framework's
/// <c>RuntimeHelpers</c> does not have it. The compiler takes this type over .NET Framework's, so it holds
/// only what the examples need. Compiled into the examples' net462 build only
/// (examples/Directory.Build.props).
/// </summary>
internal static class RuntimeHelpers
{
    public static T[] GetSubArray<T>(T[] array, Range range)
    {
        (int offset, int length) = range.GetOffsetAndLength(array.Length);
        T[] result = new T[length];
        Array.Copy(array, offset, result, 0, length);
        return result;
    }
}
