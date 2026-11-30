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

namespace System;

/// <summary>
/// The range of the C# range syntax (<c>args[1..]</c>, <c>text[..separator]</c>), which .NET Framework does
/// not have. Compiled into the examples' net462 build only (examples/Directory.Build.props).
/// </summary>
internal readonly struct Range : IEquatable<Range>
{
    public Range(Index start, Index end)
    {
        Start = start;
        End = end;
    }

    public Index Start { get; }

    public Index End { get; }

    public static Range All => new Range(Index.Start, Index.End);

    public static Range StartAt(Index start)
    {
        return new Range(start, Index.End);
    }

    public static Range EndAt(Index end)
    {
        return new Range(Index.Start, end);
    }

    /// <summary>The offset and length of the range in a collection of <paramref name="length"/> items.</summary>
    public (int Offset, int Length) GetOffsetAndLength(int length)
    {
        int start = Start.GetOffset(length);
        int end = End.GetOffset(length);
        if ((uint)end > (uint)length || (uint)start > (uint)end)
        {
            throw new ArgumentOutOfRangeException(nameof(length));
        }

        return (start, end - start);
    }

    public bool Equals(Range other)
    {
        return Start.Equals(other.Start) && End.Equals(other.End);
    }

    public override bool Equals(object? obj)
    {
        return obj is Range other && Equals(other);
    }

    public override int GetHashCode()
    {
        return (Start.GetHashCode() * 31) + End.GetHashCode();
    }

    public override string ToString()
    {
        return Start + ".." + End;
    }
}
