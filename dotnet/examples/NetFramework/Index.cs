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
/// The index of the C# index and range syntax (<c>^1</c>, <c>args[1..]</c>), which .NET Framework does not
/// have. Compiled into the examples' net462 build only (examples/Directory.Build.props).
/// </summary>
internal readonly struct Index : IEquatable<Index>
{
    private readonly int _value;

    public Index(int value, bool fromEnd = false)
    {
        if (value < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(value), "value must be non-negative");
        }

        _value = fromEnd ? ~value : value;
    }

    public static Index Start => new Index(0);

    public static Index End => new Index(0, fromEnd: true);

    public bool IsFromEnd => _value < 0;

    public int Value => _value < 0 ? ~_value : _value;

    public static Index FromStart(int value)
    {
        return new Index(value);
    }

    public static Index FromEnd(int value)
    {
        return new Index(value, fromEnd: true);
    }

    public static implicit operator Index(int value)
    {
        return FromStart(value);
    }

    /// <summary>The offset from the start of a collection of <paramref name="length"/> items.</summary>
    public int GetOffset(int length)
    {
        return IsFromEnd ? length - Value : Value;
    }

    public bool Equals(Index other)
    {
        return _value == other._value;
    }

    public override bool Equals(object? obj)
    {
        return obj is Index other && Equals(other);
    }

    public override int GetHashCode()
    {
        return _value;
    }

    public override string ToString()
    {
        return IsFromEnd ? "^" + Value : Value.ToString(Globalization.CultureInfo.InvariantCulture);
    }
}
