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
/// The marker type of <c>init</c> accessors, which records use; .NET Framework does not have it. Compiled
/// into the examples' net462 build only (examples/Directory.Build.props).
/// </summary>
internal static class IsExternalInit
{
}
