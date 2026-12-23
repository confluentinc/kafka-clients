#
# Copyright 2026 Confluent Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
#
# The "verify-dotnet (Windows ...)" jobs of semaphore.yml. Each runs one suite in one platform's
# process, the platforms of the Confluent.Kafka package being win-x64 and win-x86, and first builds
# the native library of that platform with build-dotnet-native.ps1 (its debug all-features build,
# the one the Linux and macOS binding tests link; the package's native blocks build the release one).
#
# The unit test suites drive the mock clients:
#   net462          the unit tests on .NET Framework
#   net10.0         the unit tests on .NET 10; it also builds the whole .NET solution, so every
#                   project compiles on Windows
#   netstandard2.0  the unit tests on .NET 10 against the library's netstandard2.0 build
#                   (Confluent.Kafka.UnitTests.NetStandard)
# The others run on x64 only:
#   aot             the Native AOT check
#   integration     the solution's Confluent.Kafka.IntegrationTests
#   multilanguage   the .NET arms of the Rust multilanguage suite; the native Rust arms do not run
#                   on Windows
# The last two run over PLAINTEXT against Kafka clusters in the Kafka test server
# (tools/kafka-test-server), a Java program.
#
# On a pull request the tests run through the test selection, as in the Linux and macOS jobs:
# only the tests that the selection in the committed test-selection/ folder made for exactly this
# working tree selects in its dotnet.solution and dotnet.grpc sections
# (rust/xtask/src/test_selection.rs); otherwise every test runs. The Native AOT check always runs.
# The selection tasks run in xtask's test-selection binary, which builds on Windows, where xtask
# itself does not.
#
# Usage: .\.semaphore\verify-dotnet-windows.ps1 -Platform x64|x86 -Suite <suite>

param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('x64', 'x86')]
    [string] $Platform,
    [Parameter(Mandatory = $true)]
    [ValidateSet('net462', 'net10.0', 'netstandard2.0', 'aot', 'integration', 'multilanguage')]
    [string] $Suite
)

. (Join-Path $PSScriptRoot 'windows-tools.ps1')

if ($Platform -eq 'x86' -and $Suite -in 'aot', 'integration', 'multilanguage') {
    throw "The $Suite suite runs on x64 only"
}

$triple = $WindowsTriples[$Platform]
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path

# On a build of master or of a release branch the debug builds use the release build's opt-level,
# as in the Linux and macOS jobs (.semaphore/job-start.sh).
if ($env:SEMAPHORE_GIT_REF_TYPE -eq 'branch' -and
    ($env:SEMAPHORE_GIT_BRANCH -ceq 'master' -or $env:SEMAPHORE_GIT_BRANCH -cmatch '^[0-9]+\.[0-9]+\.x$')) {
    $env:CARGO_PROFILE_DEV_OPT_LEVEL = '3'
    $env:CARGO_PROFILE_TEST_OPT_LEVEL = '3'
    Write-Output "A $env:SEMAPHORE_GIT_BRANCH build: the debug builds use opt-level 3, as the release build does"
}

$native = Join-Path $ToolsDir "native-$Platform"
Remove-Item -Recurse -Force $native -ErrorAction SilentlyContinue
# The debug all-features library, as the Linux and macOS binding tests link.
& (Join-Path $PSScriptRoot 'build-dotnet-native.ps1') -Platform $Platform -OutDir $native -RustProfile debug -RustTests:($Suite -eq 'multilanguage')

Write-Output "== .NET ($Platform)"
$dotnet = Install-DotNet $Platform

# PlatformTarget makes every assembly, the net462 test host's included, run in this platform's
# process; CargoTargetTriple and CargoProfileDir point the library project at the native built above.
$properties = @('-c', 'Release', "-p:PlatformTarget=$Platform", "-p:CargoTargetTriple=$triple", '-p:CargoProfileDir=debug')

# The Native AOT check, as `make -C dotnet test-aot-dotnet` on Linux and macOS: publishes
# dotnet/tools/AotSmoke as a Native AOT executable for win-x64, linked by the agent's Visual Studio C++
# tools, against the library's net10.0 build and against its netstandard2.0 build, the one a .NET 8
# application compiles, and runs both, whatever the test selection selects. It does not run on x86:
# .NET 10's 32-bit Native AOT runtime links only with Visual Studio 2022's C++ tools (with Visual Studio 2019's,
# which the agent has, __dtoul3_legacy, __ltof3 and __ultof3 are unresolved).
if ($Suite -eq 'aot') {
    $builds = @(
        @{ Name = 'net10.0'; Properties = @() },
        @{ Name = 'netstandard2.0'; Properties = @('-p:ConfluentKafkaNetStandard=true') }
    )
    foreach ($build in $builds) {
        Write-Output "== Native AOT check, the library's $($build.Name) build, $Platform"
        $aotOut = Join-Path $ToolsDir "aot-smoke-$Platform-$($build.Name)"
        $publishArgs = @('publish', (Join-Path $repo 'dotnet\tools\AotSmoke\AotSmoke.csproj'), '-c', 'Release', '-f', 'net10.0',
            '--use-current-runtime', "-p:CargoTargetTriple=$triple", '-p:CargoProfileDir=debug', '-o', $aotOut) + $build.Properties
        # The publish replaces the AotSmoke.exe it has just written to the output folder with the
        # native one, and a scanner reading the first can hold it (MSB3061, MSB3021), so the publish
        # is retried, each attempt first removing what an earlier one left there, where it can. A
        # real build error also runs three times before the job fails.
        Invoke-Retry {
            Remove-Item -Recurse -Force $aotOut -ErrorAction SilentlyContinue
            Invoke-Native $dotnet $publishArgs
        }
        Invoke-Native (Join-Path $aotOut 'AotSmoke.exe') @()
    }
    Write-Output "The Native AOT check passed on the library's net10.0 and netstandard2.0 builds ($Platform)"
    return
}

if ($Suite -in 'net462', 'net10.0', 'netstandard2.0') {
    # Some unit tests read the Java sources in the kafka submodule.
    Invoke-Native git @('-C', $repo, 'config', 'core.longpaths', 'true')
    Invoke-Retry { Invoke-Native git @('-C', $repo, 'submodule', 'update', '--init', '--depth=1', 'kafka') }
}

Write-Output "== Test selection ($Platform)"
if ($env:SEMAPHORE_GIT_PR_NUMBER) {
    $env:TEST_SELECTION = 'test-selection'
}
# The selection tasks run in rust\, as `cargo xtask` does: they find the repository from there.
Push-Location (Join-Path $repo 'rust')
try {
    Invoke-Retry { Invoke-Native cargo @('build', '--locked', '--package', 'xtask', '--bin', 'test-selection') }
    $selection = Join-Path $repo 'rust\target\debug\test-selection.exe'
    # What the selection runs and why, at the top of the tests' output.
    Invoke-Native $selection @('show-test-selection')

    # The Kafka test server of the suites that need clusters, built only when the section selects a test.
    $section = if ($Suite -eq 'multilanguage') { 'dotnet.grpc' } else { 'dotnet.solution' }
    if ($Suite -in 'integration', 'multilanguage') {
        Write-Output '== Kafka test server'
        Install-Jdk
        $testServer = Join-Path $repo 'tools\kafka-test-server'
        Invoke-Retry {
            Invoke-Native $selection @('selected-run', '-C', $testServer, '--section', $section, '--',
                (Join-Path $testServer 'gradlew.bat'), '--no-daemon', '--console=plain', 'installDist')
        }
    }

    if ($Suite -eq 'multilanguage') {
        Write-Output "== The .NET arms of the multilanguage suite ($Platform)"
        Invoke-Native $selection (@('selected-run', '-C', $repo, '--section', $section, '--',
                $dotnet, 'build', (Join-Path $repo 'dotnet\grpc-server\Confluent.Kafka.GrpcServer.csproj'),
                '-f', 'net10.0', '-o', (Join-Path $repo 'rust\target\grpc-native\dotnet')) + $properties)
        Get-CimInstance Win32_ComputerSystem | Select-Object NumberOfLogicalProcessors, TotalPhysicalMemory | Format-List | Out-String | Write-Output
        $samples = Join-Path $repo 'rust\target\trial-samples.txt'
        $sampler = Start-Process powershell -PassThru -NoNewWindow -ArgumentList '-NoProfile', '-File', (Join-Path $PSScriptRoot 'trial-sampler.ps1'), '-Out', $samples, '-Jcmd', (Join-Path $env:JAVA_HOME 'bin\jcmd.exe')
        $others = '--skip', '__rust', '--skip', '__grpc_c', '--skip', '__grpc_js', '--skip', '__grpc_python'
        $cargo = '--locked', '--all-features', '--target', $triple, '--test', 'integration', '--'
        $logs = Join-Path $repo 'rust\target\kafka-test-server'
        foreach ($phase in 1..4) {
            $session = if ($phase % 2) { 300 } else { 2000 }
            $env:TRIAL_SESSION_MS = $session
            Get-ChildItem $logs -Filter *.log -ErrorAction SilentlyContinue | Remove-Item -ErrorAction SilentlyContinue
            $env:JAVA_TOOL_OPTIONS = "-Dtestserver.log.level=INFO -Xlog:gc:file=trial-gc-$phase.log:time"
            Add-Content $samples "PHASE $phase session=$session"
            Write-Output "== PHASE $phase session=$session"
            & cargo @('test') @cargo 'acl' 'admin' 'consumer_bounce_test' @others
            Remove-Item Env:JAVA_TOOL_OPTIONS
            $fenced = (Get-ChildItem $logs -Filter *.log | Select-String -Pattern 'Fencing broker' | Measure-Object).Count
            Add-Content $samples "FENCED $phase session=$session count=$fenced"
            $gcLog = Get-ChildItem $repo, (Join-Path $repo 'rust'), $logs, (Join-Path $repo 'tools\kafka-test-server') -Filter "trial-gc-$phase.log" | Select-Object -First 1
            $pauses = Select-String -Path $gcLog.FullName -Pattern 'Pause.* (?<ms>[\d.]+)ms$'
            $sum = ($pauses | ForEach-Object { [double]$_.Matches[0].Groups['ms'].Value } | Measure-Object -Sum -Maximum)
            Add-Content $samples ("GC {0} count={1} total={2:n0}ms max={3:n0}ms" -f $phase, $sum.Count, $sum.Sum, $sum.Maximum)
            $pauses | Sort-Object { -[double]$_.Matches[0].Groups['ms'].Value } | Select-Object -First 6 | ForEach-Object { Add-Content $samples ("GCTOP {0} {1}" -f $phase, $_.Line) }
            $pauses | Select-Object -Last 2 | ForEach-Object { Add-Content $samples ("GCLAST {0} {1}" -f $phase, $_.Line) }
        }
        Stop-Process -Id $sampler.Id
        Write-Output '== SAMPLES'
        Get-Content $samples
        Write-Output "The selected multilanguage tests passed ($Platform)"
        return
    }

    $tests = Join-Path $repo 'dotnet\tests'
    $unitTests = Join-Path $tests 'Confluent.Kafka.UnitTests\Confluent.Kafka.UnitTests.csproj'
    $run = switch ($Suite) {
        'net462' { @{ Project = $unitTests; Tfm = 'net462' } }
        'net10.0' { @{ Project = $unitTests; Tfm = 'net10.0' } }
        # The same tests against the library's netstandard2.0 build, the one a .NET 8 application loads.
        'netstandard2.0' { @{ Project = (Join-Path $tests 'Confluent.Kafka.UnitTests.NetStandard\Confluent.Kafka.UnitTests.NetStandard.csproj'); Tfm = 'net10.0' } }
        'integration' { @{ Project = (Join-Path $tests 'Confluent.Kafka.IntegrationTests\Confluent.Kafka.IntegrationTests.csproj'); Tfm = 'net10.0' } }
    }
    Write-Output "== .NET build ($Platform)"
    $build = if ($Suite -eq 'net10.0') {
        @((Join-Path $repo 'dotnet\Confluent.Kafka.sln'))
    } else {
        @($run.Project, '-f', $run.Tfm)
    }
    Invoke-Native $dotnet (@('build') + $build + $properties)

    Write-Output "== $Suite tests ($Platform)"
    # `{}` is where selected-run puts the --filter of the selected tests, or nothing when every test
    # runs; it runs no test when dotnet.solution selects none.
    Invoke-Native $selection (@('selected-run', '-C', $repo, '--section', $section, '--dotnet', '--',
            $dotnet, 'test', $run.Project, '--no-build', '-f', $run.Tfm,
            '--blame-hang-timeout', '15m', '--blame-hang-dump-type', 'none') + $properties + @('{}'))
    Write-Output "The selected $Suite tests passed ($Platform)"
} catch {
    # The brokers' warnings and errors, which a test that failed because of them does not show.
    Get-ChildItem (Join-Path $repo 'rust\target\kafka-test-server\*.log') -ErrorAction SilentlyContinue | ForEach-Object {
        Write-Output "== The first and last lines of $($_.FullName)"
        Get-Content $_.FullName -TotalCount 200
        Write-Output '...'
        Get-Content $_.FullName -Tail 2000
    }
    throw
} finally {
    Pop-Location
}
