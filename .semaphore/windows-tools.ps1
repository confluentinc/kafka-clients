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
# The helpers that the Windows scripts of semaphore.yml and release.yml dot-source: running native
# commands, verified downloads, retries, and the .NET, JDK and Rust installs. For Windows
# PowerShell 5.1, the shell of the Windows agents.

$ErrorActionPreference = 'Stop'
# Windows PowerShell's progress bar makes Invoke-WebRequest many times slower.
$ProgressPreference = 'SilentlyContinue'
[Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

# The package's Windows platforms: the Rust target and the RID of each.
$WindowsTriples = @{ x64 = 'x86_64-pc-windows-msvc'; x86 = 'i686-pc-windows-msvc' }
$WindowsRids = @{ x64 = 'win-x64'; x86 = 'win-x86' }

$ToolsDir = Join-Path ([System.IO.Path]::GetTempPath()) 'confluent-kafka-ci'
New-Item -ItemType Directory -Force -Path $ToolsDir | Out-Null

# Runs a native command and fails on a non-zero exit code. Its standard error is not an error:
# git, cargo and dotnet write their progress there.
function Invoke-Native {
    param([string] $Command, [string[]] $Arguments)
    Write-Output "> $Command $($Arguments -join ' ')"
    $saved = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        & $Command @Arguments
    } finally {
        $ErrorActionPreference = $saved
    }
    if ($LASTEXITCODE -ne 0) {
        throw "$Command exited with $LASTEXITCODE"
    }
}

# Runs a script block, and retries it if it fails, for steps that can fail for a moment: a download,
# or a file Windows still holds. Any failure is retried, a lasting one too.
function Invoke-Retry {
    param([scriptblock] $Action)
    $attempts = 3
    $delaySeconds = 30
    for ($attempt = 1; ; $attempt++) {
        try {
            & $Action
            return
        } catch {
            if ($attempt -ge $attempts) {
                throw
            }
            Write-Output "$_; retrying in $delaySeconds seconds (attempt $attempt of $attempts)"
            Start-Sleep -Seconds $delaySeconds
        }
    }
}

function Get-VerifiedDownload {
    param([string] $Uri, [string] $Path, [string] $Sha256)
    Write-Output "Downloading $Uri"
    Invoke-WebRequest -Uri $Uri -OutFile $Path -UseBasicParsing
    $actual = (Get-FileHash -Algorithm SHA256 -Path $Path).Hash
    if ($actual -ne $Sha256.ToUpperInvariant()) {
        throw "$Uri has SHA-256 $actual, not $Sha256"
    }
}

# Installs the .NET 10 SDK for $Platform into a directory of its own, and points this process at it,
# so that dotnet runs in a process of that platform. Returns the path of dotnet.exe. The .NET 10 SDK
# builds every TFM and runs net10.0; net462 runs on the agent's .NET Framework. No .NET 8 runtime:
# nothing targets net8.0, as .NET 8 is out of Microsoft support.
function Install-DotNet {
    param([string] $Platform)
    $root = Join-Path $ToolsDir "dotnet-$Platform"
    $installer = Join-Path $ToolsDir 'dotnet-install.ps1'
    # The output goes to the host, so that the function returns only the path.
    Invoke-Retry { Invoke-WebRequest -Uri 'https://dot.net/v1/dotnet-install.ps1' -OutFile $installer -UseBasicParsing } | Out-Host
    Invoke-Retry { Invoke-Native powershell @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', $installer, '-Channel', '10.0', '-Architecture', $Platform, '-InstallDir', $root) } | Out-Host
    $env:DOTNET_ROOT = $root
    $env:PATH = "$root;$env:PATH"
    $env:DOTNET_MULTILEVEL_LOOKUP = '0'
    $env:DOTNET_CLI_TELEMETRY_OPTOUT = '1'
    $env:DOTNET_NOLOGO = '1'
    $env:DOTNET_SKIP_FIRST_TIME_EXPERIENCE = '1'
    $dotnet = Join-Path $root 'dotnet.exe'
    Invoke-Native $dotnet @('--info') | Out-Host
    return $dotnet
}

# Installs the JDK that builds and runs the Kafka test server (tools/kafka-test-server), and points
# this process at it. A JDK, not a JRE: the server compiles the tests' mock interceptors.
function Install-Jdk {
    $version = '21.0.13.1_2'
    $root = Join-Path $ToolsDir "jdk-$version"
    if (-not (Test-Path $root)) {
        $zip = Join-Path $ToolsDir "jdk-$version.zip"
        Invoke-Retry {
            Get-VerifiedDownload -Path $zip `
                -Uri "https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2/OpenJDK21U-jdk_x64_windows_hotspot_$version.zip" `
                -Sha256 'bbebea1469996b276683c9299c227b294f85c847039c82633218186a4ad4fbf2'
        }
        Expand-Archive -Path $zip -DestinationPath $root -Force
    }
    # The archive holds one directory, named after the version.
    $env:JAVA_HOME = (Get-ChildItem -Directory $root | Select-Object -First 1).FullName
    Invoke-Native (Join-Path $env:JAVA_HOME 'bin\java.exe') @('-version')
}

# Fails unless the rustc on PATH is $Version and has the standard library of $Triple.
function Assert-Rust {
    param([string] $Version, [string] $Triple)
    Invoke-Native rustc @('-vV') | Tee-Object -Variable rustcVersion
    if ($rustcVersion -notcontains "release: $Version") {
        throw "rustc is not version $Version"
    }
    $libDir = & rustc --print target-libdir --target $Triple
    if ($LASTEXITCODE -ne 0) {
        throw "rustc --print target-libdir exited with $LASTEXITCODE"
    }
    if (-not (Test-Path (Join-Path $libDir 'libstd-*.rlib'))) {
        throw "rustc has no standard library of $Triple"
    }
}

# Puts Rust $Version, with the standard library of $Triple, on this process's PATH: from the agent's
# sem-version, or downloaded if that doesn't provide it.
function Install-Rust {
    param([string] $Version, [string] $Triple)
    try {
        Invoke-Native sem-version @('rust', $Version)
        Assert-Rust -Version $Version -Triple $Triple
        return
    } catch {
        Write-Output "No Rust $Version from sem-version ($_); downloading it"
    }
    # The archives are unpacked straight into place, not by rustup, which moves each file after writing
    # it: the move can fail while another process has the file open.
    $root = Join-Path $ToolsDir "rust-$Version"
    New-Item -ItemType Directory -Force -Path $root | Out-Null
    # The checksums come from the same server as the archives; they guard against a corrupt download.
    $manifestUri = "https://static.rust-lang.org/dist/channel-rust-$Version.toml"
    $manifestPath = Join-Path $ToolsDir "channel-rust-$Version.toml"
    Invoke-Retry {
        Invoke-WebRequest -Uri "$manifestUri.sha256" -OutFile "$manifestPath.sha256" -UseBasicParsing
        $manifestSha256 = ((Get-Content "$manifestPath.sha256" -Raw).Trim() -split '\s+')[0]
        Get-VerifiedDownload -Uri $manifestUri -Path $manifestPath -Sha256 $manifestSha256
    }
    $manifest = Get-Content $manifestPath -Raw
    # Build scripts, proc macros and builds without --target are compiled for the agent, so the
    # agent's standard library is needed too.
    $agentTriple = $WindowsTriples['x64']
    $packages = @("rustc.target.$agentTriple", "cargo.target.$agentTriple", "rust-std.target.$agentTriple")
    if ($Triple -ne $agentTriple) {
        $packages += "rust-std.target.$Triple"
    }
    foreach ($package in $packages) {
        $entry = '(?m)^\[pkg\.' + [regex]::Escape($package) + '\]\r?\navailable = true\r?\nurl = "([^"]+)"\r?\nhash = "([0-9a-f]{64})"'
        if ($manifest -notmatch $entry) {
            throw "No archive of $package in $manifestPath"
        }
        $uri, $sha256 = $Matches[1], $Matches[2]
        $archive = Join-Path $ToolsDir ($uri -split '/')[-1]
        Invoke-Retry { Get-VerifiedDownload -Uri $uri -Path $archive -Sha256 $sha256 }
        # Windows' own tar: Git's, which may come first on PATH, reads C: as a host name. The archives
        # share only manifest.in, the installer's file list; without it, none overwrites another's
        # file.
        Invoke-Retry { Invoke-Native (Join-Path $env:SystemRoot 'System32\tar.exe') @('-xzf', $archive, '-C', $root, '--strip-components=2', '--exclude=manifest.in') }
    }
    $env:PATH = (Join-Path $root 'bin') + ";$env:PATH"
    Assert-Rust -Version $Version -Triple $Triple
}
