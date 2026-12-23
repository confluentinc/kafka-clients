# Temporary: prints the agent's load every 5 s, and the busiest threads of the Kafka test server.
param([string] $Out, [string] $Jcmd)
$ErrorActionPreference = 'Continue'
$counters = '\Processor(_Total)\% Processor Time', '\Memory\Available MBytes', '\Memory\Pages/sec', '\Memory\% Committed Bytes In Use',
    '\PhysicalDisk(_Total)\Avg. Disk Queue Length', '\PhysicalDisk(_Total)\Disk Writes/sec', '\PhysicalDisk(_Total)\Avg. Disk sec/Write', '\System\Processor Queue Length', '\System\Context Switches/sec'
$last = @{}; $lastThreads = @{}; $n = 0
while ($true) {
    $c = (Get-Counter -Counter $counters -ErrorAction SilentlyContinue).CounterSamples | ForEach-Object { ($_.Path -split '\\')[-1] + '=' + [math]::Round($_.CookedValue, 3) }
    $top = Get-Process | Where-Object { $_.CPU } | ForEach-Object {
        $d = $_.CPU - [double]$last[$_.Id]; $last[$_.Id] = $_.CPU
        [pscustomobject]@{ D = $d; S = ('{0}:{1:n1}s/{2}MB/{3}thr' -f $_.Name, $d, [int]($_.WorkingSet64 / 1MB), $_.Threads.Count) }
    } | Sort-Object D -Descending | Select-Object -First 6 | ForEach-Object { $_.S }
    Add-Content $Out ("SAMPLE {0:HH:mm:ss} {1} | {2}" -f (Get-Date), ($c -join ' '), ($top -join ' '))
    $java = Get-Process java -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($java -and ($n++ % 3) -eq 0) {
        $rows = & $Jcmd $java.Id Thread.print 2>$null | ForEach-Object {
            if ($_ -match '^"(?<n>.*?)".* cpu=(?<c>[\d.]+)ms') {
                $k = $Matches.n; $v = [double]$Matches.c; $d = $v - [double]$lastThreads[$k]; $lastThreads[$k] = $v
                [pscustomobject]@{ N = $k; D = $d }
            }
        } | Sort-Object D -Descending | Select-Object -First 10 | ForEach-Object { '{0}={1:n0}ms' -f $_.N, $_.D }
        Add-Content $Out ('THREADS ' + ($rows -join ' ; '))
    }
    Start-Sleep -Seconds 4
}
