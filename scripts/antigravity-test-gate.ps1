$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot
try {
    $rawInput = ""
    if ([Console]::IsInputRedirected) {
        $rawInput = [Console]::In.ReadToEnd()
    }

    $convId = "default"
    if (-not [string]::IsNullOrWhiteSpace($rawInput)) {
        try {
            $parsed = $rawInput | ConvertFrom-Json
            if ($parsed.conversationId) {
                $convId = ($parsed.conversationId -replace '[^a-zA-Z0-9_-]', '')
            }
        } catch {
            $convId = "default"
        }
    }

    $counterFile = Join-Path $env:TEMP "ag-gate-$convId.count"
    $maxRetries = 3

    $prevEap = $ErrorActionPreference
    try {
        $ErrorActionPreference = "Continue"
        $statusLines = git status --porcelain -uall 2>$null
        $gitExitCode = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevEap
    }
    if ($gitExitCode -ne 0 -or -not $statusLines) {
        exit 0
    }

    $changedServices = New-Object System.Collections.Generic.HashSet[string]
    foreach ($line in $statusLines) {
        if ($line.Length -lt 4) { continue }
        $pathPart = $line.Substring(3).Trim().Trim('"')
        if ($pathPart -match ' -> (.+)$') {
            $pathPart = $Matches[1].Trim().Trim('"')
        }
        if ($pathPart -match '^services/([^/]+)/') {
            [void]$changedServices.Add($Matches[1])
        }
    }

    if ($changedServices.Count -eq 0) {
        exit 0
    }

    $failed = @()
    $failureDetails = @()
    foreach ($service in $changedServices) {
        $serviceDir = Join-Path (Join-Path $repoRoot "services") $service
        $mvnwCmd = Join-Path $serviceDir "mvnw.cmd"
        if (Test-Path $mvnwCmd) {
            Push-Location $serviceDir
            $prevEap = $ErrorActionPreference
            try {
                $ErrorActionPreference = "Continue"
                $output = & .\mvnw.cmd test -q 2>&1
                $mvnExitCode = $LASTEXITCODE
            } finally {
                $ErrorActionPreference = $prevEap
                Pop-Location
            }
            if ($mvnExitCode -ne 0) {
                $failed += $service
                $lines = @($output | ForEach-Object { $_.ToString() } | Where-Object { -not [string]::IsNullOrWhiteSpace($_) } | Select-Object -Last 20)
                if ($lines.Count -gt 0) {
                    $failureDetails += ("[$service]`n" + ($lines -join "`n"))
                } else {
                    $failureDetails += "[$service] (exit code $mvnExitCode, no output)"
                }
            }
        }
    }

    if ($failed.Count -eq 0) {
        if (Test-Path $counterFile) { Remove-Item $counterFile -Force }
        exit 0
    }

    $count = 0
    if (Test-Path $counterFile) {
        $count = [int](Get-Content $counterFile -Raw).Trim()
    }
    $count++
    Set-Content -Path $counterFile -Value $count -NoNewline

    $failedList = $failed -join ", "
    if ($count -ge $maxRetries) {
        Remove-Item $counterFile -Force
        [Console]::Error.WriteLine("antigravity-test-gate: giving up after $maxRetries failed attempts; unit tests are STILL failing in: $failedList")
        exit 0
    }

    $excerpt = ($failureDetails -join "`n`n")
    if ($excerpt.Length -gt 1500) {
        $excerpt = $excerpt.Substring($excerpt.Length - 1500)
    }

    $response = @{
        decision = "continue"
        reason   = "Unit tests failed in service(s): $failedList (attempt $count/$maxRetries). Fix the root cause without weakening tests.`n$excerpt"
    } | ConvertTo-Json -Compress

    Write-Output $response
} finally {
    Pop-Location
}
