$ErrorActionPreference = "Stop"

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

$statusLines = git status --porcelain -uall 2>$null
if (-not $statusLines) {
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
foreach ($service in $changedServices) {
    $serviceDir = Join-Path "services" $service
    $mvnwCmd = Join-Path $serviceDir "mvnw.cmd"
    if (Test-Path $mvnwCmd) {
        Push-Location $serviceDir
        try {
            & .\mvnw.cmd test -q *> $null
            if ($LASTEXITCODE -ne 0) {
                $failed += $service
            }
        } finally {
            Pop-Location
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

if ($count -ge $maxRetries) {
    Remove-Item $counterFile -Force
    exit 0
}

$failedList = $failed -join ", "
$response = @{
    decision = "continue"
    reason   = "Unit tests failed in service(s): $failedList (attempt $count/$maxRetries). Run .\mvnw.cmd test inside the failing service directory, inspect the failure, and fix the code without weakening tests."
} | ConvertTo-Json -Compress

Write-Output $response