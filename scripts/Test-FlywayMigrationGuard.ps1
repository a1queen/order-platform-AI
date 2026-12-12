<#
.SYNOPSIS
    Re-runnable verification suite for scripts/flyway-migration-guard.ps1 and .agents/hooks.json.

.DESCRIPTION
    Exercises the Flyway PreToolUse migration guard using sanitized payloads captured from live
    Antigravity IDE tool executions across scenarios (a) through (h), validates .agents/hooks.json,
    and verifies the existing Stop hook (scripts/antigravity-test-gate.ps1) still executes cleanly.
#>

$ErrorActionPreference = "Stop"

$repoRoot = [System.IO.Path]::GetFullPath((Split-Path -Parent $PSScriptRoot)).TrimEnd('\', '/')
$guardScript = Join-Path $PSScriptRoot "flyway-migration-guard.ps1"
$stopHookScript = Join-Path $PSScriptRoot "antigravity-test-gate.ps1"
$hooksJsonPath = Join-Path (Join-Path $repoRoot ".agents") "hooks.json"
$fixtureDir = Join-Path (Join-Path $PSScriptRoot "fixtures") "flyway-guard"

$script:passed = 0
$script:failed = 0

function Invoke-GuardProcess {
    param([string]$StdinText)

    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = "powershell"
    $psi.Arguments = "-NoProfile -ExecutionPolicy Bypass -File `"$guardScript`""
    $psi.WorkingDirectory = $repoRoot
    $psi.RedirectStandardInput = $true
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $psi.UseShellExecute = $false
    $psi.CreateNoWindow = $true

    $proc = New-Object System.Diagnostics.Process
    $proc.StartInfo = $psi
    [void]$proc.Start()

    $proc.StandardInput.Write($StdinText)
    $proc.StandardInput.Close()

    $stdout = $proc.StandardOutput.ReadToEnd()
    $stderr = $proc.StandardError.ReadToEnd()
    $proc.WaitForExit()

    return [PSCustomObject]@{
        ExitCode = $proc.ExitCode
        Stdout   = $stdout.Trim()
        Stderr   = $stderr.Trim()
    }
}

function Load-FixtureTemplate {
    param([string]$FileName)
    $path = Join-Path $fixtureDir $FileName
    $escapedRoot = $repoRoot.Replace('\', '\\')
    $raw = Get-Content -Path $path -Raw
    return ($raw.Replace('{{REPO_ROOT}}', $escapedRoot) | ConvertFrom-Json)
}

function New-EditPayload {
    param(
        [string]$ToolName,
        [string]$TargetFile,
        [string]$Content = "-- SQL test`n"
    )
    $fixtureFile = if ($ToolName -eq "client_create_file") { "captured-client-create-file.json" } else { "captured-client-edit-file.json" }
    $obj = Load-FixtureTemplate -FileName $fixtureFile
    $obj.toolCall.name = $ToolName
    $obj.toolCall.args.target_file = $TargetFile
    $obj.toolCall.args.code_content = $Content
    return ($obj | ConvertTo-Json -Depth 10 -Compress)
}

function New-ShellPayload {
    param(
        [string]$CommandLine,
        [string]$Cwd = $repoRoot
    )
    $obj = Load-FixtureTemplate -FileName "captured-run-command.json"
    $obj.toolCall.args.CommandLine = $CommandLine
    $obj.toolCall.args.Cwd = $Cwd
    return ($obj | ConvertTo-Json -Depth 10 -Compress)
}

function New-CustomToolPayload {
    param(
        [string]$ToolName,
        [hashtable]$ArgsMap
    )
    $payload = [ordered]@{
        toolCall       = [ordered]@{
            name = $ToolName
            args = $ArgsMap
        }
        stepIdx        = 1
        conversationId = "00000000-0000-0000-0000-000000000001"
        workspacePaths = @($repoRoot)
    }
    return ($payload | ConvertTo-Json -Depth 10 -Compress)
}

function Assert-GuardDecision {
    param(
        [string]$Name,
        [string]$Payload,
        [string]$ExpectedDecision,
        [switch]$ExpectStderrWarning
    )

    $res = Invoke-GuardProcess -StdinText $Payload
    $ok = $true
    $detail = ""

    if ($res.ExitCode -ne 0) {
        $ok = $false
        $detail = "expected exit code 0, got $($res.ExitCode)"
    } else {
        try {
            $json = $res.Stdout | ConvertFrom-Json
            if ($json.decision -ne $ExpectedDecision) {
                $ok = $false
                $detail = "expected decision '$ExpectedDecision', got '$($json.decision)' (stdout=$($res.Stdout))"
            } elseif ($ExpectedDecision -eq "deny") {
                if ([string]::IsNullOrWhiteSpace($json.reason) -or $json.reason -notmatch 'V\{N\+1\}|V\d+__') {
                    $ok = $false
                    $detail = "deny reason missing next-migration guidance: $($json.reason)"
                }
            }
        } catch {
            $ok = $false
            $detail = "stdout was not valid JSON: '$($res.Stdout)'"
        }
    }

    if ($ok -and $ExpectStderrWarning -and [string]::IsNullOrWhiteSpace($res.Stderr)) {
        $ok = $false
        $detail = "expected warning on stderr for fail-open scenario, but stderr was empty"
    }

    if ($ok) {
        $script:passed++
        Write-Output "[PASS] $Name"
    } else {
        $script:failed++
        Write-Output "[FAIL] $Name -> $detail (stderr: $($res.Stderr))"
    }
}

Write-Output "=== Running Flyway Migration Guard Verification Suite ==="

# 0. Validate .agents/hooks.json syntax & structure
try {
    $hooksObj = Get-Content -Path $hooksJsonPath -Raw | ConvertFrom-Json
    if ($null -eq $hooksObj.'flyway-migration-guard'.PreToolUse -or $null -eq $hooksObj.'test-quality-gate'.Stop) {
        throw "hooks.json is missing flyway-migration-guard.PreToolUse or test-quality-gate.Stop"
    }
    $script:passed++
    Write-Output "[PASS] (0) .agents/hooks.json is valid JSON with PreToolUse and Stop hooks"
} catch {
    $script:failed++
    Write-Output "[FAIL] (0) .agents/hooks.json validation failed: $($_.Exception.Message)"
}

# (a) Existing tracked V1__init.sql (blocked)
Assert-GuardDecision -Name "(a.1) client_edit_file on tracked order-service V1__init.sql -> deny" `
    -Payload (New-EditPayload -ToolName "client_edit_file" -TargetFile "services/order-service/src/main/resources/db/migration/V1__init.sql") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(a.2) client_create_file overwriting tracked payment-service V1__init.sql -> deny" `
    -Payload (New-EditPayload -ToolName "client_create_file" -TargetFile "services/payment-service/src/main/resources/db/migration/V1__init.sql") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(a.3) Set-Content on tracked V1__init.sql -> deny" `
    -Payload (New-ShellPayload -CommandLine "Set-Content -Path services/order-service/src/main/resources/db/migration/V1__init.sql -Value '-- modified'") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(a.4) Shell '>' redirection on tracked V1__init.sql -> deny" `
    -Payload (New-ShellPayload -CommandLine "echo '-- modified' > services/payment-service/src/main/resources/db/migration/V1__init.sql") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(a.5) git restore / git checkout -- on tracked V1__init.sql -> deny" `
    -Payload (New-ShellPayload -CommandLine "git checkout -- services/order-service/src/main/resources/db/migration/V1__init.sql") `
    -ExpectedDecision "deny"

# (b) Case-variant v1__INIT.SQL (blocked on Windows)
Assert-GuardDecision -Name "(b.1) client_edit_file on case-variant v1__INIT.SQL -> deny" `
    -Payload (New-EditPayload -ToolName "client_edit_file" -TargetFile "services/order-service/src/main/resources/db/migration/v1__INIT.SQL") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(b.2) Add-Content on case-variant v1__INIT.SQL -> deny" `
    -Payload (New-ShellPayload -CommandLine "Add-Content -Path services/payment-service/src/main/resources/db/migration/v1__INIT.SQL -Value '-- case'") `
    -ExpectedDecision "deny"

# (c) Absolute path, Windows backslash path, and ./ + .. traversal to V1__init.sql (blocked)
Assert-GuardDecision -Name "(c.1) Absolute Windows path to tracked V1__init.sql -> deny" `
    -Payload (New-EditPayload -ToolName "client_edit_file" -TargetFile "$repoRoot\services\order-service\src\main\resources\db\migration\V1__init.sql") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(c.2) Backslash + ./ + .. relative traversal to V1__init.sql -> deny" `
    -Payload (New-ShellPayload -CommandLine "Out-File -FilePath .\services\payment-service\..\order-service\src\main\resources\db\migration\.\V1__init.sql -InputObject '-- x'") `
    -ExpectedDecision "deny"

# (d) Renaming, deleting, and removing ancestor db/migration directory (all blocked)
Assert-GuardDecision -Name "(d.1) Rename-Item on tracked V1__init.sql -> deny" `
    -Payload (New-ShellPayload -CommandLine "Rename-Item -Path services/order-service/src/main/resources/db/migration/V1__init.sql -NewName V1__renamed.sql") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(d.2) Remove-Item on tracked V1__init.sql -> deny" `
    -Payload (New-ShellPayload -CommandLine "Remove-Item services/order-service/src/main/resources/db/migration/V1__init.sql -Force") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(d.3) git mv on tracked V1__init.sql -> deny" `
    -Payload (New-ShellPayload -CommandLine "git mv services/payment-service/src/main/resources/db/migration/V1__init.sql services/payment-service/src/main/resources/db/migration/V2__init.sql") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(d.4) git rm on tracked V1__init.sql -> deny" `
    -Payload (New-ShellPayload -CommandLine "git rm services/order-service/src/main/resources/db/migration/V1__init.sql") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(d.5) Remove-Item -Recurse on ancestor db/migration directory -> deny" `
    -Payload (New-ShellPayload -CommandLine "Remove-Item -Recurse -Force services/order-service/src/main/resources/db/migration") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(d.6) rm -rf on ancestor db/migration directory -> deny" `
    -Payload (New-ShellPayload -CommandLine "rm -rf services/payment-service/src/main/resources/db/migration") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(d.7) Move-Item on ancestor db/migration directory -> deny" `
    -Payload (New-ShellPayload -CommandLine "Move-Item services/order-service/src/main/resources/db/migration services/order-service/src/main/resources/db/migration_old") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(d.8) delete_file tool targeting ancestor db/migration directory -> deny" `
    -Payload (New-CustomToolPayload -ToolName "delete_file" -ArgsMap @{ target_file = "$repoRoot\services\order-service\src\main\resources\db\migration" }) `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(d.9) MCP apply_patch updating tracked V1__init.sql -> deny" `
    -Payload (New-CustomToolPayload -ToolName "call_mcp_tool" -ArgsMap @{
        ServerName = "idea"
        ToolName   = "apply_patch"
        Arguments  = @{ input = "*** Begin Patch`n*** Update File: services/order-service/src/main/resources/db/migration/V1__init.sql`n@@`n--- Initial schema`n+-- Tampered`n*** End Patch" }
    }) `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(d.10) MCP reformat_file targeting tracked V1__init.sql -> deny" `
    -Payload (New-CustomToolPayload -ToolName "call_mcp_tool" -ArgsMap @{
        ServerName = "idea"
        ToolName   = "reformat_file"
        Arguments  = @{ files = @("services/order-service/src/main/resources/db/migration/V1__init.sql") }
    }) `
    -ExpectedDecision "deny"

# (e) Creating and editing an untracked V99__test.sql twice (allowed, then cleaned up)
$untrackedRel = "services/payment-service/src/main/resources/db/migration/V99__test.sql"
$untrackedAbs = Join-Path $repoRoot ($untrackedRel.Replace('/', '\'))
try {
    Assert-GuardDecision -Name "(e.1) client_create_file creating untracked V99__test.sql -> allow" `
        -Payload (New-EditPayload -ToolName "client_create_file" -TargetFile $untrackedAbs -Content "-- V99 draft 1`n") `
        -ExpectedDecision "allow"

    Set-Content -Path $untrackedAbs -Value "-- V99 draft 1" -Encoding UTF8

    Assert-GuardDecision -Name "(e.2) client_edit_file editing existing untracked V99__test.sql (edit #1) -> allow" `
        -Payload (New-EditPayload -ToolName "client_edit_file" -TargetFile $untrackedAbs -Content "-- V99 draft 2`n") `
        -ExpectedDecision "allow"

    Set-Content -Path $untrackedAbs -Value "-- V99 draft 2" -Encoding UTF8

    Assert-GuardDecision -Name "(e.3) Set-Content editing existing untracked V99__test.sql (edit #2) -> allow" `
        -Payload (New-ShellPayload -CommandLine "Set-Content -Path $untrackedRel -Value '-- V99 draft 3'") `
        -ExpectedDecision "allow"
} finally {
    if (Test-Path $untrackedAbs) {
        Remove-Item -Path $untrackedAbs -Force
    }
}

if (-not (Test-Path $untrackedAbs)) {
    $script:passed++
    Write-Output "[PASS] (e.4) Untracked V99__test.sql cleaned up cleanly"
} else {
    $script:failed++
    Write-Output "[FAIL] (e.4) Untracked V99__test.sql was not cleaned up"
}

# (f) Ambiguous mutating shell commands referencing db/migration or V*.sql (blocked / fail-closed)
Assert-GuardDecision -Name "(f.1) Wildcard Remove-Item across db/migration/V*.sql -> deny (fail-closed)" `
    -Payload (New-ShellPayload -CommandLine "Remove-Item services/*/src/main/resources/db/migration/V*.sql") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(f.2) Variable-interpolated Set-Content in db/migration -> deny (fail-closed)" `
    -Payload (New-ShellPayload -CommandLine '$f = "V1__init.sql"; Set-Content -Path "services/order-service/src/main/resources/db/migration/$f" -Value "-- x"') `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(f.3) sed -i wildcard targeting db/migration/*.sql -> deny (fail-closed)" `
    -Payload (New-ShellPayload -CommandLine "sed -i 's/Initial/Modified/' services/order-service/src/main/resources/db/migration/*.sql") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(f.4) Inline python command referencing db/migration -> deny (fail-closed)" `
    -Payload (New-ShellPayload -CommandLine "python -c `"open('services/order-service/src/main/resources/db/migration/V1__init.sql','w').write('')`"") `
    -ExpectedDecision "deny"

Assert-GuardDecision -Name "(f.5) Pipeline Get-Item V1__init.sql | Remove-Item -> deny (fail-closed)" `
    -Payload (New-ShellPayload -CommandLine "Get-Item services/order-service/src/main/resources/db/migration/V1__init.sql | Remove-Item") `
    -ExpectedDecision "deny"

# (g) Read-only commands on V1__init.sql and .\mvnw.cmd (allowed)
Assert-GuardDecision -Name "(g.1) Get-Content on V1__init.sql -> allow" `
    -Payload (New-ShellPayload -CommandLine "Get-Content services/order-service/src/main/resources/db/migration/V1__init.sql") `
    -ExpectedDecision "allow"

Assert-GuardDecision -Name "(g.2) cat on V1__init.sql -> allow" `
    -Payload (New-ShellPayload -CommandLine "cat services/payment-service/src/main/resources/db/migration/V1__init.sql") `
    -ExpectedDecision "allow"

Assert-GuardDecision -Name "(g.3) git diff on V1__init.sql -> allow" `
    -Payload (New-ShellPayload -CommandLine "git diff HEAD -- services/order-service/src/main/resources/db/migration/V1__init.sql") `
    -ExpectedDecision "allow"

Assert-GuardDecision -Name "(g.4) git show on V1__init.sql -> allow" `
    -Payload (New-ShellPayload -CommandLine "git show HEAD:services/order-service/src/main/resources/db/migration/V1__init.sql") `
    -ExpectedDecision "allow"

Assert-GuardDecision -Name "(g.5) .\mvnw.cmd test -q -> allow" `
    -Payload (New-ShellPayload -CommandLine ".\mvnw.cmd test -q" -Cwd "$repoRoot\services\payment-service") `
    -ExpectedDecision "allow"

# (h) Malformed JSON input (allowed fail-open with stderr warning)
Assert-GuardDecision -Name "(h.1) Malformed stdin JSON -> allow (fail-open) with stderr warning" `
    -Payload "{ malformed json: [unclosed" `
    -ExpectedDecision "allow" `
    -ExpectStderrWarning

# Stop hook regression check
try {
    $psiStop = New-Object System.Diagnostics.ProcessStartInfo
    $psiStop.FileName = "powershell"
    $psiStop.Arguments = "-NoProfile -ExecutionPolicy Bypass -File `"$stopHookScript`""
    $psiStop.WorkingDirectory = $repoRoot
    $psiStop.RedirectStandardInput = $true
    $psiStop.RedirectStandardOutput = $true
    $psiStop.RedirectStandardError = $true
    $psiStop.UseShellExecute = $false
    $psiStop.CreateNoWindow = $true

    $procStop = New-Object System.Diagnostics.Process
    $procStop.StartInfo = $psiStop
    [void]$procStop.Start()
    $procStop.StandardInput.Write('{"conversationId":"guard-verification-suite"}')
    $procStop.StandardInput.Close()
    $stopOut = $procStop.StandardOutput.ReadToEnd().Trim()
    $stopErr = $procStop.StandardError.ReadToEnd().Trim()
    $procStop.WaitForExit()

    if ($procStop.ExitCode -eq 0 -and [string]::IsNullOrWhiteSpace($stopOut)) {
        $script:passed++
        Write-Output "[PASS] (Stop Hook) scripts/antigravity-test-gate.ps1 exited 0 cleanly"
    } else {
        $script:failed++
        Write-Output "[FAIL] (Stop Hook) exit=$($procStop.ExitCode) stdout='$stopOut' stderr='$stopErr'"
    }
} catch {
    $script:failed++
    Write-Output "[FAIL] (Stop Hook) exception: $($_.Exception.Message)"
}

Write-Output "=== Summary: $($script:passed) passed, $($script:failed) failed ==="
if ($script:failed -gt 0) {
    exit 1
}
exit 0
