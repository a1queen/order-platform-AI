<#
.SYNOPSIS
    Antigravity PreToolUse hook guarding committed Flyway V*.sql migrations from modification,
    overwrite, rename, or deletion.

.DESCRIPTION
    Reads the Antigravity PreToolUse JSON context from stdin:
      { "toolCall": { "name": "<tool>", "args": { ... } }, "conversationId": "...", "workspacePaths": [...] }
    and writes a JSON decision to stdout with exit code 0:
      { "decision": "allow" }
      { "decision": "deny", "reason": "..." }

    Guardrail Scope & Limitations:
    - File/MCP mutation tools (client_edit_file, client_create_file, write_to_file, replace_file_content,
      multi_replace_file_content, edit_file, delete_file, call_mcp_tool / mcp_*) are checked deterministically
      against HEAD-tracked migrations from `git ls-tree -r --name-only HEAD`.
    - Shell command inspection (run_command, MCP execute_terminal_command, manage_task send_input) uses
      PowerShell AST parsing + token/path resolution as a best-effort guardrail (complemented by deterministic
      CI enforcement in .github/workflows/ci.yml). Non-read-only commands referencing `db/migration` or
      `V*.sql` whose exact target paths cannot be unambiguously resolved fail closed (`deny`).
    - Unexpected hook runtime errors or malformed stdin JSON fail open (`allow` + stderr warning) so the IDE
      is never bricked.
    - Set environment variable `AG_MIGRATION_GUARD_DEBUG_LOG` to a file path to enable opt-in debug logging.
#>

$ErrorActionPreference = "Stop"

function Write-DebugEntry {
    param(
        [string]$Decision,
        [string]$Reason,
        [string]$ToolName,
        [string]$RawStdin
    )
    $debugPath = $env:AG_MIGRATION_GUARD_DEBUG_LOG
    if ([string]::IsNullOrWhiteSpace($debugPath)) {
        return
    }
    try {
        $record = [ordered]@{
            timestamp = [DateTimeOffset]::UtcNow.ToString("o")
            toolName  = $ToolName
            decision  = $Decision
            reason    = $Reason
        }
        if ($env:AG_MIGRATION_GUARD_DEBUG_RAW -eq "1") {
            $record["rawStdin"] = $RawStdin
        }
        $jsonLine = $record | ConvertTo-Json -Compress
        Add-Content -Path $debugPath -Value $jsonLine -Encoding UTF8
    } catch {
        # Never allow debug logging failures to disrupt hook execution.
    }
}

function Complete-Allow {
    param(
        [string]$ToolName = "",
        [string]$RawStdin = "",
        [string]$Note = ""
    )
    Write-DebugEntry -Decision "allow" -Reason $Note -ToolName $ToolName -RawStdin $RawStdin
    Write-Output '{"decision":"allow"}'
    exit 0
}

function Complete-Deny {
    param(
        [string]$Reason,
        [string]$ToolName = "",
        [string]$RawStdin = ""
    )
    Write-DebugEntry -Decision "deny" -Reason $Reason -ToolName $ToolName -RawStdin $RawStdin
    $resp = [ordered]@{
        decision = "deny"
        reason   = $Reason
    } | ConvertTo-Json -Compress
    Write-Output $resp
    exit 0
}

function Complete-FailOpen {
    param(
        [string]$WarningMessage,
        [string]$ToolName = "",
        [string]$RawStdin = ""
    )
    [Console]::Error.WriteLine("flyway-migration-guard warning (fail-open): $WarningMessage")
    Complete-Allow -ToolName $ToolName -RawStdin $RawStdin -Note "fail-open: $WarningMessage"
}

function Get-MigrationContext {
    param([string]$RepoRoot)

    $prevEap = $ErrorActionPreference
    try {
        $ErrorActionPreference = "Continue"
        $gitFiles = & git -C $RepoRoot ls-tree -r --name-only HEAD 2>$null
        $gitExit = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevEap
    }

    if ($gitExit -ne 0) {
        throw "git ls-tree HEAD exited with code $gitExit"
    }

    $tracked = New-Object 'System.Collections.Generic.HashSet[string]' ([System.StringComparer]::OrdinalIgnoreCase)
    $ancestors = New-Object 'System.Collections.Generic.HashSet[string]' ([System.StringComparer]::OrdinalIgnoreCase)
    $nextVersionByDir = New-Object 'System.Collections.Generic.Dictionary[string,int]' ([System.StringComparer]::OrdinalIgnoreCase)

    foreach ($line in @($gitFiles)) {
        if ([string]::IsNullOrWhiteSpace($line)) { continue }
        $norm = $line.Trim().Replace('\', '/').TrimStart('/')
        if ($norm -match '(?i)(^|/)db/migration/V[^/]*\.sql$') {
            [void]$tracked.Add($norm)
            [void]$ancestors.Add("")

            $parts = $norm.Split('/')
            if ($parts.Length -gt 1) {
                $prefix = ""
                for ($i = 0; $i -lt ($parts.Length - 1); $i++) {
                    $prefix = if ($i -eq 0) { $parts[0] } else { "$prefix/$($parts[$i])" }
                    [void]$ancestors.Add($prefix)
                }

                $migDir = ($parts[0..($parts.Length - 2)] -join '/')
                $fileName = $parts[$parts.Length - 1]
                if ($fileName -match '^[Vv](\d+)__') {
                    $ver = [int]$Matches[1]
                    $candidateNext = $ver + 1
                    if (-not $nextVersionByDir.ContainsKey($migDir) -or $candidateNext -gt $nextVersionByDir[$migDir]) {
                        $nextVersionByDir[$migDir] = $candidateNext
                    }
                }
            }
        }
    }

    return [PSCustomObject]@{
        RepoRoot         = $RepoRoot
        Tracked          = $tracked
        Ancestors        = $ancestors
        NextVersionByDir = $nextVersionByDir
    }
}

function Format-MigrationDenyReason {
    param(
        [string]$Detail,
        [string]$TargetRepoPath,
        $Context
    )

    $nextHint = "Create the next sequential versioned migration (`V{N+1}__<description>.sql`) instead."
    if (-not [string]::IsNullOrWhiteSpace($TargetRepoPath)) {
        $normTarget = $TargetRepoPath.Replace('\', '/').Trim('/')
        $matchedDir = $null
        if ($Context.NextVersionByDir.ContainsKey($normTarget)) {
            $matchedDir = $normTarget
        } else {
            $parentIdx = $normTarget.LastIndexOf('/')
            if ($parentIdx -gt 0) {
                $parentDir = $normTarget.Substring(0, $parentIdx)
                if ($Context.NextVersionByDir.ContainsKey($parentDir)) {
                    $matchedDir = $parentDir
                }
            }
            if (-not $matchedDir) {
                foreach ($dirKey in $Context.NextVersionByDir.Keys) {
                    if ($normTarget.Length -eq 0 -or $dirKey.StartsWith("$normTarget/", [System.StringComparison]::OrdinalIgnoreCase)) {
                        $matchedDir = $dirKey
                        break
                    }
                }
            }
        }

        if ($matchedDir) {
            $nextVer = $Context.NextVersionByDir[$matchedDir]
            $nextHint = "Create a new sequential versioned migration (`V${nextVer}__<description>.sql`, i.e. `V{N+1}__...`) in `$matchedDir` instead."
        }
    }

    return "Flyway migration guard blocked this operation ($Detail). Committed Flyway migrations (`V*.sql` tracked at HEAD) are strictly immutable: never modify, overwrite, rename, or delete existing migrations or their ancestor directories, and never bypass this guard via shell commands. $nextHint"
}

function Test-MentionsMigration {
    param([string]$Text)
    if ([string]::IsNullOrWhiteSpace($Text)) { return $false }
    return (
        $Text -match '(?i)db[/\\]+migration' -or
        $Text -match '(?i)(^|[/\\''"\s,;=(])V(\d+__|\*)[^/\\''"\s;)]*\.sql'
    )
}

function Resolve-CandidatePath {
    param(
        [string]$RawPath,
        [string]$BaseDir,
        [string]$RepoRoot
    )

    if ([string]::IsNullOrWhiteSpace($RawPath)) {
        return [PSCustomObject]@{ IsEmpty = $true; IsAmbiguous = $false; IsInsideRepo = $false; RepoRelative = $null }
    }

    $p = $RawPath.Trim()
    if (($p.StartsWith('"') -and $p.EndsWith('"') -and $p.Length -ge 2) -or
        ($p.StartsWith("'") -and $p.EndsWith("'") -and $p.Length -ge 2)) {
        $p = $p.Substring(1, $p.Length - 2).Trim()
    }

    if ([string]::IsNullOrWhiteSpace($p)) {
        return [PSCustomObject]@{ IsEmpty = $true; IsAmbiguous = $false; IsInsideRepo = $false; RepoRelative = $null }
    }

    if ($p -match '[\*\?\$`]' -or $p -match '\[[^\]]+\]') {
        return [PSCustomObject]@{ IsEmpty = $false; IsAmbiguous = $true; IsInsideRepo = $false; RepoRelative = $null }
    }

    # Normalize leading /C:/... or MSYS /c/... paths on Windows
    if ($p -match '^/([a-zA-Z]):/(.*)$') {
        $p = "$($Matches[1]):\$($Matches[2])"
    } elseif ($p -match '^/([a-zA-Z])/(.*)$') {
        $driveCandidate = "$($Matches[1]):\"
        if (Test-Path $driveCandidate) {
            $p = "$($Matches[1]):\$($Matches[2])"
        }
    }

    $winPath = $p.Replace('/', '\')
    try {
        if ([System.IO.Path]::IsPathRooted($winPath) -and $winPath -match '^[a-zA-Z]:\\') {
            $full = [System.IO.Path]::GetFullPath($winPath)
        } elseif ($winPath.StartsWith('\\')) {
            $full = [System.IO.Path]::GetFullPath($winPath)
        } else {
            $combined = [System.IO.Path]::Combine($BaseDir, $winPath)
            $full = [System.IO.Path]::GetFullPath($combined)
        }
    } catch {
        return [PSCustomObject]@{ IsEmpty = $false; IsAmbiguous = $true; IsInsideRepo = $false; RepoRelative = $null }
    }

    $fullTrimmed = $full.TrimEnd('\', '/')
    $rootTrimmed = $RepoRoot.TrimEnd('\', '/')
    $rootWithSep = "$rootTrimmed\"

    if ($fullTrimmed.Equals($rootTrimmed, [System.StringComparison]::OrdinalIgnoreCase)) {
        return [PSCustomObject]@{ IsEmpty = $false; IsAmbiguous = $false; IsInsideRepo = $true; RepoRelative = "" }
    }

    if ($fullTrimmed.StartsWith($rootWithSep, [System.StringComparison]::OrdinalIgnoreCase)) {
        $rel = $fullTrimmed.Substring($rootWithSep.Length).Replace('\', '/')
        return [PSCustomObject]@{ IsEmpty = $false; IsAmbiguous = $false; IsInsideRepo = $true; RepoRelative = $rel }
    }

    return [PSCustomObject]@{ IsEmpty = $false; IsAmbiguous = $false; IsInsideRepo = $false; RepoRelative = $null }
}

function Get-ObjectPropertyValue {
    param(
        $Object,
        [string[]]$Names
    )
    if ($null -eq $Object) { return $null }
    foreach ($name in $Names) {
        $prop = $Object.PSObject.Properties[$name]
        if ($null -ne $prop -and $null -ne $prop.Value -and -not [string]::IsNullOrWhiteSpace([string]$prop.Value)) {
            return [string]$prop.Value
        }
    }
    return $null
}

function Expand-AstPathElements {
    param($AstElement)
    $results = @()
    if ($null -eq $AstElement) { return $results }

    if ($AstElement -is [System.Management.Automation.Language.ArrayLiteralAst]) {
        foreach ($el in $AstElement.Elements) {
            $results += Expand-AstPathElements -AstElement $el
        }
        return $results
    }

    if ($AstElement -is [System.Management.Automation.Language.ArrayExpressionAst]) {
        $results += [PSCustomObject]@{ IsLiteral = $false; Value = $AstElement.Extent.Text }
        return $results
    }

    if ($AstElement -is [System.Management.Automation.Language.StringConstantExpressionAst]) {
        $results += [PSCustomObject]@{ IsLiteral = $true; Value = $AstElement.Value }
        return $results
    }

    $results += [PSCustomObject]@{ IsLiteral = $false; Value = $AstElement.Extent.Text }
    return $results
}

function Get-CommandArgumentsInfo {
    param([System.Management.Automation.Language.CommandAst]$CmdAst)

    $items = @()
    $elements = $CmdAst.CommandElements
    for ($i = 1; $i -lt $elements.Count; $i++) {
        $el = $elements[$i]
        if ($el -is [System.Management.Automation.Language.CommandParameterAst]) {
            $paramName = $el.ParameterName
            if ($null -ne $el.Argument) {
                $items += [PSCustomObject]@{
                    Kind      = "ParamWithArg"
                    ParamName = $paramName
                    Values    = @(Expand-AstPathElements -AstElement $el.Argument)
                    RawText   = $el.Extent.Text
                }
            } else {
                $items += [PSCustomObject]@{
                    Kind      = "Param"
                    ParamName = $paramName
                    Values    = @()
                    RawText   = $el.Extent.Text
                }
            }
        } else {
            $items += [PSCustomObject]@{
                Kind      = "Arg"
                ParamName = $null
                Values    = @(Expand-AstPathElements -AstElement $el)
                RawText   = $el.Extent.Text
            }
        }
    }
    return ,$items
}

function Normalize-BashOperatorsForAst {
    param([string]$ScriptText)

    $tokens = $null
    $errors = $null
    [void][System.Management.Automation.Language.Parser]::ParseInput($ScriptText, [ref]$tokens, [ref]$errors)
    if ($null -eq $tokens -or $tokens.Count -eq 0) {
        return $ScriptText
    }

    $replacements = @()
    foreach ($tok in $tokens) {
        if ($tok.Text -eq '&&' -or $tok.Text -eq '||') {
            $replacements += $tok
        }
    }

    if ($replacements.Count -eq 0) {
        return $ScriptText
    }

    $updated = $ScriptText
    for ($i = $replacements.Count - 1; $i -ge 0; $i--) {
        $ext = $replacements[$i].Extent
        $updated = $updated.Substring(0, $ext.StartOffset) + "; " + $updated.Substring($ext.EndOffset)
    }
    return $updated
}

function Test-ShellCommandGuard {
    param(
        [string]$CommandLine,
        [string]$BaseDir,
        $Context,
        [int]$Depth = 0
    )

    if ([string]::IsNullOrWhiteSpace($CommandLine)) {
        return $null
    }

    if ($Depth -gt 3) {
        if (Test-MentionsMigration -Text $CommandLine) {
            return Format-MigrationDenyReason -Detail "nested shell command referencing migrations could not be statically verified" -TargetRepoPath "" -Context $Context
        }
        return $null
    }

    $normalizedScript = Normalize-BashOperatorsForAst -ScriptText $CommandLine
    $tokens = $null
    $parseErrors = $null
    $ast = [System.Management.Automation.Language.Parser]::ParseInput($normalizedScript, [ref]$tokens, [ref]$parseErrors)

    # 1. Inspect all file redirections (> and >>)
    $redirections = $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.FileRedirectionAst] }, $true)
    foreach ($redir in $redirections) {
        $loc = $redir.Location
        if ($null -eq $loc) { continue }
        $rawTarget = $loc.Extent.Text.Trim()
        if ($rawTarget -match '^(?i)(\$null|/dev/null|nul)$') { continue }

        if ($loc -is [System.Management.Automation.Language.StringConstantExpressionAst]) {
            $resolved = Resolve-CandidatePath -RawPath $loc.Value -BaseDir $BaseDir -RepoRoot $Context.RepoRoot
            if ($resolved.IsAmbiguous) {
                if ((Test-MentionsMigration -Text $loc.Value) -or (Test-MentionsMigration -Text $redir.Parent.Extent.Text)) {
                    return Format-MigrationDenyReason -Detail "ambiguous shell redirection target '$($loc.Extent.Text)'" -TargetRepoPath "" -Context $Context
                }
            } elseif ($resolved.IsInsideRepo) {
                if ($Context.Tracked.Contains($resolved.RepoRelative) -or $Context.Ancestors.Contains($resolved.RepoRelative)) {
                    return Format-MigrationDenyReason -Detail "shell redirection targeting '$($resolved.RepoRelative)'" -TargetRepoPath $resolved.RepoRelative -Context $Context
                }
            }
        } else {
            if ((Test-MentionsMigration -Text $rawTarget) -or (Test-MentionsMigration -Text $redir.Parent.Extent.Text)) {
                return Format-MigrationDenyReason -Detail "dynamic shell redirection '$rawTarget' referencing migrations" -TargetRepoPath "" -Context $Context
            }
        }
    }

    # 2. Inspect .NET System.IO.File / Directory mutating method calls
    $memberCalls = $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.InvokeMemberExpressionAst] }, $true)
    foreach ($mc in $memberCalls) {
        $memberName = $mc.Member.Extent.Text
        $exprType = $mc.Expression.Extent.Text
        if ($exprType -match '(?i)(File|Directory|FileInfo|DirectoryInfo)' -and
            $memberName -match '(?i)^(Write|Append|Create|OpenWrite|Delete|Move|Copy|Replace)') {
            $mcMentionsMig = Test-MentionsMigration -Text $mc.Extent.Text
            $resolvedAny = $false
            foreach ($argAst in @($mc.Arguments)) {
                if ($argAst -is [System.Management.Automation.Language.StringConstantExpressionAst]) {
                    $res = Resolve-CandidatePath -RawPath $argAst.Value -BaseDir $BaseDir -RepoRoot $Context.RepoRoot
                    if ($res.IsAmbiguous -and ($mcMentionsMig -or (Test-MentionsMigration -Text $argAst.Value))) {
                        return Format-MigrationDenyReason -Detail "ambiguous .NET I/O call '$($mc.Extent.Text)'" -TargetRepoPath "" -Context $Context
                    }
                    if ($res.IsInsideRepo) {
                        $resolvedAny = $true
                        if ($Context.Tracked.Contains($res.RepoRelative) -or
                            ($memberName -match '(?i)^(Delete|Move)' -and $Context.Ancestors.Contains($res.RepoRelative))) {
                            return Format-MigrationDenyReason -Detail ".NET I/O mutation targeting '$($res.RepoRelative)'" -TargetRepoPath $res.RepoRelative -Context $Context
                        }
                    }
                } elseif ($mcMentionsMig) {
                    return Format-MigrationDenyReason -Detail "dynamic .NET I/O call '$($mc.Extent.Text)' referencing migrations" -TargetRepoPath "" -Context $Context
                }
            }
            if ($mcMentionsMig -and -not $resolvedAny) {
                return Format-MigrationDenyReason -Detail "unresolved .NET I/O call '$($mc.Extent.Text)' referencing migrations" -TargetRepoPath "" -Context $Context
            }
        }
    }

    # 3. Inspect commands in source order
    $commands = @($ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.CommandAst] }, $true) |
        Sort-Object { $_.Extent.StartOffset })

    $effectiveCwd = $BaseDir
    $cwdStack = New-Object 'System.Collections.Generic.Stack[string]'
    $cwdTainted = $false

    $readOnlyCommands = New-Object 'System.Collections.Generic.HashSet[string]' ([System.StringComparer]::OrdinalIgnoreCase)
    @(
        'Get-Content', 'gc', 'cat', 'type',
        'Select-String', 'sls', 'grep', 'rg', 'findstr',
        'Get-Item', 'gi', 'Get-ChildItem', 'gci', 'ls', 'dir',
        'Test-Path', 'Resolve-Path', 'Split-Path', 'Join-Path',
        'Get-FileHash', 'Get-Location', 'pwd',
        'Measure-Object', 'Select-Object', 'Where-Object', 'Sort-Object', 'Group-Object',
        'ForEach-Object', '%',
        'Format-Table', 'Format-List', 'Out-String', 'Out-Null',
        'Write-Output', 'echo', 'Write-Host', 'Write-Warning', 'Write-Error', 'Write-Verbose',
        'ConvertFrom-Json', 'ConvertTo-Json',
        'head', 'tail', 'wc', 'more', 'less', 'whoami', 'hostname'
    ) | ForEach-Object { [void]$readOnlyCommands.Add($_) }

    $readOnlyGitSubcommands = New-Object 'System.Collections.Generic.HashSet[string]' ([System.StringComparer]::OrdinalIgnoreCase)
    @(
        'status', 'diff', 'log', 'show', 'ls-tree', 'ls-files', 'rev-parse',
        'cat-file', 'merge-base', 'describe', 'blame', 'grep', 'shortlog',
        'reflog', 'branch', 'tag', 'remote', 'config', 'version', 'help',
        'fetch', 'push', 'add', 'commit'
    ) | ForEach-Object { [void]$readOnlyGitSubcommands.Add($_) }

    $deleteMoveVerbs = New-Object 'System.Collections.Generic.HashSet[string]' ([System.StringComparer]::OrdinalIgnoreCase)
    @(
        'Remove-Item', 'ri', 'rm', 'rmdir', 'rd', 'del', 'erase', 'unlink', 'shred',
        'Rename-Item', 'rni', 'ren',
        'Move-Item', 'mi', 'mv', 'move'
    ) | ForEach-Object { [void]$deleteMoveVerbs.Add($_) }

    $copyVerbs = New-Object 'System.Collections.Generic.HashSet[string]' ([System.StringComparer]::OrdinalIgnoreCase)
    @('Copy-Item', 'cpi', 'cp', 'copy', 'robocopy', 'xcopy') | ForEach-Object { [void]$copyVerbs.Add($_) }

    $writeVerbs = New-Object 'System.Collections.Generic.HashSet[string]' ([System.StringComparer]::OrdinalIgnoreCase)
    @(
        'Set-Content', 'sc', 'Out-File', 'Add-Content', 'ac',
        'Clear-Content', 'clc', 'Tee-Object', 'tee',
        'New-Item', 'ni', 'touch'
    ) | ForEach-Object { [void]$writeVerbs.Add($_) }

    foreach ($cmd in $commands) {
        $cmdText = $cmd.Extent.Text
        $pipelineMentionsMig = ($cmd.Parent -is [System.Management.Automation.Language.PipelineAst] -and
            $cmd.Parent.PipelineElements.Count -gt 1 -and
            (Test-MentionsMigration -Text $cmd.Parent.Extent.Text))
        $cmdMentionsMig = (Test-MentionsMigration -Text $cmdText) -or $pipelineMentionsMig
        $rawName = $cmd.GetCommandName()

        if ([string]::IsNullOrWhiteSpace($rawName)) {
            if ($cmdMentionsMig) {
                return Format-MigrationDenyReason -Detail "dynamic command invocation '$cmdText' referencing migrations" -TargetRepoPath "" -Context $Context
            }
            continue
        }

        $leafName = [System.IO.Path]::GetFileName($rawName.Replace('\', '/'))
        $baseName = $leafName -replace '(?i)\.(exe|cmd|bat|ps1)$', ''

        # Directory navigation updates effectiveCwd for subsequent commands
        if ($baseName -match '^(?i)(cd|chdir|sl|Set-Location|pushd|Push-Location)$') {
            $argInfo = Get-CommandArgumentsInfo -CmdAst $cmd
            $targetVal = $null
            $isLit = $false
            for ($idx = 0; $idx -lt $argInfo.Count; $idx++) {
                $item = $argInfo[$idx]
                if ($item.Kind -eq "ParamWithArg" -and $item.ParamName -match '^(?i)(Path|LiteralPath)$' -and $item.Values.Count -gt 0) {
                    $targetVal = $item.Values[0].Value
                    $isLit = $item.Values[0].IsLiteral
                    break
                } elseif ($item.Kind -eq "Param" -and $item.ParamName -match '^(?i)(Path|LiteralPath)$' -and ($idx + 1) -lt $argInfo.Count -and $argInfo[$idx + 1].Kind -eq "Arg") {
                    $targetVal = $argInfo[$idx + 1].Values[0].Value
                    $isLit = $argInfo[$idx + 1].Values[0].IsLiteral
                    break
                } elseif ($item.Kind -eq "Arg" -and $item.Values.Count -gt 0) {
                    $targetVal = $item.Values[0].Value
                    $isLit = $item.Values[0].IsLiteral
                    break
                }
            }

            if ($baseName -match '^(?i)(pushd|Push-Location)$') {
                $cwdStack.Push($effectiveCwd)
            }

            if ($isLit -and -not [string]::IsNullOrWhiteSpace($targetVal)) {
                try {
                    $winTarget = $targetVal.Replace('/', '\')
                    $effectiveCwd = if ([System.IO.Path]::IsPathRooted($winTarget) -and $winTarget -match '^[a-zA-Z]:\\') {
                        [System.IO.Path]::GetFullPath($winTarget)
                    } else {
                        [System.IO.Path]::GetFullPath([System.IO.Path]::Combine($effectiveCwd, $winTarget))
                    }
                } catch {
                    $cwdTainted = $true
                }
            } elseif ($null -ne $targetVal) {
                $cwdTainted = $true
            }
            continue
        }

        if ($baseName -match '^(?i)(popd|Pop-Location)$') {
            if ($cwdStack.Count -gt 0) {
                $effectiveCwd = $cwdStack.Pop()
            }
            continue
        }

        # Maven wrapper / Maven build commands
        if ($baseName -match '^(?i)(mvnw|mvn)$') {
            continue
        }

        # Pure read-only commands
        if ($readOnlyCommands.Contains($baseName)) {
            continue
        }

        # Nested shells (powershell, pwsh, cmd, bash, sh, wsl)
        if ($baseName -match '^(?i)(powershell|pwsh|cmd|bash|sh|wsl)$') {
            $argInfo = Get-CommandArgumentsInfo -CmdAst $cmd
            $innerScripts = @()
            $hasUnresolvedInner = $false
            for ($idx = 0; $idx -lt $argInfo.Count; $idx++) {
                $item = $argInfo[$idx]
                if ($item.Kind -eq "Param" -and $item.ParamName -match '^(?i)(c|Command)$') {
                    if (($idx + 1) -lt $argInfo.Count -and $argInfo[$idx + 1].Kind -eq "Arg") {
                        foreach ($v in $argInfo[$idx + 1].Values) {
                            if ($v.IsLiteral) { $innerScripts += $v.Value } else { $hasUnresolvedInner = $true }
                        }
                        $idx++
                    }
                } elseif ($item.Kind -eq "Arg" -and $item.Values.Count -gt 0 -and $item.Values[0].Value -match '^(?i)(/c|-c)$') {
                    if (($idx + 1) -lt $argInfo.Count -and $argInfo[$idx + 1].Kind -eq "Arg") {
                        foreach ($v in $argInfo[$idx + 1].Values) {
                            if ($v.IsLiteral) { $innerScripts += $v.Value } else { $hasUnresolvedInner = $true }
                        }
                        $idx++
                    }
                }
            }

            foreach ($inner in $innerScripts) {
                $innerResult = Test-ShellCommandGuard -CommandLine $inner -BaseDir $effectiveCwd -Context $Context -Depth ($Depth + 1)
                if ($null -ne $innerResult) { return $innerResult }
            }

            if ($cmdMentionsMig -and ($hasUnresolvedInner -or $innerScripts.Count -eq 0)) {
                return Format-MigrationDenyReason -Detail "subshell command '$cmdText' referencing migrations could not be statically verified" -TargetRepoPath "" -Context $Context
            }
            continue
        }

        # Git commands
        if ($baseName -ieq 'git') {
            $els = $cmd.CommandElements
            $gitCwd = $effectiveCwd
            $gitSub = $null
            $subIdx = -1

            for ($i = 1; $i -lt $els.Count; $i++) {
                $txt = $els[$i].Extent.Text.Trim()
                if ($txt -eq '-C' -and ($i + 1) -lt $els.Count) {
                    if ($els[$i + 1] -is [System.Management.Automation.Language.StringConstantExpressionAst]) {
                        try {
                            $gitCwd = [System.IO.Path]::GetFullPath([System.IO.Path]::Combine($gitCwd, $els[$i + 1].Value.Replace('/', '\')))
                        } catch {
                            $cwdTainted = $true
                        }
                    } else {
                        $cwdTainted = $true
                    }
                    $i++
                    continue
                }
                if ($txt -eq '-c' -and ($i + 1) -lt $els.Count) {
                    $i++
                    continue
                }
                if ($txt.StartsWith('-')) {
                    continue
                }
                $gitSub = if ($els[$i] -is [System.Management.Automation.Language.StringConstantExpressionAst]) { $els[$i].Value } else { $txt }
                $subIdx = $i
                break
            }

            if ([string]::IsNullOrWhiteSpace($gitSub)) {
                continue
            }

            if ($readOnlyGitSubcommands.Contains($gitSub)) {
                continue
            }

            if ($gitSub -match '^(?i)(rm|mv|checkout|restore|clean)$') {
                if ($cwdTainted -and $cmdMentionsMig) {
                    return Format-MigrationDenyReason -Detail "git $gitSub after dynamic working-directory change" -TargetRepoPath "" -Context $Context
                }

                $hasDoubleDash = $false
                for ($k = $subIdx + 1; $k -lt $els.Count; $k++) {
                    if ($els[$k].Extent.Text.Trim() -eq '--') {
                        $hasDoubleDash = $true
                        break
                    }
                }

                $afterDoubleDash = $false
                $resolvedCount = 0
                for ($k = $subIdx + 1; $k -lt $els.Count; $k++) {
                    $el = $els[$k]
                    $rawTxt = $el.Extent.Text.Trim()
                    if ($rawTxt -eq '--') {
                        $afterDoubleDash = $true
                        continue
                    }

                    if (-not $afterDoubleDash) {
                        if ($gitSub -ieq 'restore' -and ($rawTxt -eq '-s' -or $rawTxt -eq '--source') -and ($k + 1) -lt $els.Count) {
                            $k++
                            continue
                        }
                        if ($rawTxt.StartsWith('-')) {
                            continue
                        }
                        if ($gitSub -ieq 'checkout' -and $hasDoubleDash) {
                            # Tokens before `--` in `git checkout <tree-ish> -- <pathspec>` are refs, not paths
                            continue
                        }
                    }

                    foreach ($valObj in (Expand-AstPathElements -AstElement $el)) {
                        if (-not $valObj.IsLiteral) {
                            if ($cmdMentionsMig -or (Test-MentionsMigration -Text $valObj.Value)) {
                                return Format-MigrationDenyReason -Detail "ambiguous path '$($valObj.Value)' in 'git $gitSub'" -TargetRepoPath "" -Context $Context
                            }
                            continue
                        }
                        $res = Resolve-CandidatePath -RawPath $valObj.Value -BaseDir $gitCwd -RepoRoot $Context.RepoRoot
                        if ($res.IsAmbiguous) {
                            if ($cmdMentionsMig -or (Test-MentionsMigration -Text $valObj.Value)) {
                                return Format-MigrationDenyReason -Detail "wildcard/ambiguous path '$($valObj.Value)' in 'git $gitSub'" -TargetRepoPath "" -Context $Context
                            }
                        } elseif ($res.IsInsideRepo) {
                            $resolvedCount++
                            if ($Context.Tracked.Contains($res.RepoRelative) -or $Context.Ancestors.Contains($res.RepoRelative)) {
                                return Format-MigrationDenyReason -Detail "'git $gitSub' targeting '$($res.RepoRelative)'" -TargetRepoPath $res.RepoRelative -Context $Context
                            }
                        }
                    }
                }

                if ($cmdMentionsMig -and $resolvedCount -eq 0) {
                    return Format-MigrationDenyReason -Detail "unresolved target path in 'git $gitSub' referencing migrations" -TargetRepoPath "" -Context $Context
                }
                continue
            }

            # Other mutating git commands (reset, stash, apply, revert, switch -f, etc.)
            if ($cmdMentionsMig) {
                return Format-MigrationDenyReason -Detail "'git $gitSub' command referencing migrations" -TargetRepoPath "" -Context $Context
            }
            continue
        }

        # sed / perl (mutating only when -i / --in-place is supplied)
        if ($baseName -match '^(?i)(sed|perl)$') {
            $argInfo = Get-CommandArgumentsInfo -CmdAst $cmd
            $isInPlace = $false
            foreach ($item in $argInfo) {
                if (($item.Kind -eq "Param" -or $item.Kind -eq "ParamWithArg") -and
                    ($item.RawText -match '^--in-place($|=)' -or $item.RawText -match '^-[a-zA-Z]*i')) {
                    $isInPlace = $true
                    break
                }
                if ($item.Kind -eq "Arg") {
                    foreach ($v in $item.Values) {
                        if ($v.Value -match '^--in-place($|=)' -or $v.Value -match '^-[a-zA-Z]*i') {
                            $isInPlace = $true
                            break
                        }
                    }
                }
            }

            if (-not $isInPlace) {
                continue
            }

            if ($cwdTainted -and $cmdMentionsMig) {
                return Format-MigrationDenyReason -Detail "'$baseName -i' after dynamic working-directory change" -TargetRepoPath "" -Context $Context
            }

            $validUntrackedSqlPaths = 0
            foreach ($item in $argInfo) {
                if ($item.Kind -ne "Arg") { continue }
                foreach ($v in $item.Values) {
                    if (-not $v.IsLiteral) {
                        if ($cmdMentionsMig -or (Test-MentionsMigration -Text $v.Value)) {
                            return Format-MigrationDenyReason -Detail "dynamic argument '$($v.Value)' in '$baseName -i'" -TargetRepoPath "" -Context $Context
                        }
                        continue
                    }
                    $res = Resolve-CandidatePath -RawPath $v.Value -BaseDir $effectiveCwd -RepoRoot $Context.RepoRoot
                    if ($res.IsAmbiguous) {
                        if ($cmdMentionsMig -or (Test-MentionsMigration -Text $v.Value)) {
                            return Format-MigrationDenyReason -Detail "wildcard/ambiguous argument '$($v.Value)' in '$baseName -i'" -TargetRepoPath "" -Context $Context
                        }
                    } elseif ($res.IsInsideRepo) {
                        if ($Context.Tracked.Contains($res.RepoRelative) -or $Context.Ancestors.Contains($res.RepoRelative)) {
                            return Format-MigrationDenyReason -Detail "'$baseName -i' targeting '$($res.RepoRelative)'" -TargetRepoPath $res.RepoRelative -Context $Context
                        }
                        if ($res.RepoRelative -match '(?i)\.sql$') {
                            $validUntrackedSqlPaths++
                        }
                    }
                }
            }

            if ($cmdMentionsMig -and $validUntrackedSqlPaths -eq 0) {
                return Format-MigrationDenyReason -Detail "unresolved target file in '$baseName -i' referencing migrations" -TargetRepoPath "" -Context $Context
            }
            continue
        }

        # Delete / Rename / Move commands
        if ($deleteMoveVerbs.Contains($baseName)) {
            if ($cwdTainted -and $cmdMentionsMig) {
                return Format-MigrationDenyReason -Detail "'$baseName' after dynamic working-directory change" -TargetRepoPath "" -Context $Context
            }

            $argInfo = Get-CommandArgumentsInfo -CmdAst $cmd
            $skipValueParams = @('Stream', 'Credential', 'ErrorAction', 'WarningAction', 'InformationAction', 'OutVariable', 'ErrorVariable')
            $pathValues = @()
            $newNameVal = $null

            for ($idx = 0; $idx -lt $argInfo.Count; $idx++) {
                $item = $argInfo[$idx]
                if ($item.Kind -eq "ParamWithArg") {
                    if ($skipValueParams -icontains $item.ParamName) { continue }
                    if ($item.ParamName -ieq 'NewName' -and $item.Values.Count -gt 0) {
                        $newNameVal = $item.Values[0]
                    } elseif ($item.ParamName -match '^(?i)(Filter|Include)$') {
                        if ($cmdMentionsMig -or ($item.Values.Count -gt 0 -and (Test-MentionsMigration -Text $item.Values[0].Value))) {
                            return Format-MigrationDenyReason -Detail "filter/include pattern in '$baseName' referencing migrations" -TargetRepoPath "" -Context $Context
                        }
                    } else {
                        $pathValues += $item.Values
                    }
                } elseif ($item.Kind -eq "Param") {
                    if ($skipValueParams -icontains $item.ParamName) {
                        $idx++
                        continue
                    }
                    if ($item.ParamName -ieq 'NewName' -and ($idx + 1) -lt $argInfo.Count -and $argInfo[$idx + 1].Kind -eq "Arg") {
                        $newNameVal = $argInfo[$idx + 1].Values[0]
                        $idx++
                        continue
                    }
                    if ($item.ParamName -match '^(?i)(Filter|Include|Exclude)$' -and ($idx + 1) -lt $argInfo.Count -and $argInfo[$idx + 1].Kind -eq "Arg") {
                        $nextRaw = $argInfo[$idx + 1].RawText
                        if ($cmdMentionsMig -or (Test-MentionsMigration -Text $nextRaw)) {
                            return Format-MigrationDenyReason -Detail "pattern parameter '-$($item.ParamName) $nextRaw' in '$baseName'" -TargetRepoPath "" -Context $Context
                        }
                        $idx++
                        continue
                    }
                    if ($item.ParamName -match '^(?i)(Path|LiteralPath|Destination)$' -and ($idx + 1) -lt $argInfo.Count -and $argInfo[$idx + 1].Kind -eq "Arg") {
                        $pathValues += $argInfo[$idx + 1].Values
                        $idx++
                        continue
                    }
                } elseif ($item.Kind -eq "Arg") {
                    $pathValues += $item.Values
                }
            }

            $resolvedCount = 0
            $firstResolvedRepoPath = $null
            foreach ($v in $pathValues) {
                if (-not $v.IsLiteral) {
                    if ($cmdMentionsMig -or (Test-MentionsMigration -Text $v.Value)) {
                        return Format-MigrationDenyReason -Detail "dynamic target '$($v.Value)' in '$baseName'" -TargetRepoPath "" -Context $Context
                    }
                    continue
                }
                if ($v.Value.StartsWith('-') -and $v.Value.Length -gt 1 -and -not (Test-Path $v.Value)) {
                    continue
                }
                $res = Resolve-CandidatePath -RawPath $v.Value -BaseDir $effectiveCwd -RepoRoot $Context.RepoRoot
                if ($res.IsAmbiguous) {
                    if ($cmdMentionsMig -or (Test-MentionsMigration -Text $v.Value)) {
                        return Format-MigrationDenyReason -Detail "wildcard/ambiguous target '$($v.Value)' in '$baseName'" -TargetRepoPath "" -Context $Context
                    }
                    # Also block wildcards inside an ancestor directory (e.g., services/order-service/src/main/resources/db/migration/*)
                    $parentRaw = Split-Path -Parent $v.Value
                    if (-not [string]::IsNullOrWhiteSpace($parentRaw)) {
                        $parentRes = Resolve-CandidatePath -RawPath $parentRaw -BaseDir $effectiveCwd -RepoRoot $Context.RepoRoot
                        if ($parentRes.IsInsideRepo -and $Context.Ancestors.Contains($parentRes.RepoRelative)) {
                            return Format-MigrationDenyReason -Detail "wildcard '$($v.Value)' inside migration ancestor directory '$($parentRes.RepoRelative)'" -TargetRepoPath $parentRes.RepoRelative -Context $Context
                        }
                    }
                } elseif ($res.IsInsideRepo) {
                    $resolvedCount++
                    if ($null -eq $firstResolvedRepoPath) { $firstResolvedRepoPath = $res.RepoRelative }
                    if ($Context.Tracked.Contains($res.RepoRelative) -or $Context.Ancestors.Contains($res.RepoRelative)) {
                        return Format-MigrationDenyReason -Detail "'$baseName' targeting '$($res.RepoRelative)'" -TargetRepoPath $res.RepoRelative -Context $Context
                    }
                }
            }

            if ($null -ne $newNameVal -and $null -ne $firstResolvedRepoPath) {
                if (-not $newNameVal.IsLiteral) {
                    if ($cmdMentionsMig -or (Test-MentionsMigration -Text $newNameVal.Value)) {
                        return Format-MigrationDenyReason -Detail "dynamic -NewName '$($newNameVal.Value)' in '$baseName'" -TargetRepoPath "" -Context $Context
                    }
                } else {
                    $parentRel = if ($firstResolvedRepoPath.Contains('/')) {
                        $firstResolvedRepoPath.Substring(0, $firstResolvedRepoPath.LastIndexOf('/'))
                    } else { "" }
                    $combinedRel = if ([string]::IsNullOrWhiteSpace($parentRel)) { $newNameVal.Value } else { "$parentRel/$($newNameVal.Value)" }
                    $newRes = Resolve-CandidatePath -RawPath $combinedRel -BaseDir $Context.RepoRoot -RepoRoot $Context.RepoRoot
                    if ($newRes.IsInsideRepo -and $Context.Tracked.Contains($newRes.RepoRelative)) {
                        return Format-MigrationDenyReason -Detail "'$baseName' overwriting tracked migration '$($newRes.RepoRelative)'" -TargetRepoPath $newRes.RepoRelative -Context $Context
                    }
                }
            }

            if ($cmdMentionsMig -and $resolvedCount -eq 0) {
                return Format-MigrationDenyReason -Detail "unresolved target path in '$baseName' referencing migrations" -TargetRepoPath "" -Context $Context
            }
            continue
        }

        # Copy / Sync commands
        if ($copyVerbs.Contains($baseName)) {
            if ($cwdTainted -and $cmdMentionsMig) {
                return Format-MigrationDenyReason -Detail "'$baseName' after dynamic working-directory change" -TargetRepoPath "" -Context $Context
            }

            $argInfo = Get-CommandArgumentsInfo -CmdAst $cmd
            if ($baseName -match '^(?i)(robocopy|xcopy)$') {
                $posArgs = @()
                $hasMoveFlag = $false
                foreach ($item in $argInfo) {
                    if ($item.RawText -match '^(?i)/(MOV|MOVE)$') { $hasMoveFlag = $true; continue }
                    if ($item.RawText.StartsWith('/')) { continue }
                    if ($item.Kind -eq "Arg") { $posArgs += $item.Values }
                }

                if ($posArgs.Count -ge 2) {
                    $srcObj = $posArgs[0]
                    $dstObj = $posArgs[1]
                    if (-not $dstObj.IsLiteral) {
                        if ($cmdMentionsMig) {
                            return Format-MigrationDenyReason -Detail "dynamic destination in '$baseName'" -TargetRepoPath "" -Context $Context
                        }
                    } else {
                        $dstRes = Resolve-CandidatePath -RawPath $dstObj.Value -BaseDir $effectiveCwd -RepoRoot $Context.RepoRoot
                        if ($dstRes.IsAmbiguous -and $cmdMentionsMig) {
                            return Format-MigrationDenyReason -Detail "ambiguous destination '$($dstObj.Value)' in '$baseName'" -TargetRepoPath "" -Context $Context
                        }
                        if ($dstRes.IsInsideRepo -and ($Context.Tracked.Contains($dstRes.RepoRelative) -or $Context.Ancestors.Contains($dstRes.RepoRelative))) {
                            return Format-MigrationDenyReason -Detail "'$baseName' targeting '$($dstRes.RepoRelative)'" -TargetRepoPath $dstRes.RepoRelative -Context $Context
                        }
                    }

                    if ($hasMoveFlag -and $srcObj.IsLiteral) {
                        $srcRes = Resolve-CandidatePath -RawPath $srcObj.Value -BaseDir $effectiveCwd -RepoRoot $Context.RepoRoot
                        if ($srcRes.IsInsideRepo -and ($Context.Tracked.Contains($srcRes.RepoRelative) -or $Context.Ancestors.Contains($srcRes.RepoRelative))) {
                            return Format-MigrationDenyReason -Detail "'$baseName /MOV' removing from '$($srcRes.RepoRelative)'" -TargetRepoPath $srcRes.RepoRelative -Context $Context
                        }
                    }
                } elseif ($cmdMentionsMig) {
                    return Format-MigrationDenyReason -Detail "unresolved arguments in '$baseName' referencing migrations" -TargetRepoPath "" -Context $Context
                }
                continue
            }

            # Copy-Item / cp / copy
            $srcValues = @()
            $dstValues = @()
            $posValues = @()
            $hasRecurse = $false
            $skipCopyParams = @('Credential', 'ErrorAction', 'WarningAction', 'Filter', 'Include', 'Exclude')

            for ($idx = 0; $idx -lt $argInfo.Count; $idx++) {
                $item = $argInfo[$idx]
                if ($item.Kind -eq "Param" -and $item.ParamName -match '^(?i)(Recurse|r|R)$') {
                    $hasRecurse = $true
                    continue
                }
                if ($item.Kind -eq "ParamWithArg") {
                    if ($item.ParamName -match '^(?i)(Destination)$') { $dstValues += $item.Values }
                    elseif ($item.ParamName -match '^(?i)(Path|LiteralPath)$') { $srcValues += $item.Values }
                } elseif ($item.Kind -eq "Param") {
                    if ($skipCopyParams -icontains $item.ParamName) { $idx++; continue }
                    if ($item.ParamName -match '^(?i)(Destination)$' -and ($idx + 1) -lt $argInfo.Count -and $argInfo[$idx + 1].Kind -eq "Arg") {
                        $dstValues += $argInfo[$idx + 1].Values
                        $idx++
                    } elseif ($item.ParamName -match '^(?i)(Path|LiteralPath)$' -and ($idx + 1) -lt $argInfo.Count -and $argInfo[$idx + 1].Kind -eq "Arg") {
                        $srcValues += $argInfo[$idx + 1].Values
                        $idx++
                    }
                } elseif ($item.Kind -eq "Arg") {
                    foreach ($v in $item.Values) {
                        if ($v.IsLiteral -and $v.Value -match '^-[a-zA-Z]+$') {
                            if ($v.Value -match 'r|R') { $hasRecurse = $true }
                            continue
                        }
                        $posValues += $v
                    }
                }
            }

            if ($dstValues.Count -eq 0 -and $posValues.Count -ge 2) {
                $dstValues += $posValues[$posValues.Count - 1]
                if ($srcValues.Count -eq 0) {
                    $srcValues += $posValues[0..($posValues.Count - 2)]
                }
            } elseif ($dstValues.Count -gt 0 -and $srcValues.Count -eq 0 -and $posValues.Count -ge 1) {
                $srcValues += $posValues
            }

            if ($dstValues.Count -eq 0) {
                if ($cmdMentionsMig) {
                    return Format-MigrationDenyReason -Detail "missing/ambiguous destination in '$baseName' referencing migrations" -TargetRepoPath "" -Context $Context
                }
                continue
            }

            foreach ($dstObj in $dstValues) {
                if (-not $dstObj.IsLiteral) {
                    if ($cmdMentionsMig -or (Test-MentionsMigration -Text $dstObj.Value)) {
                        return Format-MigrationDenyReason -Detail "dynamic destination '$($dstObj.Value)' in '$baseName'" -TargetRepoPath "" -Context $Context
                    }
                    continue
                }
                $dstRes = Resolve-CandidatePath -RawPath $dstObj.Value -BaseDir $effectiveCwd -RepoRoot $Context.RepoRoot
                if ($dstRes.IsAmbiguous) {
                    if ($cmdMentionsMig -or (Test-MentionsMigration -Text $dstObj.Value)) {
                        return Format-MigrationDenyReason -Detail "ambiguous destination '$($dstObj.Value)' in '$baseName'" -TargetRepoPath "" -Context $Context
                    }
                } elseif ($dstRes.IsInsideRepo) {
                    if ($Context.Tracked.Contains($dstRes.RepoRelative)) {
                        return Format-MigrationDenyReason -Detail "'$baseName' overwriting tracked migration '$($dstRes.RepoRelative)'" -TargetRepoPath $dstRes.RepoRelative -Context $Context
                    }
                    if ($Context.Ancestors.Contains($dstRes.RepoRelative)) {
                        if ($hasRecurse -or $srcValues.Count -eq 0) {
                            return Format-MigrationDenyReason -Detail "'$baseName' copying into migration directory '$($dstRes.RepoRelative)'" -TargetRepoPath $dstRes.RepoRelative -Context $Context
                        }
                        foreach ($srcObj in $srcValues) {
                            if (-not $srcObj.IsLiteral -or ($srcObj.Value -match '[\*\?\$`]')) {
                                return Format-MigrationDenyReason -Detail "'$baseName' copying wildcard/dynamic source into '$($dstRes.RepoRelative)'" -TargetRepoPath $dstRes.RepoRelative -Context $Context
                            }
                            $srcLeaf = [System.IO.Path]::GetFileName($srcObj.Value.Replace('\', '/'))
                            $candidateRel = if ([string]::IsNullOrWhiteSpace($dstRes.RepoRelative)) { $srcLeaf } else { "$($dstRes.RepoRelative)/$srcLeaf" }
                            if ($Context.Tracked.Contains($candidateRel)) {
                                return Format-MigrationDenyReason -Detail "'$baseName' overwriting tracked migration '$candidateRel'" -TargetRepoPath $candidateRel -Context $Context
                            }
                        }
                    }
                }
            }
            continue
        }

        # Content Write / Overwrite / Append / Create commands
        if ($writeVerbs.Contains($baseName)) {
            if ($cwdTainted -and $cmdMentionsMig) {
                return Format-MigrationDenyReason -Detail "'$baseName' after dynamic working-directory change" -TargetRepoPath "" -Context $Context
            }

            $argInfo = Get-CommandArgumentsInfo -CmdAst $cmd
            $namedTargets = @()
            $posArgs = @()
            $newItemName = $null
            $nonPathParams = @(
                'Value', 'Encoding', 'Stream', 'Delimiter', 'Credential',
                'ItemType', 'Type', 'ErrorAction', 'WarningAction',
                'InformationAction', 'OutVariable', 'ErrorVariable', 'Width'
            )

            for ($idx = 0; $idx -lt $argInfo.Count; $idx++) {
                $item = $argInfo[$idx]
                if ($item.Kind -eq "ParamWithArg") {
                    if ($item.ParamName -match '^(?i)(Path|LiteralPath|FilePath)$') {
                        $namedTargets += $item.Values
                    } elseif ($item.ParamName -ieq 'Name' -and $item.Values.Count -gt 0) {
                        $newItemName = $item.Values[0]
                    } elseif ($item.ParamName -match '^(?i)(Filter|Include)$' -and $cmdMentionsMig) {
                        return Format-MigrationDenyReason -Detail "pattern parameter '-$($item.ParamName)' in '$baseName' referencing migrations" -TargetRepoPath "" -Context $Context
                    }
                } elseif ($item.Kind -eq "Param") {
                    if ($nonPathParams -icontains $item.ParamName) {
                        $idx++
                        continue
                    }
                    if ($item.ParamName -match '^(?i)(Path|LiteralPath|FilePath)$' -and ($idx + 1) -lt $argInfo.Count -and $argInfo[$idx + 1].Kind -eq "Arg") {
                        $namedTargets += $argInfo[$idx + 1].Values
                        $idx++
                        continue
                    }
                    if ($item.ParamName -ieq 'Name' -and ($idx + 1) -lt $argInfo.Count -and $argInfo[$idx + 1].Kind -eq "Arg") {
                        $newItemName = $argInfo[$idx + 1].Values[0]
                        $idx++
                        continue
                    }
                    if ($item.ParamName -match '^(?i)(Filter|Include|Exclude)$' -and ($idx + 1) -lt $argInfo.Count -and $argInfo[$idx + 1].Kind -eq "Arg") {
                        if ($cmdMentionsMig -or (Test-MentionsMigration -Text $argInfo[$idx + 1].RawText)) {
                            return Format-MigrationDenyReason -Detail "pattern parameter '-$($item.ParamName)' in '$baseName' referencing migrations" -TargetRepoPath "" -Context $Context
                        }
                        $idx++
                        continue
                    }
                } elseif ($item.Kind -eq "Arg") {
                    $posArgs += $item.Values
                }
            }

            $targets = @()
            if ($namedTargets.Count -gt 0) {
                $targets = $namedTargets
            } elseif ($posArgs.Count -gt 0) {
                if ($baseName -match '^(?i)(tee|touch)$') {
                    foreach ($p in $posArgs) {
                        if ($p.IsLiteral -and $p.Value.StartsWith('-') -and $p.Value.Length -gt 1) { continue }
                        $targets += $p
                    }
                } else {
                    # Set-Content / Add-Content / Out-File / Clear-Content / Tee-Object / New-Item: positional arg 0 is path
                    $targets += $posArgs[0]
                }
            }

            if ($null -ne $newItemName -and $baseName -match '^(?i)(New-Item|ni)$') {
                if (-not $newItemName.IsLiteral) {
                    if ($cmdMentionsMig -or (Test-MentionsMigration -Text $newItemName.Value)) {
                        return Format-MigrationDenyReason -Detail "dynamic -Name '$($newItemName.Value)' in '$baseName'" -TargetRepoPath "" -Context $Context
                    }
                } elseif ($targets.Count -gt 0) {
                    $combinedTargets = @()
                    foreach ($t in $targets) {
                        if ($t.IsLiteral) {
                            $combinedTargets += [PSCustomObject]@{ IsLiteral = $true; Value = (Join-Path $t.Value $newItemName.Value) }
                        } else {
                            $combinedTargets += $t
                        }
                    }
                    $targets = $combinedTargets
                } else {
                    $targets = @($newItemName)
                }
            }

            $resolvedCount = 0
            foreach ($t in $targets) {
                if (-not $t.IsLiteral) {
                    if ($cmdMentionsMig -or (Test-MentionsMigration -Text $t.Value)) {
                        return Format-MigrationDenyReason -Detail "dynamic path '$($t.Value)' in '$baseName'" -TargetRepoPath "" -Context $Context
                    }
                    continue
                }
                $res = Resolve-CandidatePath -RawPath $t.Value -BaseDir $effectiveCwd -RepoRoot $Context.RepoRoot
                if ($res.IsAmbiguous) {
                    if ($cmdMentionsMig -or (Test-MentionsMigration -Text $t.Value)) {
                        return Format-MigrationDenyReason -Detail "wildcard/ambiguous path '$($t.Value)' in '$baseName'" -TargetRepoPath "" -Context $Context
                    }
                    $parentRaw = Split-Path -Parent $t.Value
                    if (-not [string]::IsNullOrWhiteSpace($parentRaw)) {
                        $parentRes = Resolve-CandidatePath -RawPath $parentRaw -BaseDir $effectiveCwd -RepoRoot $Context.RepoRoot
                        if ($parentRes.IsInsideRepo -and $Context.Ancestors.Contains($parentRes.RepoRelative)) {
                            return Format-MigrationDenyReason -Detail "wildcard '$($t.Value)' inside migration directory '$($parentRes.RepoRelative)'" -TargetRepoPath $parentRes.RepoRelative -Context $Context
                        }
                    }
                } elseif ($res.IsInsideRepo) {
                    $resolvedCount++
                    if ($Context.Tracked.Contains($res.RepoRelative) -or $Context.Ancestors.Contains($res.RepoRelative)) {
                        return Format-MigrationDenyReason -Detail "'$baseName' targeting '$($res.RepoRelative)'" -TargetRepoPath $res.RepoRelative -Context $Context
                    }
                }
            }

            if ($cmdMentionsMig -and $resolvedCount -eq 0) {
                return Format-MigrationDenyReason -Detail "unresolved target path in '$baseName' referencing migrations" -TargetRepoPath "" -Context $Context
            }
            continue
        }

        # Unknown / unhandled command referencing db/migration or V*.sql -> fail-closed
        if ($cmdMentionsMig) {
            return Format-MigrationDenyReason -Detail "non-read-only or unverified command '$baseName' referencing migrations" -TargetRepoPath "" -Context $Context
        }
    }

    if ($null -ne $parseErrors -and $parseErrors.Count -gt 0 -and (Test-MentionsMigration -Text $CommandLine)) {
        return Format-MigrationDenyReason -Detail "shell command with unparseable syntax referencing migrations" -TargetRepoPath "" -Context $Context
    }

    return $null
}

function Test-PatchContentGuard {
    param(
        [string]$PatchText,
        [string]$BaseDir,
        $Context
    )

    if ([string]::IsNullOrWhiteSpace($PatchText)) {
        return $null
    }

    $foundHeaders = 0
    $lines = $PatchText -split "`r?`n"
    foreach ($line in $lines) {
        $candidate = $null
        $checkAncestors = $false

        if ($line -match '^\*\*\*\s+(Update|Delete|Add)\s+File:\s*(.+)$') {
            $op = $Matches[1]
            $candidate = $Matches[2].Trim()
            $checkAncestors = ($op -ieq 'Delete')
        } elseif ($line -match '^\*\*\*\s+Move\s+to:\s*(.+)$') {
            $candidate = $Matches[1].Trim()
            $checkAncestors = $true
        } elseif ($line -match '^---\s+(.+)$') {
            $raw = ($Matches[1] -split '\t')[0].Trim()
            if ($raw -ne '/dev/null') {
                $candidate = $raw -replace '^a/', ''
            }
        } elseif ($line -match '^\+\+\+\s+(.+)$') {
            $raw = ($Matches[1] -split '\t')[0].Trim()
            if ($raw -ne '/dev/null') {
                $candidate = $raw -replace '^b/', ''
            }
        }

        if (-not [string]::IsNullOrWhiteSpace($candidate)) {
            $foundHeaders++
            $res = Resolve-CandidatePath -RawPath $candidate -BaseDir $BaseDir -RepoRoot $Context.RepoRoot
            if ($res.IsAmbiguous -and (Test-MentionsMigration -Text $candidate)) {
                return Format-MigrationDenyReason -Detail "ambiguous patch path '$candidate'" -TargetRepoPath "" -Context $Context
            }
            if ($res.IsInsideRepo) {
                if ($Context.Tracked.Contains($res.RepoRelative) -or ($checkAncestors -and $Context.Ancestors.Contains($res.RepoRelative))) {
                    return Format-MigrationDenyReason -Detail "apply_patch targeting '$($res.RepoRelative)'" -TargetRepoPath $res.RepoRelative -Context $Context
                }
            }
        }
    }

    if ($foundHeaders -eq 0 -and (Test-MentionsMigration -Text $PatchText)) {
        return Format-MigrationDenyReason -Detail "unparseable patch referencing migrations" -TargetRepoPath "" -Context $Context
    }

    return $null
}

function Check-FileToolPaths {
    param(
        [string[]]$CandidatePaths,
        [string]$BaseDir,
        [string]$ToolLabel,
        [bool]$CheckAncestors,
        $Context
    )

    foreach ($raw in $CandidatePaths) {
        if ([string]::IsNullOrWhiteSpace($raw)) { continue }
        $res = Resolve-CandidatePath -RawPath $raw -BaseDir $BaseDir -RepoRoot $Context.RepoRoot
        if ($res.IsAmbiguous) {
            if (Test-MentionsMigration -Text $raw) {
                return Format-MigrationDenyReason -Detail "ambiguous path '$raw' in $ToolLabel" -TargetRepoPath "" -Context $Context
            }
            continue
        }
        if ($res.IsInsideRepo) {
            if ($Context.Tracked.Contains($res.RepoRelative)) {
                return Format-MigrationDenyReason -Detail "$ToolLabel targeting tracked migration '$($res.RepoRelative)'" -TargetRepoPath $res.RepoRelative -Context $Context
            }
            if ($CheckAncestors -and $Context.Ancestors.Contains($res.RepoRelative)) {
                return Format-MigrationDenyReason -Detail "$ToolLabel targeting ancestor directory '$($res.RepoRelative)' of tracked migration(s)" -TargetRepoPath $res.RepoRelative -Context $Context
            }
        }
    }
    return $null
}

# ---------------- Main Execution (Fail-Open Wrapper) ----------------
$rawStdin = ""
$toolName = ""

try {
    if ([Console]::IsInputRedirected) {
        $rawStdin = [Console]::In.ReadToEnd()
    }

    if ([string]::IsNullOrWhiteSpace($rawStdin)) {
        Complete-FailOpen -WarningMessage "stdin payload was empty" -RawStdin $rawStdin
    }

    try {
        $payload = $rawStdin | ConvertFrom-Json
    } catch {
        Complete-FailOpen -WarningMessage "malformed stdin JSON: $($_.Exception.Message)" -RawStdin $rawStdin
    }

    if ($null -eq $payload) {
        Complete-FailOpen -WarningMessage "parsed JSON payload was null" -RawStdin $rawStdin
    }

    $toolCallObj = $payload.PSObject.Properties["toolCall"]
    if ($null -ne $toolCallObj -and $null -ne $toolCallObj.Value) {
        $toolName = [string]$toolCallObj.Value.name
        $toolArgs = $toolCallObj.Value.args
    } else {
        # Compatibility fallback for snake_case harness inputs
        $toolName = Get-ObjectPropertyValue -Object $payload -Names @("tool_name", "toolName")
        $toolArgs = if ($null -ne $payload.PSObject.Properties["tool_input"]) { $payload.tool_input } else { $payload.toolArgs }
    }

    if ([string]::IsNullOrWhiteSpace($toolName)) {
        Complete-FailOpen -WarningMessage "missing toolCall.name in stdin JSON" -RawStdin $rawStdin
    }

    $repoRoot = [System.IO.Path]::GetFullPath((Split-Path -Parent $PSScriptRoot)).TrimEnd('\', '/')
    $context = Get-MigrationContext -RepoRoot $repoRoot

    $baseDir = $repoRoot
    $argCwd = Get-ObjectPropertyValue -Object $toolArgs -Names @("Cwd", "cwd", "workingDirectory")
    $payloadCwd = Get-ObjectPropertyValue -Object $payload -Names @("cwd")
    $chosenCwd = if (-not [string]::IsNullOrWhiteSpace($argCwd)) { $argCwd } elseif (-not [string]::IsNullOrWhiteSpace($payloadCwd)) { $payloadCwd } else { $repoRoot }
    try {
        $winCwd = $chosenCwd.Replace('/', '\')
        $baseDir = if ([System.IO.Path]::IsPathRooted($winCwd) -and $winCwd -match '^[a-zA-Z]:\\') {
            [System.IO.Path]::GetFullPath($winCwd)
        } else {
            [System.IO.Path]::GetFullPath([System.IO.Path]::Combine($repoRoot, $winCwd))
        }
    } catch {
        $baseDir = $repoRoot
    }

    # 1. Shell command execution
    if ($toolName -ieq "run_command") {
        $cmdLine = Get-ObjectPropertyValue -Object $toolArgs -Names @("CommandLine", "command", "cmd")
        $denyReason = Test-ShellCommandGuard -CommandLine $cmdLine -BaseDir $baseDir -Context $context
        if ($null -ne $denyReason) {
            Complete-Deny -Reason $denyReason -ToolName $toolName -RawStdin $rawStdin
        }
        Complete-Allow -ToolName $toolName -RawStdin $rawStdin
    }

    # 2. Background task stdin injection
    if ($toolName -ieq "manage_task") {
        $action = Get-ObjectPropertyValue -Object $toolArgs -Names @("Action", "action")
        if ($action -ieq "send_input") {
            $taskInput = Get-ObjectPropertyValue -Object $toolArgs -Names @("Input", "input")
            $denyReason = Test-ShellCommandGuard -CommandLine $taskInput -BaseDir $baseDir -Context $context
            if ($null -ne $denyReason) {
                Complete-Deny -Reason $denyReason -ToolName $toolName -RawStdin $rawStdin
            }
        }
        Complete-Allow -ToolName $toolName -RawStdin $rawStdin
    }

    # 3. Direct file write / create / edit tools
    if ($toolName -match '^(?i)(client_edit_file|client_create_file|write_to_file|replace_file_content|multi_replace_file_content|edit_file)$') {
        $target = Get-ObjectPropertyValue -Object $toolArgs -Names @(
            "target_file", "TargetFile", "AbsolutePath", "absolute_path", "FilePath", "file_path", "Path", "path"
        )
        $denyReason = Check-FileToolPaths -CandidatePaths @($target) -BaseDir $baseDir -ToolLabel $toolName -CheckAncestors $true -Context $context
        if ($null -ne $denyReason) {
            Complete-Deny -Reason $denyReason -ToolName $toolName -RawStdin $rawStdin
        }
        Complete-Allow -ToolName $toolName -RawStdin $rawStdin
    }

    # 4. Direct file/directory delete or move/rename tools
    if ($toolName -match '^(?i)(delete_file|remove_file|move_file|rename_file)$') {
        $candidates = @(
            (Get-ObjectPropertyValue -Object $toolArgs -Names @("target_file", "TargetFile", "AbsolutePath", "absolute_path", "FilePath", "file_path", "Path", "path")),
            (Get-ObjectPropertyValue -Object $toolArgs -Names @("source", "Source", "old_path", "OldPath", "from")),
            (Get-ObjectPropertyValue -Object $toolArgs -Names @("destination", "Destination", "new_path", "NewPath", "to"))
        )
        $denyReason = Check-FileToolPaths -CandidatePaths $candidates -BaseDir $baseDir -ToolLabel $toolName -CheckAncestors $true -Context $context
        if ($null -ne $denyReason) {
            Complete-Deny -Reason $denyReason -ToolName $toolName -RawStdin $rawStdin
        }
        Complete-Allow -ToolName $toolName -RawStdin $rawStdin
    }

    # 5. MCP tools (call_mcp_tool or eager mcp_<server>_<tool>)
    if ($toolName -ieq "call_mcp_tool" -or $toolName -match '^(?i)mcp_') {
        $mcpTool = $toolName
        $mcpArgs = $toolArgs
        if ($toolName -ieq "call_mcp_tool") {
            $mcpTool = Get-ObjectPropertyValue -Object $toolArgs -Names @("ToolName", "toolName", "name")
            $mcpArgs = if ($null -ne $toolArgs.PSObject.Properties["Arguments"]) { $toolArgs.Arguments } else { $toolArgs.arguments }
        } elseif ($toolName -match '^(?i)mcp_[^_]+_(.+)$') {
            $mcpTool = $Matches[1]
        }

        if (-not [string]::IsNullOrWhiteSpace($mcpTool)) {
            if ($mcpTool -ieq "execute_terminal_command") {
                $cmdLine = Get-ObjectPropertyValue -Object $mcpArgs -Names @("command", "CommandLine")
                $denyReason = Test-ShellCommandGuard -CommandLine $cmdLine -BaseDir $repoRoot -Context $context
                if ($null -ne $denyReason) {
                    Complete-Deny -Reason $denyReason -ToolName "$toolName($mcpTool)" -RawStdin $rawStdin
                }
            } elseif ($mcpTool -ieq "apply_patch") {
                $patchText = Get-ObjectPropertyValue -Object $mcpArgs -Names @("input", "patch")
                $denyReason = Test-PatchContentGuard -PatchText $patchText -BaseDir $repoRoot -Context $context
                if ($null -ne $denyReason) {
                    Complete-Deny -Reason $denyReason -ToolName "$toolName($mcpTool)" -RawStdin $rawStdin
                }
            } elseif ($mcpTool -ieq "execute_tool") {
                $serializedMcpArgs = if ($null -ne $mcpArgs) { $mcpArgs | ConvertTo-Json -Depth 10 -Compress } else { "" }
                if (Test-MentionsMigration -Text $serializedMcpArgs) {
                    $denyReason = Format-MigrationDenyReason -Detail "MCP execute_tool invocation referencing migrations" -TargetRepoPath "" -Context $context
                    Complete-Deny -Reason $denyReason -ToolName "$toolName($mcpTool)" -RawStdin $rawStdin
                }
            } elseif ($mcpTool -match '^(?i)(create_new_file|reformat_file|optimize_imports|rename_refactoring|delete_file|move_file)$') {
                if ($mcpTool -ieq "rename_refactoring" -and $null -ne $mcpArgs -and $mcpArgs.preview -eq $true) {
                    Complete-Allow -ToolName "$toolName($mcpTool)" -RawStdin $rawStdin
                }
                $candidates = @(
                    (Get-ObjectPropertyValue -Object $mcpArgs -Names @("pathInProject", "target_file", "path", "filePath", "source", "destination"))
                )
                foreach ($arrayPropName in @("files", "filePaths")) {
                    if ($null -ne $mcpArgs -and $null -ne $mcpArgs.PSObject.Properties[$arrayPropName] -and $null -ne $mcpArgs.$arrayPropName) {
                        foreach ($fp in @($mcpArgs.$arrayPropName)) {
                            $candidates += [string]$fp
                        }
                    }
                }
                $denyReason = Check-FileToolPaths -CandidatePaths $candidates -BaseDir $repoRoot -ToolLabel "$toolName($mcpTool)" -CheckAncestors $true -Context $context
                if ($null -ne $denyReason) {
                    Complete-Deny -Reason $denyReason -ToolName "$toolName($mcpTool)" -RawStdin $rawStdin
                }
            }
        }

        Complete-Allow -ToolName $toolName -RawStdin $rawStdin
    }

    Complete-Allow -ToolName $toolName -RawStdin $rawStdin
} catch {
    Complete-FailOpen -WarningMessage "unexpected runtime exception: $($_.Exception.Message)" -ToolName $toolName -RawStdin $rawStdin
}
