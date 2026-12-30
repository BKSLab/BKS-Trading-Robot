# Register only the isolated preview's current-user tasks; no passwords are stored.
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)][string]$BackupDirectory,
    [string]$PythonExecutable = (Join-Path $PSScriptRoot '..\.venv\Scripts\python.exe')
)

$ErrorActionPreference = 'Stop'
$backendDirectory = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$repositoryDirectory = (Resolve-Path -LiteralPath (Join-Path $backendDirectory '..')).Path
$pythonPath = (Resolve-Path -LiteralPath $PythonExecutable).Path
$backupRoot = [IO.Path]::GetFullPath($BackupDirectory).TrimEnd('\')
if (-not [IO.Path]::IsPathRooted($BackupDirectory) -or
    $backupRoot.Equals($repositoryDirectory, [StringComparison]::OrdinalIgnoreCase) -or
    $backupRoot.StartsWith($repositoryDirectory + '\', [StringComparison]::OrdinalIgnoreCase) -or
    $backupRoot -eq [IO.Path]::GetPathRoot($backupRoot).TrimEnd('\')) {
    throw 'Choose a dedicated absolute backup directory outside the repository.'
}

if (-not (Test-Path -LiteralPath $backupRoot)) {
    New-Item -ItemType Directory -Path $backupRoot | Out-Null
    # Restrict the newly created archive directory to the account running its tasks.
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $access = New-Object Security.AccessControl.DirectorySecurity
    $access.SetOwner($identity.User)
    $access.SetAccessRuleProtection($true, $false)
    $rule = New-Object Security.AccessControl.FileSystemAccessRule(
        $identity.User, 'FullControl', 'ContainerInherit,ObjectInherit', 'None', 'Allow'
    )
    $access.AddAccessRule($rule)
    Set-Acl -LiteralPath $backupRoot -AclObject $access
}
$configPath = Join-Path $backupRoot 'policy.json'
$policy = [ordered]@{
    backup_directory = $backupRoot
    compose_project = 'bks-trading-preview'
    compose_service = 'db'
    database = 'bks_trading_preview'
    backup_interval_minutes = 60
    freshness_minutes = 90
    rpo_minutes = 120
    retention_days = 7
    timeout_seconds = 300
}
if (Test-Path -LiteralPath $configPath) {
    $existing = Get-Content -LiteralPath $configPath -Raw | ConvertFrom-Json
    foreach ($key in $policy.Keys) {
        if ($existing.$key -ne $policy[$key]) {
            throw 'Existing backup policy differs; review it before changing scheduled tasks.'
        }
    }
} else {
    $policy | ConvertTo-Json | Set-Content -LiteralPath $configPath -Encoding UTF8
}

Push-Location -LiteralPath $backendDirectory
try {
    & $pythonPath -m scripts.database_backup_schedule validate --config $configPath
    if ($LASTEXITCODE -ne 0) { throw 'Backup policy validation failed.' }
} finally {
    Pop-Location
}

$taskNames = @('BKS-Trading-Preview-Backup', 'BKS-Trading-Preview-Backup-Freshness')
foreach ($taskName in $taskNames) {
    $existingTask = Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
    if ($null -ne $existingTask) {
        if ($existingTask.Actions.Count -ne 1 -or
            $existingTask.Actions[0].Execute -ne $pythonPath -or
            $existingTask.Actions[0].Arguments -notlike '*scripts.database_backup_schedule*' -or
            -not $existingTask.Actions[0].Arguments.Contains('"' + $configPath + '"')) {
            throw 'A task with the target name has another owner/configuration; it was preserved.'
        }
    }
}

$accountName = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$principal = New-ScheduledTaskPrincipal -UserId $accountName -LogonType Interactive -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Minutes 10)
$firstBackup = (Get-Date).AddMinutes(1)
$firstCheck = (Get-Date).AddMinutes(2)
$backupTrigger = New-ScheduledTaskTrigger -Once -At $firstBackup `
    -RepetitionInterval (New-TimeSpan -Minutes 60)
$checkTrigger = New-ScheduledTaskTrigger -Once -At $firstCheck `
    -RepetitionInterval (New-TimeSpan -Minutes 15)
$backupAction = New-ScheduledTaskAction -Execute $pythonPath -WorkingDirectory $backendDirectory `
    -Argument ('-m scripts.database_backup_schedule run --config "' + $configPath + '"')
$checkAction = New-ScheduledTaskAction -Execute $pythonPath -WorkingDirectory $backendDirectory `
    -Argument ('-m scripts.database_backup_schedule check --config "' + $configPath + '"')

Register-ScheduledTask -TaskName $taskNames[0] -Action $backupAction -Trigger $backupTrigger `
    -Settings $settings -Principal $principal -Force `
    -Description 'Isolated bks-trading-preview hourly backup. Hot 7d, archived indefinitely; no deletion.' | Out-Null
Register-ScheduledTask -TaskName $taskNames[1] -Action $checkAction -Trigger $checkTrigger `
    -Settings $settings -Principal $principal -Force `
    -Description 'Check preview backup freshness every 15m; exit 2 after 90m or if missing. RPO target 2h.' | Out-Null

[ordered]@{
    tasks = $taskNames
    policy = $configPath
    first_backup_local = $firstBackup.ToString('o')
    first_check_local = $firstCheck.ToString('o')
    logon_type = 'Interactive (current user must be logged in; Docker Desktop must be running)'
} | ConvertTo-Json
