# Run once in PowerShell to opt into an offline backup window on Docker Desktop.
[CmdletBinding(SupportsShouldProcess)]
param(
    [Parameter(Mandatory)][string]$BackupDirectory,
    [Parameter(Mandatory)][string]$Python,
    [Parameter(Mandatory)][datetime]$At,
    [ValidateRange(2,365)][int]$Keep = 7
)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$exe = (Resolve-Path -LiteralPath $Python).Path
$folder = (Resolve-Path -LiteralPath $BackupDirectory).Path
if ($folder -eq $root -or $folder.StartsWith($root + '\', [StringComparison]::OrdinalIgnoreCase)) {
    throw 'Select a backup directory outside the Git workspace.'
}
$taskName = 'BankingDataPlatform-OfflineBackup'
$arguments = '-B scripts/disaster_recovery.py backup docker "{0}" --maintenance --keep {1}' -f $folder, $Keep
$action = New-ScheduledTaskAction -Execute $exe -WorkingDirectory $root -Argument $arguments
$trigger = New-ScheduledTaskTrigger -Daily -At $At
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew
if ($PSCmdlet.ShouldProcess($taskName, 'Register daily maintenance window with Docker downtime')) {
    Register-ScheduledTask -TaskName $taskName -Action $action -Trigger $trigger -Settings $settings -Description 'Offline backup of banking Docker volumes. Requires Docker Desktop running.'
}
