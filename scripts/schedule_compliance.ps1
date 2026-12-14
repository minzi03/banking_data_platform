# Audit poller for a local Docker Desktop session. No stored login password.
[CmdletBinding(SupportsShouldProcess)]
param([Parameter(Mandatory)][string]$Python)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$exe = (Resolve-Path -LiteralPath $Python).Path
$name = 'BankingDataPlatform-AuditCollector'
if (Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue) {
    throw "Task $name already exists. Inspect it before replacing it."
}
$action = New-ScheduledTaskAction -Execute $exe -WorkingDirectory $root -Argument '-B -m scripts.compliance collect'
$trigger = New-ScheduledTaskTrigger -Once -At (Get-Date).AddSeconds(20) -RepetitionInterval (New-TimeSpan -Minutes 2)
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 2) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
$principal = New-ScheduledTaskPrincipal -UserId ([Security.Principal.WindowsIdentity]::GetCurrent().Name) -LogonType Interactive -RunLevel Limited
if ($PSCmdlet.ShouldProcess($name, 'Poll banking audit metadata every two minutes during login')) {
    Register-ScheduledTask -TaskName $name -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Description 'Collect banking audit metadata and seal one daily local audit snapshot.'
}
