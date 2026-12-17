# Keep Windows from idling into sleep / Modern Standby while long measurements run.
# Process-scoped (SetThreadExecutionState): the request disappears when this
# process exits; power settings are not changed. Stop it with Stop-Process.
Add-Type -Namespace KK -Name Power -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint esFlags);'
$ES_CONTINUOUS = [uint32]"0x80000000"; $ES_SYSTEM_REQUIRED = [uint32]1; $ES_DISPLAY_REQUIRED = [uint32]2
while ($true) {
  [void][KK.Power]::SetThreadExecutionState($ES_CONTINUOUS -bor $ES_SYSTEM_REQUIRED -bor $ES_DISPLAY_REQUIRED)
  Start-Sleep -Seconds 30
}
