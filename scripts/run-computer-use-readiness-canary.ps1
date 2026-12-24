param(
    [Parameter(Mandatory = $true)][string]$HermesExe,
    [Parameter(Mandatory = $true)][string]$HermesHome,
    [string]$RuntimeConfig,
    [string]$CanarySource,
    [string]$DriverPath
)

$ErrorActionPreference = "Stop"
$stateDir = Join-Path $HermesHome "state"
$failurePath = Join-Path $stateDir "computer_use_readiness_canary_launcher_failure.json"

try {
    if ($DriverPath) {
        if (-not (Test-Path -LiteralPath $DriverPath -PathType Leaf)) {
            throw 'The existing configured cua-driver executable is unavailable'
        }
        $env:HERMES_CUA_DRIVER_CMD = $DriverPath
    }
    if ($RuntimeConfig) {
        $runtime = Get-Content -LiteralPath $RuntimeConfig -Raw | ConvertFrom-Json
        $sourceRoot = [IO.Path]::GetFullPath($runtime.hermes_source).TrimEnd('\')
        $python = Join-Path $sourceRoot 'venv\Scripts\python.exe'
        if (-not (Test-Path -LiteralPath $python -PathType Leaf) -or
            -not (Test-Path -LiteralPath $CanarySource -PathType Leaf)) {
            throw 'The selected Hermes diagnostic runtime or source is unavailable'
        }
        New-Item -ItemType Directory -Force -Path $stateDir | Out-Null
        $stdout = Join-Path $stateDir "canary-$PID.stdout.tmp"
        $stderr = Join-Path $stateDir "canary-$PID.stderr.tmp"
        $bootstrap = 'import sys,runpy;sys.path.insert(0,sys.argv[1]);import hermes_bootstrap;source=sys.argv[2];sys.argv=[source,*sys.argv[3:]];runpy.run_path(source,run_name=''__main__'')'
        $parts = @('-I', '-c', $bootstrap, $sourceRoot, $CanarySource, '--hermes-home', $HermesHome)
        $arguments = ($parts | ForEach-Object { '"' + $_ + '"' }) -join ' '
        try {
            $process = Start-Process -FilePath $python -ArgumentList $arguments -WindowStyle Hidden `
                -Wait -PassThru -RedirectStandardOutput $stdout -RedirectStandardError $stderr
            $exitCode = $process.ExitCode
            if (Test-Path -LiteralPath $stdout) { Get-Content -LiteralPath $stdout }
            if (Test-Path -LiteralPath $stderr) {
                [Console]::Error.Write((Get-Content -LiteralPath $stderr -Raw))
            }
        } finally {
            Remove-Item -LiteralPath $stdout, $stderr -Force -ErrorAction SilentlyContinue
        }
    } elseif ([IO.Path]::GetExtension($HermesExe) -ieq ".cmd") {
        & $env:ComSpec /d /s /c ('"{0}" --run-module hermes_cli.computer_use_readiness_canary --hermes-home "{1}"' -f $HermesExe, $HermesHome)
        $exitCode = $LASTEXITCODE
    } else {
        & $HermesExe --run-module hermes_cli.computer_use_readiness_canary --hermes-home $HermesHome
        $exitCode = $LASTEXITCODE
    }
} catch {
    $exitCode = 127
}

if ($exitCode -eq 0) {
    Remove-Item -LiteralPath $failurePath -Force -ErrorAction SilentlyContinue
    exit 0
}

New-Item -ItemType Directory -Force -Path $stateDir | Out-Null
$payload = @{
    schema_version = 1
    host = $env:COMPUTERNAME
    checked_at = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
    ok = $false
    phase = "public-launcher"
    error_class = "LauncherExit"
    exit_code = $exitCode
}
$temporary = "$failurePath.$PID.tmp"
$payload | ConvertTo-Json -Compress | Set-Content -LiteralPath $temporary -Encoding UTF8
Move-Item -LiteralPath $temporary -Destination $failurePath -Force

try {
    eventcreate /T ERROR /ID 100 /L APPLICATION /SO HermesComputerUse `
        /D ("Hermes computer-use readiness mismatch; host={0}; profile=all; phase=public-launcher; error=LauncherExit; exit={1}" -f $env:COMPUTERNAME, $exitCode) `
        *> $null
} catch {}
exit $exitCode
