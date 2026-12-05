$ErrorActionPreference = 'Stop'
$Version = if ($env:VERSION) { $env:VERSION } else { 'dev' }
$Targets = @(
    @{ OS = 'windows'; Arch = 'amd64'; File = 'pulsechaos-windows-amd64.exe' }
    @{ OS = 'darwin'; Arch = 'arm64'; File = 'pulsechaos-darwin-arm64' }
    @{ OS = 'darwin'; Arch = 'amd64'; File = 'pulsechaos-darwin-amd64' }
    @{ OS = 'linux'; Arch = 'amd64'; File = 'pulsechaos-linux-amd64' }
)
$PreviousCGO = $env:CGO_ENABLED
$PreviousOS = $env:GOOS
$PreviousArch = $env:GOARCH
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $null = New-Item -ItemType Directory -Path 'dist' -Force
    $env:CGO_ENABLED = '0'
    foreach ($Target in $Targets) {
        $env:GOOS = $Target.OS
        $env:GOARCH = $Target.Arch
        $Output = Join-Path 'dist' $Target.File
        & go build -trimpath ("-ldflags=-s -w -X main.version=" + $Version) -o $Output './cmd/pulsechaos'
        if ($LASTEXITCODE -ne 0) {
            throw "Go build failed for $($Target.OS)/$($Target.Arch) with exit code $LASTEXITCODE."
        }
        Write-Output $Output
    }
} finally {
    $env:CGO_ENABLED = $PreviousCGO
    $env:GOOS = $PreviousOS
    $env:GOARCH = $PreviousArch
    Pop-Location
}
