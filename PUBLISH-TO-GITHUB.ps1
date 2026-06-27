[CmdletBinding()]
param(
    [string]$Owner = "prokyle123",
    [string]$Repo = "victron-ecoflow-grafana",
    [switch]$Private
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ProjectRoot

function Require-Command([string]$Name) {
    if (-not (Get-Command $Name -ErrorAction SilentlyContinue)) {
        throw "$Name was not found. Install it and reopen PowerShell."
    }
}

Require-Command git
Require-Command gh
gh auth status | Out-Null

$Description = "Self-hosted Raspberry Pi energy monitoring for Victron and EcoFlow, with InfluxDB, Grafana, local dashboards, and solar forecasts."
$Topics = @("victron", "ecoflow", "grafana", "influxdb", "raspberry-pi", "solar", "energy-monitoring", "bluetooth", "smartshunt", "smartsolar", "self-hosted", "off-grid")
$Visibility = if ($Private) { "--private" } else { "--public" }
$FullName = "$Owner/$Repo"
$ReleaseTag = "v2.1.9"
$ReleaseAsset = Join-Path $ProjectRoot "release\victron-ecoflow-grafana-v2.1.9.zip"

if (-not (Test-Path ".git")) {
    git init
    git config user.name | Out-Null
    if ($LASTEXITCODE -ne 0) { git config user.name "Kyle Williams" }
    git config user.email | Out-Null
    if ($LASTEXITCODE -ne 0) { git config user.email "$Owner@users.noreply.github.com" }
    git add --all
    git commit -m "Initial public release: Victron and EcoFlow energy monitoring"
    git branch -M main
}

$Remote = git remote get-url origin 2>$null
if (-not $Remote) {
    gh repo create $FullName $Visibility --source . --remote origin --push
} else {
    git add --all
    $Pending = git status --porcelain
    if ($Pending) { git commit -m "Prepare public release v2.1.9" }
    git branch -M main
    git push -u origin main
}

$RepoEditArgs = @("repo", "edit", $FullName, "--description", $Description, "--homepage", "https://$Owner.github.io/$Repo/")
foreach ($Topic in $Topics) {
    $RepoEditArgs += @("--add-topic", $Topic)
}
& gh @RepoEditArgs

$PagesArgs = @("api", "--method", "POST", "repos/$FullName/pages", "-f", "source[branch]=main", "-f", "source[path]=/docs")
& gh @PagesArgs | Out-Null
if ($LASTEXITCODE -ne 0) {
    $UpdateArgs = @("api", "--method", "PUT", "repos/$FullName/pages", "-f", "source[branch]=main", "-f", "source[path]=/docs")
    & gh @UpdateArgs | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Could not configure GitHub Pages." }
}

if (-not (Test-Path $ReleaseAsset)) { throw "Release asset was not found: $ReleaseAsset" }

& gh release view $ReleaseTag --repo $FullName | Out-Null
$ExistingRelease = ($LASTEXITCODE -eq 0)
if (-not $ExistingRelease) {
    gh release create $ReleaseTag $ReleaseAsset --repo $FullName --title "Victron + EcoFlow Grafana v2.1.9" --notes-file "RELEASE_NOTES_v2.1.9.md" --target main
    if ($LASTEXITCODE -ne 0) { throw "Could not create the GitHub release." }
} else {
    gh release upload $ReleaseTag $ReleaseAsset --repo $FullName --clobber
    if ($LASTEXITCODE -ne 0) { throw "Could not update the GitHub release asset." }
}

Write-Host ""
Write-Host "Published: https://github.com/$FullName" -ForegroundColor Green
Write-Host "Pages:     https://$Owner.github.io/$Repo/" -ForegroundColor Green
Write-Host "Release:   https://github.com/$FullName/releases/tag/$ReleaseTag" -ForegroundColor Green
Write-Host ""
Write-Host "GitHub Pages will appear at the URL after GitHub finishes its initial build." -ForegroundColor Yellow
