# Upload one or more registration files to the incoming bucket (Windows PowerShell).
# Usage:
#   .\scripts\upload.ps1 -Stack course-reg -Files test-data\T01-valid-registration.json
#   .\scripts\upload.ps1 -Stack course-reg -Files test-data\C2a-same-student-race.json,test-data\C2b-same-student-race.json
param(
    [Parameter(Mandatory = $true)][string]$Stack,
    [Parameter(Mandatory = $true)][string[]]$Files,
    [string]$Region = ""
)
$ErrorActionPreference = "Stop"
$regionArgs = @()
if ($Region) { $regionArgs = @("--region", $Region) }

$bucket = aws cloudformation describe-stacks --stack-name $Stack @regionArgs `
    --query "Stacks[0].Outputs[?OutputKey=='IncomingBucketName'].OutputValue" --output text
if (-not $bucket -or $bucket -eq "None") { throw "IncomingBucketName output not found for stack $Stack" }

# Start all uploads at (almost) the same time so race scenarios really race.
$stamp = Get-Date -Format "HHmmss"
$jobs = foreach ($file in $Files) {
    $key = "incoming/$stamp-$(Split-Path $file -Leaf)"
    Start-Job -ScriptBlock {
        param($f, $b, $k, $r)
        aws s3 cp $f "s3://$b/$k" @r | Out-Null
        "Uploaded $f -> s3://$b/$k"
    } -ArgumentList (Resolve-Path $file).Path, $bucket, $key, $regionArgs
}
$jobs | Wait-Job | Receive-Job
$jobs | Remove-Job
Write-Host "Watch the executions in the Step Functions console."
