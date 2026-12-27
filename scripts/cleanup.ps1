# Remove every AWS resource of the stack after the demo (Windows PowerShell).
# Usage: .\scripts\cleanup.ps1 -Stack course-reg [-Region eu-central-1]
param(
    [Parameter(Mandatory = $true)][string]$Stack,
    [string]$Region = ""
)
$ErrorActionPreference = "Stop"
$regionArgs = @()
if ($Region) { $regionArgs = @("--region", $Region) }

function Get-Output([string]$key) {
    aws cloudformation describe-stacks --stack-name $Stack @regionArgs `
        --query "Stacks[0].Outputs[?OutputKey=='$key'].OutputValue" --output text
}

foreach ($key in @("IncomingBucketName", "ReportsBucketName")) {
    $bucket = Get-Output $key
    if ($bucket -and $bucket -ne "None") {
        Write-Host "Emptying s3://$bucket ..."
        aws s3 rm "s3://$bucket" --recursive @regionArgs
    }
}

Write-Host "Deleting stack $Stack ..."
sam delete --stack-name $Stack @regionArgs --no-prompts
Write-Host "Done. The Lambda and workflow log groups were part of the stack and have been deleted too."
