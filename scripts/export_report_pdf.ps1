$ErrorActionPreference = 'Stop'
$reportPath = [System.IO.Path]::GetFullPath('docs\Laporan_UAS_KPT_DFS-X.docx')
$pdfPath = [System.IO.Path]::GetFullPath('docs\Laporan_UAS_KPT_DFS-X.pdf')
$tempPdfPath = [System.IO.Path]::GetFullPath('docs\Laporan_UAS_KPT_DFS-X.exporting.pdf')
$word = $null
$document = $null

try {
    $word = New-Object -ComObject Word.Application
    $word.Visible = $false
    $word.DisplayAlerts = 0
    $document = $word.Documents.Open($reportPath, $false, $true)
    $document.ExportAsFixedFormat($tempPdfPath, 17)
    $document.Close(0)
    $document = $null
    $word.Quit()
    $word = $null
    Move-Item -LiteralPath $tempPdfPath -Destination $pdfPath -Force
    Write-Output "PDF exported from $reportPath to $pdfPath"
}
finally {
    if ($document) {
        $document.Close(0)
    }

    if ($word) {
        $word.Quit()
    }

    if (Test-Path -LiteralPath $tempPdfPath) {
        Remove-Item -LiteralPath $tempPdfPath
    }
}
