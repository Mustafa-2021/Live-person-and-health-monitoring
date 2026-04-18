$u = New-Object System.Net.Sockets.UdpClient 5005
$e = New-Object System.Net.IPEndPoint([System.Net.IPAddress]::Any, 0)
Write-Host "Listening on port 5005..."
try {
    $data = $u.Receive([ref]$e)
    Write-Host ("Received {0} bytes from {1}" -f $data.Length, $e.Address)
} finally {
    $u.Close()
}
