$f=Get-ChildItem 'C:\Users\lmapl\Downloads\universidade_3ano\Sprints\E2-04\tpf-replica\dados-B' -Filter '*.bin' | Select-Object -First 1
if(-not $f){throw 'Nenhum chunk em B'}
Copy-Item -LiteralPath $f.FullName -Destination ($f.FullName+'.bak') -Force
$b=[IO.File]::ReadAllBytes($f.FullName)
if($b.Length -lt 1){throw 'Chunk vazio'}
$b[0]=[byte]($b[0] -bxor 1)
[IO.File]::WriteAllBytes($f.FullName,$b)
Write-Output ('ADULTERADO='+$f.Name)