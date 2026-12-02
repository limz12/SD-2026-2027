$ErrorActionPreference = 'Stop'

$replica = Join-Path (Split-Path -Parent $PSScriptRoot) 'tpf-replica'
$classesReplica = Join-Path $replica 'target\classes'
$fonte = Join-Path $PSScriptRoot 'QuotaStore.java'
$classesEnsaio = Join-Path ([System.IO.Path]::GetTempPath()) ('tpf-quota-build-' + [guid]::NewGuid().ToString('N'))

if (-not (Test-Path -LiteralPath (Join-Path $classesReplica 'tpf\ReplicaService.class'))) {
    throw 'Compila primeiro tpf-replica com Maven.'
}

New-Item -ItemType Directory -Path $classesEnsaio | Out-Null
& javac -cp $classesReplica -d $classesEnsaio $fonte
if ($LASTEXITCODE -ne 0) { throw 'Falha ao compilar o cliente de teste.' }

& java -cp "$classesEnsaio;$classesReplica" tpf.QuotaStore
if ($LASTEXITCODE -ne 0) { throw 'O ensaio de quota falhou.' }
