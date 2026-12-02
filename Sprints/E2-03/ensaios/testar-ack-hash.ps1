$ErrorActionPreference = 'Stop'

$lider = Join-Path (Split-Path -Parent $PSScriptRoot) 'tpf-lider'
$classesLider = Join-Path $lider 'target\classes'
$fonte = Join-Path $PSScriptRoot 'AckHashInvalido.java'
$jarWebSocket = Join-Path $env:USERPROFILE '.m2\repository\org\java-websocket\Java-WebSocket\1.6.0\Java-WebSocket-1.6.0.jar'
$classesEnsaio = Join-Path ([System.IO.Path]::GetTempPath()) ('tpf-ack-build-' + [guid]::NewGuid().ToString('N'))

if (-not (Test-Path -LiteralPath (Join-Path $classesLider 'tpf\EscritaReplicada.class'))) {
    throw 'Compila primeiro tpf-lider com Maven.'
}
if (-not (Test-Path -LiteralPath $jarWebSocket)) {
    throw 'Dependencia Java-WebSocket nao encontrada no repositorio Maven local.'
}

New-Item -ItemType Directory -Path $classesEnsaio | Out-Null
$classpath = "$classesEnsaio;$classesLider;$jarWebSocket"
& javac -cp "$classesLider;$jarWebSocket" -d $classesEnsaio $fonte
if ($LASTEXITCODE -ne 0) { throw 'Falha ao compilar o ensaio de ACK.' }

& java -cp $classpath tpf.AckHashInvalido
if ($LASTEXITCODE -ne 0) { throw 'O ensaio de ACK falhou.' }
