$ErrorActionPreference = 'Stop'

$projeto = $PSScriptRoot
$repositorio = (Resolve-Path -LiteralPath (Join-Path $projeto '../../..')).Path
$dados = Join-Path $projeto 'dados-lider'
$pom = Join-Path $projeto 'pom.xml'

$mavenLocal = Join-Path $projeto '../../.tools/apache-maven-3.9.16/bin/mvn.cmd'
$maven = if (Get-Command mvn -ErrorAction SilentlyContinue) {
    (Get-Command mvn).Source
} elseif (Test-Path -LiteralPath $mavenLocal) {
    (Resolve-Path -LiteralPath $mavenLocal).Path
} else {
    Write-Error 'Maven nao encontrado no PATH nem em Sprints/.tools.'
    exit 1
}

if (-not (Get-Command java -ErrorAction SilentlyContinue)) {
    Write-Error 'Java nao encontrado no PATH.'
    exit 1
}

Write-Host "Pasta de dados: $dados"
Write-Host 'A chave existente sera reutilizada; se nao existir, o lider tentara cria-la.'

Push-Location -LiteralPath $repositorio
try {
    & $maven -f $pom "-Dtpf.dataDir=$dados" '-Dexec.mainClass=tpf.LeaderBot' compile 'org.codehaus.mojo:exec-maven-plugin:3.5.0:java'
    exit $LASTEXITCODE
} finally {
    Pop-Location
}
