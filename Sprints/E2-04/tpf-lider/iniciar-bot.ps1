[CmdletBinding()]
param(
    [ValidateNotNullOrEmpty()]
    [string]$PastaDados = (Join-Path $PSScriptRoot 'dados-lider'),
    [hashtable]$Propriedades = @{},
    [ValidateRange(1, 9223372036854775807)]
    [long]$ReconciliacaoMs,
    [ValidateRange(1, 9223372036854775807)]
    [long]$ManifestoMs,
    [ValidateRange(1, 9223372036854775807)]
    [long]$EsperaManifestoMs,
    [ValidateRange(1, 2147483647)]
    [int]$ReparacoesPorRonda
)

$ErrorActionPreference = 'Stop'

$projeto = $PSScriptRoot
$dados = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($PastaDados)
$pom = Join-Path $projeto 'pom.xml'

$propriedadesEfetivas = @{}
foreach ($entrada in $Propriedades.GetEnumerator()) {
    $propriedadesEfetivas[[string]$entrada.Key] = $entrada.Value
}
if ($PSBoundParameters.ContainsKey('ReconciliacaoMs')) {
    $propriedadesEfetivas['tpf.reconciliacao'] = $ReconciliacaoMs
}
if ($PSBoundParameters.ContainsKey('ManifestoMs')) {
    $propriedadesEfetivas['tpf.manifesto'] = $ManifestoMs
}
if ($PSBoundParameters.ContainsKey('EsperaManifestoMs')) {
    $propriedadesEfetivas['tpf.esperaManifesto'] = $EsperaManifestoMs
}
if ($PSBoundParameters.ContainsKey('ReparacoesPorRonda')) {
    $propriedadesEfetivas['tpf.reparacoes'] = $ReparacoesPorRonda
}

if (-not (Get-Command mvn -ErrorAction SilentlyContinue)) {
    throw 'Maven nao encontrado no PATH.'
}

if (-not (Get-Command java -ErrorAction SilentlyContinue)) {
    throw 'Java nao encontrado no PATH.'
}

if (-not (Test-Path -LiteralPath $pom -PathType Leaf)) {
    throw "pom.xml nao encontrado em: $projeto"
}

New-Item -ItemType Directory -Force -Path $dados | Out-Null

$chave = Join-Path $dados 'master.key'
$catalogo = Join-Path $dados 'catalogo.txt'
$recuperacaoTotal = (Test-Path -LiteralPath $chave -PathType Leaf) -and
    (-not (Test-Path -LiteralPath $catalogo -PathType Leaf))

$argumentos = @('-f', $pom, "-Dtpf.dataDir=$dados", '-Dexec.mainClass=tpf.LeaderBot')
foreach ($nome in $propriedadesEfetivas.Keys) {
    if ($nome -cnotmatch '^tpf\.[a-zA-Z][a-zA-Z0-9]*$' -or $nome -ceq 'tpf.dataDir') {
        throw 'Usa nomes tpf.* em -Propriedades e -PastaDados para definir tpf.dataDir.'
    }

    $valor = [string]::Format([Globalization.CultureInfo]::InvariantCulture, '{0}', $propriedadesEfetivas[$nome])
    $argumentos += "-D$nome=$valor"
}
$argumentos += @('compile', 'org.codehaus.mojo:exec-maven-plugin:3.5.0:java')

Write-Host "Pasta de dados: $dados"
Write-Host 'A chave existente sera reutilizada; se nao existir, o lider tentara cria-la.'
if ($recuperacaoTotal) {
    Write-Host 'Recuperacao total detetada: master.key existe e catalogo.txt nao existe.'
    Write-Host 'No arranque, o LeaderBot ira selecionar o manifesto autenticado mais recente.'
}
if ($propriedadesEfetivas.Count -gt 0) {
    Write-Host 'Propriedades E2-04/configuracao adicionais:'
    foreach ($nome in ($propriedadesEfetivas.Keys | Sort-Object)) {
        Write-Host ("  -D{0}={1}" -f $nome, $propriedadesEfetivas[$nome])
    }
}

Push-Location -LiteralPath $projeto
try {
    & mvn @argumentos
    $resultado = $LASTEXITCODE
} finally {
    Pop-Location
}

exit $resultado
