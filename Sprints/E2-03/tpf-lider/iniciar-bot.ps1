[CmdletBinding()]
param(
    [ValidateNotNullOrEmpty()]
    [string]$PastaDados = (Join-Path $PSScriptRoot 'dados-lider'),
    [hashtable]$Propriedades = @{}
)

$ErrorActionPreference = 'Stop'

$projeto = $PSScriptRoot
$dados = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($PastaDados)
$pom = Join-Path $projeto 'pom.xml'

if (-not (Get-Command mvn -ErrorAction SilentlyContinue)) {
    throw 'Maven nao encontrado no PATH.'
}

if (-not (Get-Command java -ErrorAction SilentlyContinue)) {
    throw 'Java nao encontrado no PATH.'
}

$argumentos = @('-f', $pom, "-Dtpf.dataDir=$dados", '-Dexec.mainClass=tpf.LeaderBot')
foreach ($nome in $Propriedades.Keys) {
    if ($nome -cnotmatch '^tpf\.[a-zA-Z][a-zA-Z0-9]*$' -or $nome -ceq 'tpf.dataDir') {
        throw 'Usa nomes tpf.* em -Propriedades e -PastaDados para definir tpf.dataDir.'
    }

    $valor = [string]::Format([Globalization.CultureInfo]::InvariantCulture, '{0}', $Propriedades[$nome])
    $argumentos += "-D$nome=$valor"
}
$argumentos += @('compile', 'org.codehaus.mojo:exec-maven-plugin:3.5.0:java')

Write-Host "Pasta de dados: $dados"
Write-Host 'A chave existente sera reutilizada; se nao existir, o lider tentara cria-la.'

Push-Location -LiteralPath $projeto
try {
    & mvn @argumentos
    $resultado = $LASTEXITCODE
} finally {
    Pop-Location
}

exit $resultado
