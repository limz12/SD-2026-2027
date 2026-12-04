# =============================================================================
# Script para arrancar uma réplica do TPF (Sprint E2-04)
#
# Uso: .\iniciar-replica.ps1
#
# O script pede o ID da réplica e (opcionalmente) o token, e depois executa
# o ReplicaService com os parâmetros fornecidos.
# =============================================================================

# Diretório do módulo da réplica
$moduloReplica = Join-Path -Path $PSScriptRoot -ChildPath "tpf-replica"
$diretorioClasses = Join-Path -Path $moduloReplica -ChildPath "target\classes"

if (!(Test-Path -Path $diretorioClasses)) {
    Write-Error "Diretório de classes não encontrado: $diretorioClasses"
    Write-Error "Compila primeiro com: cd tpf-replica && mvn compile"
    exit 1
}

Write-Host "=== Arranque da Réplica TPF (E2-04) ===" -ForegroundColor Cyan
Write-Host ""

# Perguntar o ID da réplica
$id = Read-Host "ID da réplica (ex. A, B, C, D)"
if ([string]::IsNullOrWhiteSpace($id)) {
    Write-Error "O ID da réplica é obrigatório."
    exit 1
}

# Perguntar a URL do líder (com valor predefinido)
$url = Read-Host "URL WebSocket do líder" "ws://localhost:8765"
if ([string]::IsNullOrWhiteSpace($url)) {
    $url = "ws://localhost:8765"
}

# Perguntar a quota (com valor predefinido de 10 MB)
$quotaTexto = Read-Host "Quota em bytes" "10485760"
if ([string]::IsNullOrWhiteSpace($quotaTexto)) {
    $quotaTexto = "10485760"
}
try {
    $quota = [long]::Parse($quotaTexto)
} catch {
    Write-Error "Quota inválida: $quotaTexto"
    exit 1
}

# Perguntar o token (opcional)
$token = Read-Host "Token de uso único (deixe em branco se não tiver)"

# Construir os argumentos
$argumentos = @($id, $url, $quota.ToString())
if (-not [string]::IsNullOrWhiteSpace($token)) {
    $argumentos += $token
}

Write-Host ""
Write-Host "A executar: java -cp `"$diretorioClasses`" tpf.ReplicaService $($argumentos -join ' ')" -ForegroundColor Yellow
Write-Host ""

# Executar o ReplicaService
java -cp "$diretorioClasses" tpf.ReplicaService @argumentos
