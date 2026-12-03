<#
  testar.ps1 - arranca o lider e as replicas do Sprint E2-03 para testar.

  Com Discord (precisa do tpf-lider\bot.properties preenchido):
      powershell -ExecutionPolicy Bypass -File .\testar.ps1

  Sem Discord (o lider fica NESTA janela, em modo consola, e os tokens sao gerados sozinhos):
      powershell -ExecutionPolicy Bypass -File .\testar.ps1 -Consola

  Opcoes: -N 3 (numero de replicas)   -QuotaMB 8 (quota de cada replica)

  Os dois modos usam a mesma pasta do lider (tpf-lider), por isso uma replica registada num
  modo continua registada no outro e ja nao precisa de token.
#>
param([switch]$Consola, [int]$N = 3, [int]$QuotaMB = 8)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)

$raiz    = $PSScriptRoot
$lider   = Join-Path $raiz 'tpf-lider'
$replica = Join-Path $raiz 'tpf-replica'
$url     = 'ws://localhost:8765'
$quota   = [long]$QuotaMB * 1024 * 1024
$jvm     = '--enable-native-access=ALL-UNNAMED'

function Write-Passo([string]$texto, [string]$cor = 'Cyan') { Write-Host "[testar] $texto" -ForegroundColor $cor }
function Test-Porta { [bool](Get-NetTCPConnection -LocalPort 8765 -State Listen -ErrorAction SilentlyContinue) }
function Test-Registada([string]$id) { Test-Path (Join-Path $replica "dados-$id\registada") }

# Abre uma janela nova do PowerShell com um titulo, numa pasta, a correr um comando
function Start-Janela([string]$titulo, [string]$pasta, [string]$comando) {
    $script = "`$host.UI.RawUI.WindowTitle = '$titulo'; chcp 65001 > `$null; " +
              "[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding(`$false); " +
              "Set-Location -LiteralPath '$pasta'; $comando"
    $enc = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($script))
    Start-Process powershell -ArgumentList '-NoExit', '-ExecutionPolicy', 'Bypass', '-EncodedCommand', $enc | Out-Null
}

function Start-Replica([string]$id, [string]$token) {
    $cmd = "java $jvm -cp target/classes tpf.ReplicaService $id $url $quota"
    if ($token) { $cmd += " $token" }
    Start-Janela "Replica $id" $replica $cmd
    Write-Passo ("replica $id arrancada numa janela nova" + $(if ($token) { ' (1.o registo, com token)' } else { ' (ja registada, sem token)' })) 'Green'
}

# --- Maven e Java -----------------------------------------------------------
if (-not (Get-Command mvn -ErrorAction SilentlyContinue)) {
    $env:Path += ";$env:USERPROFILE\tools\apache-maven-3.9.9\bin"
}
if (-not (Get-Command mvn -ErrorAction SilentlyContinue)) { throw 'Nao encontro o Maven (mvn). Fecha e volta a abrir o VS Code.' }
if (-not $env:MAVEN_OPTS) { $env:MAVEN_OPTS = '--enable-native-access=ALL-UNNAMED --sun-misc-unsafe-memory-access=allow' }

Write-Passo 'A compilar o lider e a replica...'
Push-Location $lider;   mvn -q compile; $e1 = $LASTEXITCODE; Pop-Location
Push-Location $replica; mvn -q compile; $e2 = $LASTEXITCODE; Pop-Location
if ($e1 -or $e2) { throw 'A compilacao falhou (ver as mensagens acima).' }

$ids = 1..$N | ForEach-Object { "r$_" }

# =============================================================================
# Modo Discord
# =============================================================================
if (-not $Consola) {
    $props = Join-Path $lider 'bot.properties'
    $txt = if (Test-Path $props) { Get-Content $props -Raw } else { '' }
    $tokenOk = $txt -match '(?m)^\s*token\s*=\s*(?!COLAR)\S{20,}'
    $guildOk = $txt -match '(?m)^\s*guild\.id\s*=\s*\d{17,20}\s*$'
    if (-not ($tokenOk -and $guildOk)) {
        Write-Passo 'O bot.properties ainda nao esta preenchido:' 'Yellow'
        if (-not $tokenOk) { Write-Passo '  - falta o token do bot (Developer Portal > Bot > Reset Token, ou pede-o ao colega)' 'Yellow' }
        if (-not $guildOk) { Write-Passo '  - falta o guild.id (Discord > Modo de programador > botao direito no servidor > Copiar ID)' 'Yellow' }
        Write-Passo "Ficheiro: $props" 'Yellow'
        Write-Passo 'Para testar ja sem Discord:  powershell -ExecutionPolicy Bypass -File .\testar.ps1 -Consola' 'Yellow'
        exit 1
    }

    if (Test-Porta) {
        Write-Passo 'Ja ha um lider a correr na porta 8765; uso esse.'
    } else {
        Start-Janela 'Lider (bot do Discord)' $lider 'mvn -q exec:java'
        Write-Passo 'A arrancar o bot numa janela nova (espera por "LeaderBot online")...'
        $t = 0
        while (-not (Test-Porta) -and $t -lt 120) { Start-Sleep 1; $t++ }
        if (-not (Test-Porta)) { Write-Passo 'O bot nao abriu a porta 8765. Ve o erro na janela do bot.' 'Red'; exit 1 }
        Write-Passo 'Bot a correr (hub na porta 8765).' 'Green'
    }

    foreach ($id in $ids) {
        if (Test-Registada $id) { Start-Replica $id $null; continue }
        $tok = Read-Host "Token para $id (escreve /replica-token no #arquivo e cola aqui; Enter para saltar)"
        if ($tok.Trim()) { Start-Replica $id $tok.Trim() }
    }
    Write-Passo 'Pronto. No Discord: /estado mostra as replicas; escreve mensagens no #arquivo e espera uns segundos.' 'Green'
    exit 0
}

# =============================================================================
# Modo consola (sem Discord)
# =============================================================================
if (Test-Porta) { throw 'Ja ha um lider na porta 8765 (o bot ou outra consola). Fecha-o primeiro.' }

Push-Location $lider
mvn -q dependency:build-classpath '-Dmdep.outputFile=target/classpath.txt' | Out-Null
$cp = 'target/classes;' + (Get-Content 'target/classpath.txt' -Raw).Trim()
Pop-Location

[Console]::InputEncoding = New-Object System.Text.UTF8Encoding($false)
$psi = New-Object System.Diagnostics.ProcessStartInfo
$psi.FileName = 'java'
$psi.Arguments = "$jvm -Dstdout.encoding=UTF-8 -Dtpf.selagemMs=2000 -cp `"$cp`" tpf.LiderConsola"
$psi.WorkingDirectory = $lider
$psi.UseShellExecute = $false
$psi.RedirectStandardInput = $true
$psi.RedirectStandardOutput = $true
$psi.StandardOutputEncoding = New-Object System.Text.UTF8Encoding($false)
$p = [System.Diagnostics.Process]::Start($psi)
$host.UI.RawUI.WindowTitle = 'Lider (modo consola)'

# Uma thread copia a saida do lider para esta janela e guarda os tokens que aparecem
$sync = [hashtable]::Synchronized(@{ tokens = [System.Collections.ArrayList]::Synchronized((New-Object System.Collections.ArrayList)) })
$leitor = [powershell]::Create()
[void]$leitor.AddScript({
    param($reader, $sync)
    while ($null -ne ($l = $reader.ReadLine())) {
        if ($l -match '^TOKEN (\S+)') { [void]$sync.tokens.Add($matches[1]) }
        [Console]::WriteLine($l)
    }
}).AddArgument($p.StandardOutput).AddArgument($sync)
$h = $leitor.BeginInvoke()

$porRegistar = @($ids | Where-Object { -not (Test-Registada $_) })
$p.StandardInput.WriteLine('')
foreach ($id in $porRegistar) { $p.StandardInput.WriteLine('token') }
$t = 0
while ($sync.tokens.Count -lt $porRegistar.Count -and -not $p.HasExited -and $t -lt 600) { Start-Sleep -Milliseconds 100; $t++ }
if ($p.HasExited) { throw 'O lider terminou logo no arranque (ver as mensagens acima).' }
if ($sync.tokens.Count -lt $porRegistar.Count) { throw 'O lider nao gerou os tokens a tempo.' }

$i = 0
foreach ($id in $ids) {
    if (Test-Registada $id) { Start-Replica $id $null }
    else { Start-Replica $id $sync.tokens[$i]; $i++ }
}

Write-Host ''
Write-Passo 'Escreve comandos para o lider aqui:' 'Green'
Write-Passo '  estado              -> replicas e chunks'
Write-Passo '  registar <texto>    -> como uma mensagem no #arquivo (sela ao fim de 2 s)'
Write-Passo '  rajada <n>          -> n mensagens seguidas'
Write-Passo '  token               -> token para mais uma replica'
Write-Passo '  remover <id>        -> como /replica-remover'
Write-Passo '  sair                -> termina o lider (as janelas das replicas fecham-se a mao)'
Write-Host ''

while (-not $p.HasExited) {
    $linha = Read-Host
    if ($p.HasExited) { break }
    $p.StandardInput.WriteLine($linha)
    if ($linha.Trim() -eq 'sair') { break }
}
[void]$p.WaitForExit(5000)
Write-Passo 'Lider terminado.'
