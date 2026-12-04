# TPF Líder (`tpf-lider`)

## E2-04: manutenção, manifesto e recuperação

O reconciliador executa cada `tpf.reconciliacao` ms num executor próprio e, por esta ordem,
repõe sub-replicações, remove excesso, executa um desafio de posse aleatório por ronda e publica
o manifesto cifrado. O intervalo do manifesto usa `tpf.manifesto` (predefinição 30000 ms); foi escolhido
como compromisso entre frescura do catálogo e tráfego de difusão.

O catálogo usa um formato binário `TPF-CATALOG-1`, com cada entrada: chunkId, LSN inicial/final,
tamanho, número de réplicas e IDs ordenados. A `paraManifesto/deManifesto` escreve e substitui
atomicamente `catalogo.txt`. Cada manifesto é cifrado pelo mesmo `ChunkCrypto/AES-256-GCM/HKDF`
dos chunks; o hash e a tag GCM são autenticados antes da reconstrução.

`/recuperar` usa `Recovery.recuperar(de, ate)`, obtendo apenas os chunks das réplicas, verificando
`SHA-256(dados cifrados) == chunkId` antes de abrir com GCM e filtrando por LSN.
No Discord, executa `/recuperar` e preenche `de` e `ate` com LSNs positivos inclusivos.
A resposta inclui os registos, réplicas consultadas, falhas de integridade e intervalos em falta;
um timeout numa réplica faz o pedido avançar para a seguinte.
`Recovery.recuperarTudo` escolhe o manifesto autenticado de versão máxima e ignora versões antigas
adulteradas. Os dados ainda no chunk aberto ou selados sem ACK durável podem perder-se dentro da
janela aproximada `SELAGEM_MS + ACK_TIMEOUT_MS`, ou seja, cerca de 9 segundos.

Os desafios de posse são calculados no momento da selagem e guardados em `desafios.txt` com
`chunkId;inicio;comprimento;nonce;esperado`. Cada nonce é usado uma única vez.

## Implementação E2-02: formato e validação

### Recuperação local após interrupção

No arranque, antes de ligar ao Discord, o líder valida `registos.log`, autentica os pares `.bin`/`.hdr` e compara os registos abertos com a sequência do log. Os chunks existentes devem formar um prefixo sem lacunas nem sobreposição. Eventos `REGISTO` e `SELADO` em falta são acrescentados depois da verificação; eventos contraditórios interrompem o arranque. Os registos finais ainda não selados são reconstruídos a partir do log e selados imediatamente sem voltar a escrevê-los no log.

A publicação escreve e força ficheiros `.bin.tmp` e `.hdr.tmp`, cria um marcador `.pending` e publica cada parte através de `ATOMIC_MOVE`. Após gravar `SELADO`, remove o marcador. Se o processo parar durante a publicação e o marcador existir, o arranque autentica as partes disponíveis e termina a publicação. Um par final incompleto sem marcador, um chunk inválido ou eventos incoerentes interrompem o arranque e preservam os ficheiros para análise. Temporários sem marcador, por exemplo de uma falha antes da publicação, não são tratados como chunks e são preservados. Os movimentos atómicos têm de ser suportados pelo sistema de ficheiros; `force(true)` não garante por si só a persistência dos metadados do diretório em todas as plataformas.

Se `master.key` não existir mas houver dados anteriores, o líder recusa gerar outra chave. Não substituir nem apagar uma chave para reparar o arranque.

O chunk serializado usa ordem de bytes big-endian: inteiro de 4 bytes com o tamanho útil total (incluindo cabeçalho), inteiro de 4 bytes com o número de registos, e para cada registo um inteiro de 4 bytes com o comprimento seguido da linha `Registo.toLine()` em UTF-8. A representação é preenchida com bytes zero até ao múltiplo de `PAD_BYTES`; o tamanho útil permite ignorar o padding. `CHUNK_MAX_BYTES` inclui os campos estruturais e exclui o padding. O ficheiro cifrado inclui ainda a tag GCM de 16 bytes, pelo que o tamanho do `.bin` não é necessariamente múltiplo de `PAD_BYTES`.

O cabeçalho `.hdr` contém uma linha `keyVersion;salt;nonce`: versão decimal, salt em Base64 e nonce em Base64. A versão é codificada em 4 bytes big-endian na AAD. A AAD concatena UTF-8 de `tpf-v1`, versão, salt e nonce. A derivação HKDF usa `tpf-chunk-v1` em UTF-8. O nome do `.bin` é o SHA-256 hexadecimal do seu conteúdo, incluindo a tag.

O ficheiro `eventos-lider.txt` regista `instante;REGISTO;lsn=<n>` e `instante;SELADO;chunkId=<id>;lsn=<primeiro>..<último>;tamanho=<bytes cifrados>`. As entradas de texto usam IDs numéricos Discord para autor e canal. Mensagens sem texto, mensagens de bots e webhooks são ignoradas.

Em PowerShell, a partir da pasta `tpf-lider`, `mvn test` executa os testes automáticos e `./iniciar-bot.ps1` inicia o bot com a pasta `dados-lider`. As variáveis do Discord são procuradas em `Sprints/E2-03/tpf-lider/src/main/java/tpf/.env`, relativamente à raiz do repositório.

Bot líder desenvolvido em **Java 17+**, utilizando a biblioteca **JDA (Java Discord API)**, responsável pela receção e encaminhamento dos comandos e mensagens do canal `#arquivo`.

O projeto prevê também a gestão de registos organizados em chunks, incluindo mecanismos de selagem, padding e cifra AES-GCM.

## 1. Pré-requisitos

- Java 17 ou superior.
- Maven instalado.
- Bot criado no [Discord Developer Portal](https://discord.com/developers/applications), com a opção **Message Content Intent** ativada.
- Servidor de teste Discord com o canal de texto `#arquivo` e o cargo `admin-arquivo`.
- Uma pasta de dados persistente para armazenar a chave mestra do líder.

## 2. Configuração do Discord

Na pasta `Sprints/E2-03/tpf-lider/src/main/java/tpf`, criar um ficheiro denominado `.env`. O script inicia o líder a partir da pasta `tpf-lider` do E2-03, onde os caminhos relativos usados pelo projeto são resolvidos.

Definir as seguintes variáveis:

```env
BOT_TOKEN=teu_token_do_discord_aqui
GUILD_ID=id_do_teu_servidor_aqui
```

Não colocar espaços em torno do sinal `=`.

O token do Discord é uma credencial privada e não deve ser incluído no repositório Git.

O ficheiro `.env` deve estar excluído do controlo de versões.

## 3. Pasta de dados do líder

O líder utiliza uma pasta persistente para guardar a sua chave mestra.

A localização é definida através da propriedade JVM obrigatória:

`tpf.dataDir`

**Esta propriedade deve conter um caminho absoluto.**

Por exemplo, no Windows:

```text
C:\Projetos\TPF\tpf-lider\dados-lider
```

A chave mestra fica armazenada em:

```text
C:\Projetos\TPF\tpf-lider\dados-lider\master.key
```

### 3.1. Porquê utilizar um caminho absoluto?

Um caminho relativo, como `dados-lider/master.key`, depende da pasta de execução do processo Java.

Se o programa for iniciado a partir de outra pasta, poderá criar uma chave diferente, deixando de conseguir derivar as chaves necessárias para decifrar chunks antigos.

Para evitar esse problema, o `LeaderBot` exige que `tpf.dataDir` seja definida explicitamente e contenha um caminho absoluto.

**A mesma pasta de dados deve ser utilizada em todos os arranques do líder.**

Não alterar a localização da chave entre execuções, exceto numa migração controlada que preserve o ficheiro original.

### 3.2. Falta de configuração

Se `tpf.dataDir` não estiver definida, estiver vazia ou contiver um caminho relativo, o arranque é rejeitado.

O programa não estabelece ligação ao Discord e termina com um código de saída diferente de zero.

## 4. Gestão da chave mestra — `MasterKey`

A classe `MasterKey` é responsável por carregar ou criar uma chave mestra persistente de **32 bytes (256 bits)**.

O ficheiro utilizado é:

`<tpf.dataDir>/master.key`

### 4.1. Primeiro arranque

Se o ficheiro `master.key` não existir:

1. O líder gera 32 bytes aleatórios utilizando `SecureRandom`.
2. Cria o ficheiro sem substituir outro ficheiro existente.
3. Aplica e verifica as permissões de acesso.
4. Guarda os 32 bytes e força a escrita no disco.
5. Disponibiliza a chave ao restante sistema.

Se alguma destas operações falhar, o arranque é interrompido.

### 4.2. Arranques seguintes

Se `master.key` já existir:

1. Verifica que corresponde a um ficheiro regular.
2. Verifica as permissões de acesso.
3. Lê a chave existente.
4. Confirma que contém exatamente 32 bytes.
5. Reutiliza a mesma chave.

Uma chave existente não é substituída automaticamente.

Se o ficheiro estiver corrompido, tiver um tamanho incorreto ou não puder ser lido, o líder rejeita o arranque.

**Não apagar nem regenerar `master.key` para resolver um erro de inicialização.** A chave existente poderá ser necessária para decifrar chunks anteriormente armazenados.

### 4.3. Proteção da chave

A chave mestra não deve:

- Ser apresentada na consola.
- Ser incluída em mensagens de erro.
- Ser enviada para o Discord.
- Ser incluída no repositório Git.
- Ser substituída automaticamente após uma falha.

A classe `MasterKey` procura garantir acesso restrito ao dono do ficheiro.

Em sistemas POSIX, utiliza permissões equivalentes a `0600`.

No Windows, utiliza as interfaces ACL disponibilizadas pelo Java e rejeita configurações que não satisfaçam a política de acesso definida.

A validação realizada em Java não constitui uma auditoria completa das permissões efetivas do Windows. A configuração deve ser validada no ambiente onde o líder é executado.

No PowerShell, é possível inspecionar as permissões com:

```powershell
icacls "C:\Projetos\TPF\tpf-lider\dados-lider\master.key"
```

O diretório de dados também deve estar protegido contra alterações por utilizadores não autorizados.

### 4.4. Proteção no Git

O ficheiro `.gitignore` da raiz do repositório deve conter:

```gitignore
**/dados-lider/master.key
```

Esta regra exclui a chave sem impedir que as classes Java sejam acompanhadas pelo Git.

Para verificar a regra, executar na raiz do repositório:

```powershell
git check-ignore -v tpf-lider/dados-lider/master.key
```

A regra deve ser configurada antes de gerar a chave.

Se a chave já estiver a ser acompanhada pelo Git, adicioná-la ao `.gitignore` não a remove automaticamente do índice nem do histórico.

## 5. Configuração em `Wire`

A classe `tpf.Wire` centraliza a configuração dos chunks e da replicação. Cada projeto (`tpf-lider` e `tpf-replica`) mantém a sua cópia de `Wire.java` e `MensagemWire.java` em `src/main/java/tpf`, como nos sprints anteriores. Alterações ao protocolo comum têm de ser aplicadas nas duas cópias.

| Constante | Propriedade JVM | Valor predefinido | Descrição |
|---|---|---|---|
| `CHUNK_MAX_BYTES` | `tpf.chunkMaxBytes` | 65536 bytes | Limiar de selagem por tamanho, antes do padding |
| `PAD_BYTES` | `tpf.padBytes` | 4096 bytes | Múltiplo utilizado no padding |
| `SELAGEM_MS` | `tpf.selagemMs` | 5000 ms | Tempo máximo desde o primeiro registo do chunk aberto |
| `PORTO` | `tpf.porto` | 8765 | Porto do hub WebSocket |
| `PERIODO_HB_MS` | `tpf.periodo` | 2000 ms | Intervalo entre heartbeats |
| `SUSPEITA_MS` | `tpf.suspeita` | 6000 ms | Tempo sem heartbeat para declarar a réplica suspeita |
| `MORTA_MS` | `tpf.morta` | 10000 ms | Tempo sem heartbeat para declarar a réplica morta |
| `TOKEN_VALIDADE_MS` | `tpf.tokenValidade` | 600000 ms | Validade de um token de registo |
| `R` | `tpf.r` | 3 | Número pretendido de cópias por chunk |
| `W_MIN` | `tpf.wMin` | 2 | Mínimo absoluto de confirmações para a durabilidade |
| `ACK_TIMEOUT_MS` | `tpf.ackTimeout` | 4000 ms | Prazo para receber confirmações numa ronda |
| `MAX_RONDAS` | `tpf.maxRondas` | 3 | Número máximo de rondas de colocação por chunk |
| `MARGEM_BYTES` | `tpf.margem` | 65536 bytes | Espaço livre adicional exigido para a colocação |
| `ALFA` | `tpf.alfa` | 1.0 | Expoente do espaço livre na pontuação de colocação |
| `BACKOFF_MIN_MS` | `tpf.backoffMin` | 1000 ms | Espera inicial para tentar religar |
| `BACKOFF_MAX_MS` | `tpf.backoffMax` | 30000 ms | Limite da espera entre tentativas de religação |

Quando uma propriedade opcional não é fornecida, utiliza-se o respetivo valor predefinido.

Se uma propriedade reconhecida tiver um valor inválido, o arranque é rejeitado.

O `LeaderBot` também rejeita propriedades JVM desconhecidas que comecem por `tpf.`, evitando que erros no nome passem despercebidos.

O número de confirmações para considerar um chunk durável é o maior entre `W_MIN` e a maioria de `R`. Por exemplo, com `-Dtpf.r=5 -Dtpf.wMin=2` são necessárias três confirmações.

## 6. Execução do líder

Antes de iniciar o líder, garantir que:

- O ficheiro `.env` está corretamente configurado.
- A propriedade `tpf.dataDir` aponta para a pasta persistente pretendida.
- A chave mestra, caso exista, é válida.
- As permissões do ficheiro e da pasta de dados são adequadas.
- As dependências JDA estão disponíveis no ambiente de execução.

### 6.1. Compilação com Maven

Na pasta `tpf-lider`, executar:

```powershell
mvn clean compile
```

Este comando compila o líder para Java 17. Para compilar o projeto da réplica, correr o mesmo comando na pasta `tpf-replica`.

### 6.2. Arranque com Java

O comando seguinte pressupõe que as classes estão em `target/classes` e que as dependências necessárias foram disponibilizadas em `target/dependency`.

```powershell
java "-Dtpf.dataDir=C:\Projetos\TPF\tpf-lider\dados-lider" -cp "target/classes;target/dependency/*" tpf.LeaderBot
```

A pasta `target/dependency` não é necessariamente criada por `mvn clean compile`. A forma de disponibilizar as dependências depende da configuração Maven do projeto.

Se o projeto for executado através do VS Code ou de outra ferramenta, a propriedade `tpf.dataDir` deve ser adicionada aos argumentos JVM da configuração de execução.

### 6.3. Arranque com configuração personalizada

Exemplo com parâmetros dos chunks diferentes dos predefinidos:

```powershell
java "-Dtpf.dataDir=C:\Projetos\TPF\tpf-lider\dados-lider" -Dtpf.chunkMaxBytes=32768 -Dtpf.padBytes=2048 -Dtpf.selagemMs=3000 -cp "target/classes;target/dependency/*" tpf.LeaderBot
```

Neste exemplo:

- A pasta de dados é definida explicitamente.
- O limiar de selagem é de 32768 bytes.
- O padding utiliza múltiplos de 2048 bytes.
- A selagem temporal ocorre 3000 ms depois do primeiro registo do chunk aberto.

### 6.4. Execução através de JAR

A execução com `java -jar` só é válida se o projeto Maven estiver configurado para produzir um JAR executável, incluindo a definição da classe principal e o acesso às dependências necessárias.

Se esse empacotamento for configurado, a execução poderá seguir uma estrutura semelhante a:

```powershell
java "-Dtpf.dataDir=C:\Projetos\TPF\tpf-lider\dados-lider" -jar target/tpf-lider.jar
```

O nome e a localização do JAR dependem da configuração real do `pom.xml`.

## 7. Ordem de arranque do `LeaderBot`

O arranque respeita a seguinte sequência:

1. Validar os nomes das propriedades JVM `tpf.*`.
2. Inicializar e validar os parâmetros de `Wire`.
3. Obter e validar o caminho absoluto de `tpf.dataDir`.
4. Carregar ou criar a chave mestra através de `MasterKey`.
5. Verificar que a chave tem 32 bytes e que as permissões cumprem a política definida.
6. Carregar o log, os chunks selados, o catálogo e o registo de chaves públicas.
7. Iniciar o hub WebSocket e a fila de escrita replicada.
8. Obter `BOT_TOKEN` e `GUILD_ID` e inicializar a ligação ao Discord através de JDA.
9. Confirmar a disponibilidade do servidor Discord e registar os comandos do bot.

Se a configuração ou a inicialização da chave mestra falhar, a ligação ao Discord não é iniciada.

O processo termina com código de saída diferente de zero, permitindo que ferramentas externas identifiquem a falha.

## 8. Critério de tamanho — `CHUNK_MAX_BYTES`

`CHUNK_MAX_BYTES` representa o limiar aplicado ao tamanho, em bytes, da representação binária serializada do conteúdo do chunk, antes do padding e da cifra AES-GCM.

A contagem inclui:

- Os bytes que representam os registos.
- Os campos estruturais internos da serialização.
- Os identificadores, comprimentos, contadores ou delimitadores integrados na representação binária.
- Qualquer outro byte produzido pelo serializador como parte do conteúdo do chunk.

A contagem exclui:

- Os bytes acrescentados pelo padding.
- O nonce e a tag de autenticação AES-GCM.
- Outros metadados externos à representação serializada.
- A sobrecarga adicional de armazenamento ou transporte.

A selagem é desencadeada quando a inclusão de um registo faz o tamanho serializado atingir ou ultrapassar `CHUNK_MAX_BYTES`.

Os registos são indivisíveis. O último registo pode, por isso, fazer o chunk ultrapassar o limiar configurado.

`CHUNK_MAX_BYTES` é um **limiar de selagem**, não uma garantia de tamanho máximo absoluto do ficheiro cifrado.

## 9. Critério temporal — `SELAGEM_MS`

`SELAGEM_MS` define o tempo máximo durante o qual um chunk pode permanecer aberto depois de receber o seu primeiro registo.

A contagem começa no momento em que o primeiro registo é acrescentado ao chunk anteriormente vazio.

O temporizador:

- Não começa no arranque da aplicação.
- Não começa na criação de um chunk vazio.
- Não é reiniciado quando chegam novos registos ao mesmo chunk.
- É reiniciado apenas quando um novo chunk recebe o seu primeiro registo.

Quando o tempo decorrido atinge `SELAGEM_MS`, o chunk deve ser selado, mesmo que não tenha atingido `CHUNK_MAX_BYTES`.

A selagem por tempo e por tamanho são condições alternativas: basta uma delas ser satisfeita.

Um chunk vazio não é selado apenas por ter decorrido o intervalo temporal.

## 10. Padding — `PAD_BYTES`

Depois de o conteúdo do chunk ser serializado, aplica-se padding até que o tamanho seja um múltiplo de `PAD_BYTES`.

`PAD_BYTES` representa o múltiplo pretendido, não uma quantidade fixa de bytes acrescentados.

Por exemplo, com `PAD_BYTES = 4096`:

| Tamanho serializado | Tamanho após padding | Bytes acrescentados |
|---|---|---|
| 3000 bytes | 4096 bytes | 1096 bytes |
| 4096 bytes | 4096 bytes | 0 bytes |
| 5000 bytes | 8192 bytes | 3192 bytes |
| 8192 bytes | 8192 bytes | 0 bytes |

O formato de armazenamento deverá permitir recuperar o comprimento original dos dados serializados, para que o padding possa ser removido corretamente durante a leitura.

## 11. Sequência de processamento dos chunks

O processamento previsto segue a seguinte ordem:

1. O líder recebe o primeiro registo e inicia o temporizador.
2. Os registos seguintes são acrescentados ao chunk aberto.
3. O sistema avalia o tamanho serializado e o tempo decorrido.
4. Quando uma condição de selagem é satisfeita, o chunk deixa de aceitar novos registos.
5. O conteúdo é serializado para uma representação binária.
6. É aplicado o padding definido por `PAD_BYTES`.
7. O resultado é cifrado através de AES-GCM.
8. São produzidos os dados cifrados e os metadados necessários à posterior recuperação.
9. O líder grava o par cifrado e insere o chunk no catálogo como `SELADO`, antes do primeiro `STORE`.
10. O líder reserva espaço, envia `STORE` e regista as confirmações válidas. O chunk passa a `DURAVEL` ao alcançar o limiar configurado e continua a procurar as cópias em falta até atingir `R` ou esgotar as rondas.

Cada novo chunk possui o seu próprio instante inicial de selagem.

## 12. Formato binário dos chunks

O formato está descrito na secção «Implementação E2-02: formato e validação» no início deste documento.

Independentemente do formato escolhido, `CHUNK_MAX_BYTES` contabiliza os bytes da representação binária produzida pelo serializador, incluindo os campos estruturais internos, antes do padding.

A classe `Chunk` e este README devem manter a mesma interpretação.

## 13. Decisões de implementação e segurança

Foram adotadas as seguintes decisões:

- Utilizar uma pasta de dados persistente e configurada por caminho absoluto.
- Impedir o arranque se `tpf.dataDir` estiver ausente ou for relativa.
- Gerar a chave mestra com 32 bytes aleatórios utilizando `SecureRandom`.
- Reutilizar a mesma chave mestra entre arranques.
- Nunca substituir automaticamente uma chave existente.
- Rejeitar chaves inválidas e configurações de permissões que não satisfaçam a política.
- Excluir `master.key` do Git.
- Rejeitar propriedades JVM inválidas ou desconhecidas com prefixo `tpf.`.
- Aplicar `CHUNK_MAX_BYTES` ao conteúdo binário serializado antes do padding.
- Iniciar `SELAGEM_MS` no primeiro registo do chunk aberto.
- Aplicar padding antes da cifra AES-GCM.

A chave mestra deverá ser posteriormente utilizada pela componente de cifra para derivar as chaves necessárias à proteção dos chunks. A classe `MasterKey` não realiza essa derivação.

### Limitações conhecidas

A validação de ACLs através de Java não substitui uma auditoria completa das permissões efetivas no Windows.

A verificação dos componentes do caminho também não elimina todas as condições de corrida quando outros processos podem alterar a estrutura de diretórios.

O funcionamento pressupõe que a pasta de dados está protegida e que não existem processos independentes a inicializar simultaneamente a mesma chave.

Estas limitações devem ser consideradas nos testes do ambiente de execução.

## 14. Arranque do sprint E2-03

No PowerShell, a partir da raiz do repositório, inicia o líder numa janela:

```powershell
.\Sprints\E2-03\tpf-lider\iniciar-bot.ps1
```

O script usa `dados-lider` na pasta `tpf-lider` do E2-03. Para um ensaio com dados separados e parâmetros próprios, passa `-PastaDados` e as propriedades JVM em `-Propriedades`:

```powershell
.\Sprints\E2-03\tpf-lider\iniciar-bot.ps1 -PastaDados '.\dados-ensaio-e2-03' -Propriedades @{
    'tpf.porto' = 8766
    'tpf.wMin' = 2
    'tpf.r' = 3
    'tpf.alfa' = 0.5
}
```

Uma `-PastaDados` relativa é resolvida a partir da pasta de onde chamas o script. Neste ensaio, as réplicas ligam a `ws://127.0.0.1:8766`.

Confirma na consola o porto do hub e a ligação ao Discord. Em `#arquivo`, usa `/replica-token` uma vez por cada réplica nova. O comando exige o papel `admin-arquivo` e devolve um token efémero, de uso único, válido durante 10 minutos por omissão.

Compila a réplica uma vez com `mvn -f .\Sprints\E2-03\tpf-replica\pom.xml compile`. Para lançar **N réplicas**, abre um terminal por réplica, usa um ID distinto e repete o comando seguinte. O exemplo usa PowerShell 7 para ocultar a introdução do token:

```powershell
Set-Location .\Sprints\E2-03\tpf-replica
java -cp target/classes tpf.ReplicaService A ws://127.0.0.1:8765 8000000 (Read-Host 'Token de A' -MaskInput)
```

Para o ensaio de colocação, usa quotas de 8 000 000, 2 000 000, 4 000 000 e 6 000 000 bytes para `A`, `B`, `C` e `D`, respetivamente. Em máquinas diferentes, substitui `127.0.0.1` pelo endereço do líder acessível a partir da réplica. Se o porto for configurado com `-Dtpf.porto`, usa o mesmo porto no URL. Os outros parâmetros JVM da secção 5 também podem ser passados antes de `-cp`.

Cada processo grava os seus dados em `dados-<id>/` e o log em `eventos-<id>.txt`, relativos à pasta de trabalho. Para voltar a ligar uma réplica registada, mantém a mesma pasta e o mesmo ID e executa o comando sem o último argumento. O líder guarda as chaves públicas em `replicas.txt` na sua pasta de dados, com uma linha `id;chavePublicaB64` por réplica.

| Comando em `#arquivo` | Efeito |
|---|---|
| `/estado` | Mostra o estado, a ocupação em bytes e os chunks confirmados por réplica. Mostra também os totais `SELADO`, `DURAVEL` e subreplicados. Uma réplica registada sem heartbeat após o arranque aparece como `MORTA`, com ocupação por reportar. |
| `/replica-token` | Emite um token de registo efémero. Requer `admin-arquivo`. |
| `/replica-remover id:A` | Revoga a chave de `A`, desliga as respetivas sessões e retira `A` de futuras colocações. Requer `admin-arquivo`. O catálogo conserva as confirmações históricas e o tratamento dessas cópias cabe ao próximo sprint. |
| `/rajada n:50 intervaloms:0` | Escreve 50 registos de ensaio. Requer `admin-arquivo`. |
| `/config r` e `/recuperar` | Respostas provisórias neste sprint. |

O `catalogo.txt` contém linhas `chunkId;lsnDe;lsnAte;tamanho;replicas;estado`. A lista de réplicas **confirmadas** é separada por vírgulas. Um chunk `DURAVEL` também é subreplicado enquanto tiver menos de `R` cópias, pelo que o total de subreplicados se sobrepõe aos dois outros totais.

## 15. Protocolo WebSocket

Cada mensagem é uma trama de texto com campos separados por `;`. Os campos binários são codificados em Base64. A assinatura Ed25519 é calculada sobre os bytes UTF-8 de `tpf-registo|<id>|<nonceB64>`.

| Direção | Formato | Efeito |
|---|---|---|
| Réplica → hub | `OLA;<id>;<chavePublicaB64>;<token>` | Primeiro registo. A chave é Ed25519 em X.509. |
| Réplica → hub | `OLA;<id>` | Ligação de uma réplica registada. |
| Hub → réplica | `DESAFIO;<nonceB64>` | Nonce aleatório de 32 bytes, novo por ligação e válido para uma prova. |
| Réplica → hub | `PROVA;<id>;<assinaturaB64>` | Prova de posse da chave privada Ed25519. |
| Hub → réplica | `AUTENTICADO;<id>` | Confirma a prova e, no primeiro registo, a publicação de `replicas.txt`. |
| Réplica → hub | `SUB;<topico>` | Subscrição de `tpf-r-<id>` ou `tpf-ctl`, após autenticação. |
| Réplica → hub | `PUB;<topico>;<mensagem>` | Publicação apenas em `tpf-lider`. O corpo conserva os seus separadores. |
| Réplica → líder | `PUB;tpf-lider;INVENTARIO;<id>;<chunkId1>,<chunkId2>,...` | Inventário dos pares locais após ligação. A lista vazia termina em `;<id>;`. |
| Réplica → líder | `PUB;tpf-lider;HB;<id>;<usados>;<quota>` | Ocupação e quota em bytes. |
| Líder → réplica | `STORE;<chunkId>;<hdrB64>;<binB64>` | O hub entrega o corpo de `STORE` às ligações subscritas em `tpf-r-<id>`. O `.hdr` e o `.bin` são enviados como bytes em Base64. |
| Réplica → líder | `PUB;tpf-lider;ACK;<id>;<chunkId>;<sha256>` | Confirma um par já gravado. O SHA-256 do `.bin` é o próprio `chunkId`, em hexadecimal minúsculo. |

O hub entrega as publicações de `tpf-lider` ao líder no mesmo processo, juntamente com a identidade autenticada. O tópico `tpf-ctl` está reservado à difusão do líder. A réplica aguarda `AUTENTICADO;<id>` antes de subscrever, enviar inventário ou heartbeat e declarar a ligação pronta. Se a confirmação se perder, tenta `OLA;<id>` para verificar se o registo foi persistido; se ainda não foi, volta a tentar com o token. O envio de `SUB` ou `PUB` antes de uma prova válida, ou para um tópico fora das permissões da ligação, resulta em fecho e registo de `ERRO`.

## 16. Concorrência e persistência

| Origem | Estruturas e sincronização |
|---|---|
| Eventos JDA | Os registos entram na fila FIFO de `RegistoService`. Os comandos de replicação entram na fila de `EscritaReplicada` depois de o Discord aceitar a resposta diferida. |
| Pedido de registo e temporizador de selagem | `ArquivoLocal` sincroniza o chunk aberto e a selagem. Depois de gravar o par local, submete só os metadados para a fila de replicação. |
| Callbacks WebSocket | `PubSubHub` usa um bloqueio para sessões, chaves, tokens e subscrições. O callback entrega a publicação à fila do líder fora desse bloqueio. |
| Fila de replicação e temporizadores | Uma thread processa os heartbeats, os `ACK`, os prazos das rondas e os comandos administrativos. `ReplicaRegistry` protege a decisão e as reservas no mesmo bloqueio. `Catalog` publica novas entradas em memória após a substituição atómica do ficheiro. |
| Réplica | Uma fila processa os `STORE` e envia os `ACK` e `HB`. O `ACK` precede o primeiro heartbeat que contabiliza os novos bytes. |

A revogação é feita na fila do líder. O hub grava a remoção da chave antes de invalidar as publicações ainda em fila que foram autenticadas com essa chave. O líder remove a réplica do registo de colocação e liberta as suas reservas pendentes. Um `ACK` fora da ronda em que o `STORE` ficou pendente é registado como rejeitado. No reinício, o catálogo conserva os `ACK` confirmados e os chunks incompletos voltam a iniciar rondas, excluindo as réplicas já confirmadas.

## 17. Ensaios do sprint

| Ensaio | Evidência a recolher |
|---|---|
| 1 | Registar três réplicas. Verificar as chaves em `replicas.txt` e a rejeição de token reutilizado, expirado ou acompanhado de prova inválida. |
| 2 | Parar uma réplica e observar `SUSPEITA` e `MORTA` em `/estado` e no log do líder. Religar e confirmar o regresso a `VIVA` e o evento `INVENTARIO` no log do líder. |
| 3 | Parar o líder e verificar `RELIGAR` no log da réplica. A espera duplica até 30 s e volta a 1 s quando a ligação é restabelecida, com os valores por omissão. |
| 4 | Com três réplicas vivas, executar `/rajada n:50 intervaloms:0`. Comparar o catálogo e os ficheiros. Usar `Get-FileHash -Algorithm SHA256` e comparar o hash com o nome de cada `.bin`, ignorando maiúsculas. |
| 5 | Chamar `Placement.choose` para 10 000 IDs com espaço livre fixo. Contar as primeiras escolhas por réplica para α = 0, 1 e 2. |
| 6 | Em ensaios separados com duas e uma réplicas vivas, confirmar `DURAVEL` com 2/3 e `SELADO` com 1/3, respetivamente. |
| 7 | Usar uma quota pequena e verificar a exclusão por espaço. Num ensaio controlado de armazenamento, verificar `QUOTA` para um `STORE` que exceda a quota. |
| 8 | Num ensaio controlado com quatro réplicas, simular uma confirmação com hash incorreto. Verificar a rejeição, os dois `ACK` válidos para a durabilidade e o envio da terceira cópia à quarta réplica na ronda seguinte. |
| 9 | Num ensaio controlado, apresentar ao líder uma confirmação cujo ID difere do da ligação autenticada e verificar `ACK-REJEITADO`. |

## 18. Questões de reflexão

1. **Token e chave.** O token autoriza o registo de uma identidade nova. A assinatura comprova a posse da chave privada associada. Quem intercetar um token ainda válido e por usar pode tentar gastá-lo primeiro para registar uma identidade que controla. Um token usado ou expirado deixa de autorizar registos. O protocolo impede que o token substitua a chave de um ID já registado.
2. **Prefixo, ID e nonce.** O prefixo distingue este protocolo de outros usos da mesma chave. O ID associa a prova à réplica que se está a identificar. O nonce liga a assinatura ao desafio desta ligação, pelo que copiar uma prova anterior é insuficiente.
3. **Escolher e reservar.** Se duas threads virem simultaneamente 150 000 bytes livres, ambas podem escolher a mesma réplica para um chunk de 80 000 bytes, mesmo com margem de 65 536 bytes. O total de 160 000 ultrapassaria o espaço livre. Com a secção sincronizada, a segunda thread já observa a reserva da primeira.
4. **Mínimo e maioria.** O limiar `max(W_MIN, ⌊R/2⌋ + 1)` mantém um mínimo absoluto de cópias e exige mais de metade das cópias pretendidas. Com `R = 5` e `W_MIN = 2`, são precisos três `ACK`. Com apenas uma confirmação, uma única falha pode eliminar a única cópia em réplica que se sabe existir. Exigir `R` torna a confirmação dependente de todas as cópias e aumenta a espera ou impede a durabilidade se faltarem destinatários.
5. **Maioria de cópias.** Um único líder sela e identifica chunks imutáveis pelo hash. Cada réplica confirma armazenamento desse conteúdo. A maioria indica redundância suficiente segundo a política do sprint. As réplicas não decidem entre versões concorrentes do mesmo chunk.
6. **Expoente α.** Com α = 0, o sorteio dá igual peso a cada candidata elegível. O espaço livre continua a decidir se a candidata ultrapassa o limiar de tamanho mais margem. Com α = 1, a primeira escolha tende a ser proporcional ao espaço livre. Com α = 2, as diferenças de espaço têm mais influência.
7. **Gravar antes de confirmar.** A réplica só confirma depois de publicar o cabeçalho e os bytes cifrados nos nomes finais. Cada publicação usa `ATOMIC_MOVE`, evitando expor escrita parcial de um ficheiro. O `.bin` é publicado por último e um `.hdr` isolado fica fora do inventário. Assim, o líder só contabiliza uma cópia depois de o par estar disponível.
8. **Identidade do `ACK`.** Qualquer cliente pode escrever outro ID no corpo da mensagem. O hub obteve a identidade da ligação pela verificação Ed25519. O líder compara os dois IDs e só aceita uma confirmação de uma réplica com `STORE` pendente para aquele chunk.
