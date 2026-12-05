# E2-04 — Arquivo distribuído zero-knowledge

Implementação do [Sprint E2-04](https://github.com/cunhaestgv/SD-2026-2027/issues/23), enquadrado no [Épico 2](https://github.com/cunhaestgv/SD-2026-2027/issues/19). O líder recebe registos no Discord, mantém um log local e distribui chunks cifrados por réplicas com quotas diferentes. Este sprint acrescenta manutenção das cópias, desafios de posse, manifesto cifrado e recuperação parcial e total.

Estado da entrega: funcionalidades principais implementadas e verificadas por testes de desenvolvimento. Última bateria concluída: 94 testes no líder e 13 na réplica, sem falhas. A revisão teórica com o grupo e as experiências com medições permanecem pendentes. As propriedades das seis falhas injetadas ainda não estão implementadas. As tabelas da secção 13 e a verificação de aceitação da secção 16 distinguem estas pendências; não se considera o sprint entregue apenas por os testes passarem.

## 1. Configuração

Requisitos: Java 17 ou superior, Maven, aplicação Discord com bot e Message Content Intent ativo, servidor com exatamente um canal `#arquivo` e papel `admin-arquivo`. Os dois projetos compilam separadamente; cada um tem as suas cópias de `Wire.java` e `MensagemWire.java`, que devem permanecer iguais.

No projeto `Sprints/E2-04/tpf-lider`, configurar `BOT_TOKEN` e `GUILD_ID` no ambiente ou no ficheiro `src/main/java/tpf/.env`. Não incluir credenciais no Git. O script do líder muda para a pasta do projeto antes de arrancar: nesse percurso, `EnvConfig` lê o `.env` do E2-04. Quando se executa diretamente da raiz do repositório, `EnvConfig` procura `Sprints/E2-04/tpf-lider/src/main/java/tpf/.env`; quando se executa da pasta do projeto, procura `src/main/java/tpf/.env`. Nos dois casos usa a configuração do E2-04.

| Parâmetro | Propriedade JVM | Valor inicial |
|---|---|---|
| Pasta persistente do líder | `tpf.dataDir` | Obrigatória; caminho absoluto |
| Limiar de selagem antes do padding | `tpf.chunkMaxBytes` | 65536 bytes |
| Múltiplo de padding | `tpf.padBytes` | 4096 bytes |
| Prazo de selagem desde o primeiro registo | `tpf.selagemMs` | 5000 ms |
| Porto do hub | `tpf.porto` | 8765 |
| Período de heartbeat | `tpf.periodo` | 2000 ms |
| Deteção de suspeita | `tpf.suspeita` | 6000 ms |
| Deteção de morte | `tpf.morta` | 10000 ms, herdado do E2-03 |
| Validade do token de registo | `tpf.tokenValidade` | 600000 ms |
| Cópias pretendidas | `tpf.r` | 3 |
| Mínimo de ACK para durabilidade | `tpf.wMin` | 2 |
| Prazo de uma ronda de ACK | `tpf.ackTimeout` | 4000 ms |
| Rondas por tentativa de colocação | `tpf.maxRondas` | 3 |
| Período de reconciliação | `tpf.reconciliacao` | 5000 ms |
| Período de publicação do manifesto | `tpf.manifesto` | 10000 ms |
| Janela de recolha de manifestos | `tpf.esperaManifesto` | 10000 ms |
| Máximo de chunks reparados por ronda | `tpf.reparacoes` | 20 |
| Número de desafios por chunk | Sem propriedade | 8 |
| Comprimento máximo de um desafio | Sem propriedade | 1024 bytes |
| Margem livre adicional | `tpf.margem` | 65536 bytes |
| Expoente da colocação | `tpf.alfa` | 1.0 |
| Religar: espera inicial / máxima | `tpf.backoffMin` / `tpf.backoffMax` | 1000 / 30000 ms |

As propriedades numéricas têm de respeitar os limites de `Wire`; margem e alfa podem ser zero. O arranque rejeita nomes desconhecidos com prefixo `tpf.`, `W_MIN > R`, suspeita não inferior à morte e backoff inicial superior ao máximo. O limiar de durabilidade é `W = max(W_MIN, floor(R/2) + 1)`; `DURAVEL` e `SUBREPLICADO` podem coexistir, porque W não é necessariamente R.

O grupo escolheu `MANIFESTO_MS = 10000` para favorecer um manifesto recente, aceitando mais cifra e tráfego. O valor equivale a duas rondas de reconciliação. Alterações do catálogo também originam publicação na próxima ronda; 10 s não é um limite garantido de entrega. Para reproduzir os tempos do épico, que indica `MORTA_MS = 30000`, definir explicitamente `tpf.morta=30000`: não confundir esse perfil com o valor predefinido do código.

## 2. Compilação e execução

Os comandos seguintes são instruções de execução; a sua presença no README não significa que as experiências tenham sido realizadas.

### Compilar e verificar

Na raiz do repositório:

```powershell
mvn -f Sprints/E2-04/tpf-lider/pom.xml test
mvn -f Sprints/E2-04/tpf-replica/pom.xml test
```

Na sessão de desenvolvimento Windows, a bateria foi executada com a cache Maven local e `mvn -o '-Daether.syncContext.named.factory=noop' -f <pom.xml> test`, devido ao mecanismo de locks da cache neste ambiente. O modo offline requer as dependências já disponíveis.

### Líder

Na raiz do repositório:

```powershell
.\Sprints\E2-04\tpf-lider\iniciar-bot.ps1
```

O script usa `Sprints/E2-04/tpf-lider/dados-lider` e reutiliza a chave existente. Para separar um ensaio e usar o perfil temporal do épico:

```powershell
.\Sprints\E2-04\tpf-lider\iniciar-bot.ps1 -PastaDados '.\resultados\lider' -Propriedades @{
    'tpf.r' = 3
    'tpf.wMin' = 2
    'tpf.alfa' = 1
    'tpf.morta' = 30000
    'tpf.manifesto' = 10000
}
```

Uma `-PastaDados` relativa é resolvida a partir da pasta de onde se chama o script. O `LeaderBot` recebe sempre um caminho absoluto. O `pom.xml` não configura um JAR com todas as dependências; usar o script em vez de assumir que `java -jar` funciona.

### Réplicas

Usar um terminal por processo. Em `#arquivo`, um membro com `admin-arquivo` gera um `/replica-token` por identidade nova. O token serve apenas para o primeiro registo; cada réplica conserva depois o seu par Ed25519.

```powershell
mvn -f Sprints/E2-04/tpf-replica/pom.xml compile
Set-Location Sprints/E2-04/tpf-replica
java -cp target/classes tpf.ReplicaService A ws://127.0.0.1:8765 8000000 (Read-Host 'Token de A' -MaskInput)
```

O exemplo de introdução oculta usa PowerShell 7. O serviço aceita `ReplicaService <id> <url> <quotaBytes> [token]`; a quota é não negativa. Para B, C e D usar IDs próprios e, nos ensaios de colocação, quotas de 2000000, 4000000 e 6000000 bytes. Cada processo grava `dados-<id>` e o log `eventos-<id>.txt` na pasta de trabalho. O manifesto e as chaves não contam na quota de chunks.

Para religar A, manter o ID, a pasta e as chaves, omitindo o token:

```powershell
java -cp target/classes tpf.ReplicaService A ws://127.0.0.1:8765 8000000
```

O URL tem de usar o porto do líder. `127.0.0.1` serve processos na mesma máquina; noutras máquinas usar o endereço acessível do líder. A réplica abre a ligação e não precisa de uma porta de escuta própria. Os ensaios do enunciado pressupõem processos na mesma máquina. Não foram executados nesta etapa.

### Reinício e recuperação total

Num reinício normal, conservar toda a pasta do líder e as pastas das réplicas. A recuperação total só arranca automaticamente se `master.key` existir sem `catalogo.txt`, ou se existir o marcador de recuperação interrompida. Para o futuro ensaio de perda do disco, preparar uma pasta nova contendo cópias da mesma `master.key` e de `replicas.txt`, preservando fora dela o log e os eventos de referência. Nunca substituir a chave por uma nova para tentar abrir chunks antigos. Apontar `-PastaDados` para a pasta preparada e deixar as réplicas registadas religarem ao hub; o Discord só é ligado depois da reconstrução. Ver secção 9.

## 3. Ficheiros, registos e cifra

| Local | Ficheiro | Conteúdo e função |
|---|---|---|
| Líder | `master.key` | 32 bytes secretos; ACL/permissões restritas ao dono, criada apenas num arquivo novo. |
| Líder | `registos.log` | `lsn;instante;autor;canal;textoBase64`, em UTF-8; instante em ms Unix e IDs Discord numéricos. Append e escrita forçada antes da confirmação local. |
| Líder | `selados/<chunkId>.bin` | Chunk cifrado com tag GCM. |
| Líder | `selados/<chunkId>.hdr` | Linha `versaoChave;saltBase64;nonceBase64`. |
| Líder | `catalogo.txt` | `chunkId;lsnDe;lsnAte;tamanho;replicas;estado`; réplicas separadas por vírgula. |
| Líder | `replicas.txt` | `id;chavePublicaB64`, chave Ed25519 X.509. A quota chega no HB, não neste ficheiro. |
| Líder | `manifesto-versao.txt` | Última versão reservada, persistida; não recua depois de recuperar. |
| Líder | `desafios.txt` | `chunkId;inicio;comprimento;nonceBase64;esperado`. |
| Líder | `desafios-usados.txt` | `chunkId;nonceBase64` dos desafios já consumidos. |
| Líder | `recuperacao-total.pending` | Marca uma reconstrução que tem de terminar antes de aceitar escritas. |
| Líder | `eventos-lider.txt` | `instante;evento;detalhe`. Inclui `REGISTO`, `SELADO`, `STORE`, `ACK`, `DURAVEL`, `SUBREPLICADO`, `REPARACAO`, `EXCESSO`, `REMOVIDO`, `MORTA`, `REGRESSO`, `MANIFESTO`, `RECUPERADO`, `INTEGRIDADE` e `POSSE_FALHOU`. |
| Réplica | `dados-<id>/<chunkId>.bin` e `.hdr` | Par opaco recebido por STORE. |
| Réplica | `dados-<id>/manifesto.bin` | Mensagem MANIFESTO completa, com catálogo cifrado em Base64. |
| Réplica | `dados-<id>/chaves/` | Par Ed25519 persistente; a chave privada não é transmitida. |
| Réplica | `dados-<id>/replica-info.txt` | `id;quotaBytes`, para análise offline. |
| Réplica | `eventos-<id>.txt` | Log ao lado de `dados-<id>`, não dentro dessa pasta. |

O formato binário do chunk usa inteiros big-endian de 4 bytes: comprimento útil, número de registos e, para cada registo, comprimento da linha seguido da linha UTF-8 de `Registo.toLine()`. O padding acrescenta zeros até um múltiplo de `PAD_BYTES`; o comprimento útil permite removê-los. `CHUNK_MAX_BYTES` inclui a estrutura serializada e exclui o padding e a tag. É um limiar: um registo indivisível pode fazê-lo ultrapassar esse valor. O temporizador começa no primeiro registo do chunk e não reinicia com cada chegada.

```text
salt = 32 bytes aleatórios
nonce = 12 bytes aleatórios
DEK = HKDF-SHA256(master.key, salt, info="tpf-chunk-v1")
aad = UTF-8("tpf-v1") || versaoChave(int32 big-endian) || salt || nonce
cifrado = AES-256-GCM(DEK, nonce, conteúdo com padding, aad)
chunkId = SHA-256(cifrado incluindo tag), hexadecimal minúsculo
```

Salt, nonce e versão são públicos e acompanham o chunk nas réplicas. FETCH devolve-os no DATA: um líder que só conserva a master key volta a derivar a DEK a partir do salt, utiliza o nonce devolvido e autentica a tag. A master key e a DEK nunca são enviadas. O líder verifica o hash antes da autenticação GCM. O manifesto usa o mesmo mecanismo, incluindo a versão do manifesto no conteúdo autenticado.

O líder confirma o registo local antes de este ser necessariamente durável nas réplicas. `ArquivoLocal` publica o par com temporários e marcador por chunk; `ATOMIC_MOVE` é por ficheiro e o marcador permite completar uma publicação interrompida. Pares locais são autenticados e comparados com o log no arranque; intervalos recuperados do catálogo são reconhecidos mesmo sem cache `selados`. `RegistoLog` mantém um bloqueio exclusivo de ficheiro. A validação de ACL em Java não constitui uma auditoria completa das permissões efetivas do Windows.

## 4. Protocolo WebSocket

As mensagens são texto com campos separados por `;`; os bytes usam Base64. O hub recebe `PUB;tpf-lider;<mensagem>` das réplicas e entrega diretamente o corpo das mensagens publicadas pelo líder. A assinatura Ed25519 cobre UTF-8 de `tpf-registo|<id>|<nonceBase64>`.

| Direção | Mensagem de ligação | Função |
|---|---|---|
| Réplica → hub | `OLA;<id>;<chavePublicaB64>;<token>` | Primeiro registo com token de uso único. |
| Réplica → hub | `OLA;<id>` | Religação com chave já registada. |
| Hub → réplica | `DESAFIO;<nonceB64>` | Nonce aleatório de 32 bytes, novo por ligação. |
| Réplica → hub | `PROVA;<id>;<assinaturaB64>` | Demonstra posse da chave privada Ed25519. |
| Hub → réplica | `AUTENTICADO;<id>` | Confirma autenticação antes de subscrever e publicar. |
| Réplica → hub | `SUB;<topico>` | Subscreve `tpf-r-<id>` e `tpf-ctl`. |
| Réplica → hub | `PUB;tpf-lider;<mensagem>` | Publica uma resposta com identidade validada. |

| Tópico | Quem publica | Quem recebe |
|---|---|---|
| `tpf-r-<id>` | Líder | Réplica `<id>`: STORE, FETCH, DELETE, MANIFESTO, INVENTARIO? e POSSE?. |
| `tpf-ctl` | Líder | Todas as réplicas autenticadas e subscritas: consultas de manifesto e inventário. |
| `tpf-lider` | Réplicas | Líder: HB, ACK, DATA, INVENTARIO, MANIFESTO e POSSE. |

OLA, DESAFIO, PROVA e AUTENTICADO pertencem à ligação de autenticação, antes da utilização dos tópicos.

`Wire.encode(tipo, campos...)` e `Wire.decode(texto)` disponibilizam o protocolo nos dois projetos. A representação imutável `MensagemWire` concentra a codificação, descodificação e validação. Os códigos com interrogação usam os tipos Java `MANIFESTO_PEDIDO`, `INVENTARIO_PEDIDO` e `POSSE_PEDIDO`, mas são transmitidos literalmente com `?`.

| Mensagem | Campos depois do tipo |
|---|---|
| `HB` | `replica;instanteEmissao;quota;usados;nChunks;versaoManifesto` |
| `STORE` | `chunkId;versaoChave;salt;nonce;tamanho;dados` |
| `ACK` | `replica;chunkId;sha256` |
| `FETCH` | `pedido;chunkId` |
| `DATA` | `replica;pedido;chunkId;versaoChave;salt;nonce;dados` |
| `DELETE` | `chunkId` |
| `MANIFESTO` | `versao;chunkId;versaoChave;salt;nonce;dados` |
| `MANIFESTO?` | `pedido` |
| `INVENTARIO?` | `pedido` |
| `INVENTARIO` | `replica;pedido;n;chunkId,chunkId,...` |
| `POSSE?` | `pedido;chunkId;inicio;comprimento;nonce` |
| `POSSE` | `replica;pedido;sha256` |

Os bytes usam Base64 e os hashes usam 64 caracteres hexadecimais minúsculos. A descodificação verifica a quantidade de campos, os valores numéricos, os comprimentos do salt e nonce de cifra, a versão de chave 1 e a coerência da contagem do inventário. O inventário vazio conserva o separador final: `INVENTARIO;A;p1;0;`. Após autenticação, o inventário espontâneo usa `espontaneo` no campo do pedido. PedidosChunk associa DATA aos FETCH pendentes e o reconciliador associa POSSE ao desafio pendente; respostas incompatíveis ou atrasadas são descartadas.

O hub descodifica a mensagem dentro de `PUB;tpf-lider;...` antes de a encaminhar. Apenas aceita `HB`, `ACK`, `DATA`, `INVENTARIO`, `MANIFESTO` e `POSSE`. Nas mensagens com campo `replica`, esse campo tem de coincidir com a identidade autenticada; uma violação fecha a ligação e regista `ERRO`. `MANIFESTO` não contém esse campo no formato especificado: a origem é transportada pela identidade autenticada de `Publicacao`. A validação verifica o formato, sem verificar aqui o hash dos dados nem a tag GCM, que pertencem à recuperação.

Os codecs são usados pelas operações da réplica descritas na secção seguinte. A réplica emite agora o formato completo de `HB` e aceita os formatos completo e herdado de `STORE`. O líder emite `STORE` no formato completo de seis campos do protocolo; a réplica continua também a aceitar o formato herdado. O formato emitido neste sprint é o completo; a compatibilidade de HB e STORE não altera os formatos de INVENTARIO aqui descritos.

Verificação automática: `mvn test` no projeto do líder executa os testes do protocolo e da validação de identidade no hub. São testes de desenvolvimento; as experiências do sprint ficam para depois da revisão teórica.

## 5. Operações da réplica

`ReplicaService` mantém a autenticação e a fila única de processamento. Após autenticar, subscreve os tópicos, envia o inventário espontâneo e o primeiro heartbeat; repete este procedimento após cada religação. `OperacoesReplica` trata as mensagens autenticadas e produz as respostas; `ArmazemReplica` trata os ficheiros. Todas estas operações e os heartbeats correm na mesma fila, preservando a ordem entre persistência, ACK e atualização da ocupação.

| Pedido do líder | Comportamento |
|---|---|
| `FETCH` | Lê o par `.hdr`/`.bin` e devolve `DATA` com o mesmo identificador de pedido. Não calcula o hash, não decifra e não altera os bytes; um `.bin` adulterado, incluindo vazio, é devolvido para verificação pelo líder. Se faltar uma parte do par, não responde. |
| `DELETE` | Apaga `.bin` e `.hdr`. Uma remoção efetiva regista `REMOVIDO`; repetir o pedido é seguro. |
| `MANIFESTO` | Aceita apenas versões superiores à guardada. Grava primeiro num temporário com escrita síncrona e publica por `ATOMIC_MOVE`; só depois atualiza a versão em memória. |
| `MANIFESTO?` | Devolve o manifesto guardado, se existir. O formato especificado de resposta não inclui o identificador do pedido. |
| `INVENTARIO?` | Devolve os identificadores dos pares de chunks existentes, com o mesmo identificador de pedido. |
| `POSSE?` | Calcula SHA-256 do nonce seguido dos bytes do intervalo pedido. A leitura é feita em blocos; chunk ausente ou intervalo além do fim não produz resposta. |

`manifesto.bin` guarda a mensagem `MANIFESTO` completa em UTF-8: versão e cabeçalho, com os dados cifrados em Base64. A réplica não verifica a tag GCM nem decifra o manifesto. No reinício, lê esta representação para recuperar a versão e responder ao líder. O ficheiro contém o catálogo apenas na sua forma cifrada.

O heartbeat usa `HB;replica;hb;quota;usados;nChunks;versaoManifesto`. `hb` é o instante de emissão em milissegundos; a deteção de falhas continua a usar o relógio monotónico de receção do líder. `ReplicaRegistry` interpreta o novo formato e conserva também a versão do manifesto e o número de chunks anunciados.

A quota e os bytes usados contabilizam os ficheiros de chunks com nomes `<chunkId>.bin`. Chaves, manifesto e temporários são metadados e não entram nesta quota. A ocupação é recalculada a partir do disco, refletindo também alterações externas aos chunks. O inventário inclui apenas chunks com os dois ficheiros finais e exclui o manifesto. Um `STORE` válido pode repor um par local corrompido, respeitando a quota e confirmando apenas após a persistência; um par já igual recebe ACK sem reescrita.

Executar `mvn test` em cada projeto. Os testes de desenvolvimento verificam as operações, corrupção devolvida por FETCH, ausência de chunks, remoção, quotas, desafios, manifesto antigo ou repetido, reinício, falha de persistência e inventário após religação. As experiências do sprint continuam reservadas para depois da revisão teórica.

## 6. Catálogo e manifesto

`Catalog` disponibiliza `adicionarReplica`, `removerReplica`, `chunksEntre` e `copiasNaoMortas`, além dos métodos herdados. As alterações às cópias são idempotentes e reescrevem `catalogo.txt` atomicamente. `chunksEntre(de, ate)` devolve, por ordem de LSN, os chunks cujos intervalos intersectam o intervalo inclusivo pedido; a filtragem dos registos individuais pertence à recuperação. `copiasNaoMortas` devolve um conjunto imutável: conta réplicas `VIVA` e `SUSPEITA`, excluindo `MORTA` e identidades ainda desconhecidas do registo de heartbeats.

O formato de `catalogo.txt` mantém seis campos por linha:

```text
chunkId;lsnDe;lsnAte;tamanho;replicas;estado
```

As réplicas são separadas por vírgulas e ordenadas pelo identificador; as linhas são ordenadas pelo primeiro LSN. A leitura valida os campos, duplicados e sobreposições de intervalos. Lacunas entre chunks são permitidas, para que a recuperação possa identificar e comunicar os LSN em falta. O estado é recalculado segundo o limiar de durabilidade em vigor, tal como na implementação anterior.

`paraManifesto()` devolve um snapshot completo em UTF-8. O formato em claro, existente apenas no líder, é:

```text
TPF-MANIFESTO;1;versao
chunkId;lsnDe;lsnAte;tamanho;replicas;estado
...
```

O `1` da primeira linha identifica a versão do formato. A linha termina em LF, assim como cada entrada; um catálogo vazio tem apenas a primeira linha. `deManifesto(byte[])` valida todo o snapshot antes de substituir o catálogo em disco e em memória. Este método recebe conteúdo já autenticado pelo líder, não dados diretamente de uma réplica.

`criarManifesto(ChunkCrypto)` cifra esse snapshot com o mesmo HKDF-SHA256, AES-256-GCM e AAD dos chunks, usando salt e nonce novos. Devolve a mensagem `MANIFESTO` pronta a publicar, com `chunkId = SHA-256(cifrado)`. A versão está também dentro do conteúdo cifrado, protegida pela tag GCM. `abrirManifesto(mensagem, crypto)` verifica o hash antes de decifrar, autentica o conteúdo, valida o formato e exige que a versão externa coincida com a versão autenticada. Não altera o catálogo, permitindo que a recuperação compare vários candidatos antes de aplicar o escolhido.

O contador é persistido em `manifesto-versao.txt`, com um inteiro decimal e LF. A versão seguinte só é devolvida depois de a atualização deste ficheiro ter sido publicada atomicamente. Reinícios conservam o contador; importar um manifesto nunca o reduz, e o próximo manifesto usa uma versão superior à recuperada. Se uma recuperação atualizar o contador mas a escrita seguinte do catálogo falhar, pode haver um salto de versão, mas não reutilização ou regressão do contador. A recuperação total continua a partir apenas de `master.key` e `replicas.txt`: o contador perdido é reconstruído a partir do manifesto escolhido. Valores inválidos ou esgotamento de `long` produzem erro explícito.

Os métodos que leem ou alteram o catálogo usam o mesmo monitor (`synchronized`). Cada alteração prepara uma cópia, escreve um temporário com `SYNC`, publica por `ATOMIC_MOVE` e só depois atualiza a memória. Um snapshot ou uma cifra não observa um ACK aplicado parcialmente. As coleções devolvidas são imutáveis. `revisao()` identifica alterações do conteúdo em memória para o futuro reconciliador, sem confundir uma republicação de manifesto com uma alteração do catálogo. A consulta ao registo de réplicas obtém uma vista sem manter simultaneamente os dois monitores; os estados podem evoluir entre observações e serão reavaliados nas rondas seguintes.

A criação e abertura de manifestos são usadas pelo reconciliador; a seleção da versão mais alta está integrada na recuperação total descrita nas secções seguintes. Os testes cobrem serialização, persistência, reinício, importação, limites de LSN, cópias suspeitas e mortas, adulteração, falhas de escrita e ACK concorrentes. As experiências continuam para depois da revisão teórica.

## 7. Reconciliação e posse

O arranque do `LeaderBot` entrega a mesma master key validada à escrita replicada e ao arquivo local. `EscritaReplicada.iniciar` liga o publicador ao hub e inicia o `Reconciler`, que possui um `ScheduledThreadPoolExecutor` de uma thread. A cada `RECONCILIACAO_MS`, executa por ordem:

1. Conta as cópias confirmadas em réplicas não mortas e cria uma fila de prioridade, com menos cópias primeiro. Inicia no máximo `REPARACOES_POR_RONDA` chunks, sem duplicar reparações ou pedidos de origem em curso. Cópias em `SUSPEITA` continuam a contar.
2. Para excesso de cópias, envia `DELETE` às réplicas com menos espaço livre efetivo e retira essas cópias do catálogo até restarem R cópias não mortas. Se não conseguir enfileirar o envio, conserva a entrada para nova tentativa.
3. Envia no máximo um desafio de posse novo por ronda, escolhendo aleatoriamente um chunk com desafios disponíveis e uma réplica viva que o tem. Uma resposta errada ou ausente após `ACK_TIMEOUT_MS` regista `POSSE_FALHOU` e retira a cópia do catálogo. A reparação é iniciada numa ronda posterior.
4. Publica o mesmo manifesto cifrado a todas as réplicas vivas se o catálogo mudou ou passaram `MANIFESTO_MS`. Alterações ocorridas durante o envio ficam pendentes para a ronda seguinte. Um envio que não foi enfileirado mantém a necessidade de republicação.

A reparação prefere `selados/`, verificando o par local com `ChunkCrypto`. Sem uma fonte local válida, `PedidosChunk` envia `FETCH` a uma réplica viva que conste do catálogo. Cada pedido tem um identificador único e um prazo independente. `DATA` tem de corresponder à identidade, ao pedido e ao chunk esperados; o SHA-256 dos bytes é verificado antes de estes serem entregues à reparação. Um hash errado regista `INTEGRIDADE` e tenta a fonte seguinte; um timeout tenta a seguinte sem esse evento. Respostas atrasadas ou incompatíveis são descartadas.

Os pedidos são assíncronos: o reconciliador não espera na sua thread nem na fila que recebe `DATA`. Depois de obter a origem, submete a reparação à fila de `EscritaReplicada`. Esta volta a verificar o défice, usa `reserveAndChoose` e envia `STORE`, excluindo as réplicas que já têm o chunk. Os ACK passam exatamente pelo caminho da escrita inicial: validação, catálogo atómico, libertação da reserva e evento `ACK`. A cópia só é acrescentada após esse ACK. O evento `REPARACAO` identifica `chunkId;origem;destino`. Mantêm-se o prazo e o limite de três rondas de envio por tentativa; uma ronda de reconciliação posterior pode voltar a tentar um chunk que permaneça subreplicado.

O inventário é aplicado na mesma fila de receção que os ACK, para não ultrapassar uma confirmação posterior com uma lista mais antiga. Acrescenta as cópias conhecidas, retira as cópias que já não aparecem no inventário completo e manda apagar identificadores desconhecidos. O registo de réplicas atualiza o regresso a viva e emite `REGRESSO` quando a réplica estava morta. A deteção de estados também passa a emitir os eventos específicos `SUSPEITA` e `MORTA`, mantendo os eventos `ESTADO` herdados.

### Desafios persistentes

O callback da selagem pré-calcula `DESAFIOS_POR_CHUNK` desafios antes de enfileirar a colocação. Cada linha de `desafios.txt` mantém o formato exigido:

```text
chunkId;inicio;comprimento;nonce;esperado
```

O nonce tem 32 bytes aleatórios; `esperado` é SHA-256 do nonce seguido dos bytes do intervalo cifrado. O intervalo tem `DESAFIO_BYTES` bytes, ou o tamanho total do cifrado se uma configuração de teste produzir um chunk menor. A preparação é idempotente no reinício.

O ficheiro auxiliar `desafios-usados.txt` contém `chunkId;nonce`. O consumo é persistido atomicamente antes do envio, mesmo que o envio depois falhe. Desta forma, um desafio nunca é reutilizado após reiniciar o líder. Os oito desafios de um chunk esgotam-se; não são regenerados quando já existem no ficheiro. Não existem registos em claro nestes ficheiros.

### Concorrência e encerramento

A fila de escrita é a única que modifica os envios `STORE` pendentes. O reconciliador consulta a presença de trabalho através de um mapa concorrente e volta a validar a decisão na fila antes de enviar. `Catalog` e `ReplicaRegistry` conservam os seus monitores. Decisões de remoção e aplicações de inventário mantêm o monitor do catálogo durante a atualização, impedindo decisões baseadas em uma atualização parcial de ACK. As provas pendentes pertencem exclusivamente à thread do reconciliador; os pedidos de chunks usam um mapa concorrente e futuros com timeout. No encerramento, o reconciliador deixa de iniciar etapas novas e deixa terminar a operação ativa sem interromper a escrita em disco; os pedidos pendentes são terminados e a fila de escrita é drenada antes de libertar as reservas.

Os testes de desenvolvimento verificam prioridade e limite de reparações, tratamento de `SUSPEITA` e `MORTA`, origem local e remota, corrupção, timeouts, inventários, excesso, desafios de posse, republicação e não reutilização após reinício. Um teste de integração verifica escrita inicial, reparação por FETCH/STORE/ACK e convergência após regresso, com transporte controlado e sem Discord. As experiências e as suas medições continuam para depois da revisão teórica.

## 8. Recuperação parcial

`Recovery.recuperar(de, ate)` devolve exatamente os registos do intervalo inclusivo, ordenados por LSN. A API exige `1 <= de <= ate`. Obtém um snapshot dos chunks relevantes no catálogo e lê os seus dados exclusivamente através de `FETCH`/`DATA`. Não abre `registos.log`, `selados/` nem qualquer cópia local dos chunks, mesmo que uma recuperação pelas réplicas falhe.

Para cada chunk, considera as cópias confirmadas em réplicas `VIVA` ou `SUSPEITA`; ignora réplicas `MORTA` ou ainda desconhecidas. Ordena-as pelo tempo observado no último heartbeat utilizável, usando o ID como desempate. Tenta uma cópia de cada vez, com o prazo de `ACK_TIMEOUT_MS` do `PedidosChunk`. Cada resposta tem de corresponder à identidade autenticada, ao identificador do pedido e ao chunk esperado.

A verificação do SHA-256 acontece no broker antes de entregar os dados. `ChunkCrypto.open` volta a verificar o hash antes da derivação e decifra, e autentica a tag GCM com o cabeçalho recebido. A recuperação também compara o tamanho com o catálogo, desserializa os registos e verifica se a sequência corresponde exatamente aos LSN anunciados nesse chunk. Só depois filtra o intervalo pedido e reúne os resultados por ordem de LSN.

Um hash errado, falha de autenticação ou conteúdo incompatível produz `INTEGRIDADE;chunkId;replica` e a tentativa passa à cópia seguinte. A exceção específica de hash do broker permite incluir essa ocorrência no relatório da recuperação sem duplicar o evento. Um timeout ou outra falha de transporte tenta a próxima cópia sem registar `INTEGRIDADE`. Uma cópia com hash ou autenticação comprovadamente inválidos é retirada do catálogo, permitindo ao reconciliador repô-la numa ronda posterior; um timeout conserva a cópia e deixa a deteção de falhas de disponibilidade ao heartbeat.

### Resultado e recuperação incompleta

| API | Resultado |
|---|---|
| `Recovery.recuperar(de, ate)` | Lista imutável de registos de uma recuperação completa. |
| `Recovery.recuperarDetalhado(de, ate)` | `Resultado` com registos, réplica usada por chunk e falhas de integridade contornadas. |
| `Recovery.recuperarAsync(de, ate)` | Futuro com o mesmo resultado detalhado, executado numa thread de recuperação própria. |
| `EscritaReplicada.recuperar(de, ate)` | Ponto de entrada assíncrono que partilha o broker do líder. |

Se nenhum exemplar válido de um chunk responder, regista `ERRO`. No final, calcula os intervalos de LSN em falta, incluindo lacunas do próprio catálogo e partes do pedido que não estão cobertas. Se existir alguma lacuna, lança `Recovery.RecuperacaoIncompletaException`, que contém `emFalta()` e `parcial()`. O resultado parcial conserva os registos obtidos e o diagnóstico, mas não é devolvido como uma recuperação bem-sucedida. Intervalos extensos são representados por limites, sem enumerar todos os LSN ausentes; o LSN `Long.MAX_VALUE` também é tratado sem transbordo.

Cada pedido tem os seus próprios resultados e falhas. A variante assíncrona não ocupa a fila que recebe `DATA`, evitando que a recuperação espere por uma resposta que ela própria esteja a impedir de processar. O encerramento interrompe o trabalho ativo, conclui os futuros pendentes e cancela o pedido de rede em espera antes de fechar o broker. O comando Discord `/recuperar` está ligado a esta API assíncrona e apresenta o resultado detalhado, incluindo recuperações incompletas.

### Medição usada na escolha de réplicas

`HeartbeatMonitor` guarda a diferença em milissegundos entre a emissão do heartbeat (`hb`) e a receção no líder. A receção é capturada antes de enfileirar a mensagem para não incluir a espera na fila de escrita. Esta diferença é o atraso observado de um heartbeat espontâneo, não um RTT de ida e volta. É utilizável no ambiente pedido pelo enunciado, em que todos os processos dos ensaios estão na mesma máquina e partilham o relógio civil. Em máquinas com relógios distintos, exigiria sincronização ou um protocolo próprio de medição; uma emissão posterior à receção é tratada como medida desconhecida. Sem amostra utilizável, a ordenação coloca a réplica depois das que têm medida. A deteção de falhas continua independente, usando exclusivamente o relógio monotónico de receção.

Os testes de desenvolvimento verificam intervalos, ordenação, escolha por heartbeat, cópias suspeitas e mortas, hash antes de GCM, autenticação, timeouts, LSN em falta, ausência de alternativa local e encerramento. Um teste com a fila real de `EscritaReplicada` confirma que uma recuperação pendente não impede receber `DATA`. As experiências do sprint continuam para depois da revisão teórica.

## 9. Recuperação total e arranque

O `LeaderBot` verifica a condição de recuperação antes de criar a chave: se `master.key` já existe e `catalogo.txt` falta, executa a recuperação total. Um `recuperacao-total.pending` também força este percurso, mesmo que o catálogo já tenha sido parcialmente reconstruído. Num primeiro arranque normal, o líder persiste logo um catálogo vazio, evitando confundir um arquivo ainda sem registos com perda do catálogo num arranque posterior. Sem master key, a presença de catálogo, registos, chunks, marcador ou réplicas registadas impede gerar automaticamente outra chave.

A recuperação parte apenas de `master.key` e `replicas.txt`. O hub abre primeiro e autentica as réplicas pelas chaves públicas já registadas. Durante esta fase, a fila continua a receber heartbeats, inventários, manifestos e DATA, mas não inicia STORE, desafios, reconciliação periódica ou publicação de manifestos. O log ainda não está aberto nem bloqueado e o Discord só é ligado depois de concluir este processo.

`Recovery.recuperarTudo()` executa o seguinte percurso, disponibilizado também em `recuperarTudoAsync()`:

1. Cria ou conserva o marcador persistente e difunde `MANIFESTO?` em `tpf-ctl`. Recolhe durante toda a janela `ESPERA_MANIFESTO_MS`, sem terminar à primeira resposta. Os inventários espontâneos ficam retidos, sem apagar chunks enquanto o catálogo está vazio. Uma réplica que se liga depois da primeira difusão provoca uma nova consulta durante a janela.
2. Verifica os hashes antes de decifrar, autentica cada manifesto com a master key, valida o formato e a ligação entre versão externa e cifrada. Escolhe a maior versão válida entre todas as respostas. Versões antigas geram `MANIFESTO-IGNORADO`; manifestos falsos, adulterados ou inválidos geram `INTEGRIDADE`. Sem candidato válido, o arranque falha. Dois manifestos válidos de conteúdo diferente com a mesma versão também provocam erro explícito.
3. Reconstrói o catálogo, difunde `INVENTARIO?` e recolhe durante `ACK_TIMEOUT_MS`. Aplica os inventários retidos e as respostas, incorporando alterações às cópias conhecidas. Só depois de instalar o catálogo é permitido aplicar a política de DELETE dos chunks desconhecidos. Inventários que chegam durante a leitura dos chunks passam a ser aplicados pela mesma fila de receção.
4. Pede todos os chunks conhecidos às réplicas com o mecanismo de verificação e alternativas da recuperação parcial. Pré-calcula os desafios de posse a partir dos cifrados recuperados. Não necessita de reconstruir a cache `selados/`.
5. Ordena e valida uma sequência contínua de LSN a partir de 1. Um chunk que constava como durável no manifesto e que não tenha cópia válida impede concluir a recuperação. Um sufixo selado sem durabilidade e sem cópia recuperável pode perder-se: essas entradas são retiradas e os seus intervalos ficam no resultado. Não renumera registos nem oculta lacunas anteriores a registos recuperados.
6. Publica `registos.log` e `catalogo.txt` com substituições atómicas, regista `RECUPERADO;lsnDe;lsnAte;nRegistos` e retira o marcador. O contador de versões não recua e a próxima versão é superior à recuperada.

A atomicidade é por ficheiro. O marcador torna explícita uma interrupção entre as publicações: no próximo arranque, o líder repete a recuperação sem aceitar escritas sobre um estado incompleto. O log anterior não é substituído se a seleção do manifesto ou a obtenção dos chunks obrigatórios falhar. O marcador só desaparece depois das publicações e do evento persistido.

### Retoma da escrita

Depois de recuperar, o líder abre `RegistoLog`, que lê o último LSN do log reconstruído. `RegistoService` entrega a `ArquivoLocal` os intervalos já selados que constam do catálogo. A recuperação local reconhece esses intervalos mesmo sem os pares em `selados/`; assim, não volta a cifrar o prefixo recuperado nem cria chunks com intervalos sobrepostos. Pares locais existentes continuam a ser autenticados e comparados com o log. Apenas um eventual sufixo ainda não selado entra num chunk novo.

O reconciliador e a escrita normal arrancam depois desta preparação. O primeiro registo novo recebe o LSN seguinte ao último recuperado. O resultado detalhado da recuperação total inclui a versão escolhida, as réplicas usadas, as falhas de integridade contornadas e os intervalos não duráveis irrecuperáveis.

### Janela de perda

Com os valores por omissão, a selagem pode esperar 5000 ms e uma ronda de ACK tem prazo de 4000 ms: a janela nominal até à durabilidade é cerca de 9 s, ignorando transmissão e retransmissões. Registos no chunk aberto não existem nas réplicas. Registos selados sem confirmações suficientes não têm garantia de sobrevivência; podem ser recuperados se houver uma cópia válida, ou perder-se se ela faltar. Falta de réplicas, quota ou retransmissões pode prolongar o tempo até à durabilidade. A recuperação depende dos chunks descritos pelo manifesto válido escolhido e dos inventários recebidos.

Os testes de desenvolvimento verificam a versão mais alta, respostas atrasadas, rejeição de falsificações, retenção de inventários, ausência de um manifesto válido, falta de chunks, publicação interrompida e retoma dos LSN. Um teste usa o `PubSubHub` real com ligações controladas e provas Ed25519 para verificar autenticação a partir de `replicas.txt`, reconstrução do log e reabertura sem voltar a cifrar o prefixo. Não inicia Discord nem executa as experiências do sprint; estas continuam reservadas para depois da revisão teórica.

## 10. Comandos Discord

Os comandos continuam limitados ao canal `#arquivo` do servidor configurado. Alterações de configuração exigem o papel `admin-arquivo`. O reconhecimento da interação e as respostas usam callbacks assíncronos, sem esperar por ficheiros ou pela rede nas threads do JDA.

| Comando | Comportamento |
|---|---|
| `/recuperar de:<lsn> ate:<lsn>` | Exige limites positivos e ordenados, tratados como `long`. Devolve os registos, as réplicas usadas e as falhas de integridade. Se faltarem LSN, mostra os intervalos ausentes e identifica os registos obtidos como resultado parcial. |
| `/config r n:<valor>` | Exige inteiro positivo, dentro de `int` e não inferior a `W_MIN`. Atualiza R deste líder, recalcula os estados e solicita inventários e reconciliação. Confirma a alteração, sem afirmar que as cópias já convergiram. |
| `/estado` | Mostra R, W, versão do manifesto, estados dos chunks, contagens com menos/exatamente/mais de R cópias não mortas e o número de chunks em reparação. Mantém estado, ocupação e chunks por réplica, acrescentando a versão de manifesto anunciada no HB. |

A recuperação mostra o texto original, incluindo Unicode e quebras de linha. Quando a resposta ultrapassa o limite de conteúdo do Discord, envia `registos-recuperados.txt` em UTF-8. As respostas de estado extensas usam `estado-replicacao.txt`. As menções automáticas ficam desativadas nestas respostas, para que texto recuperado como `@everyone` não envie notificações.

R é mantido por instância de `Catalog` e partilhado pela escrita e pelo reconciliador. `Wire.R` continua a definir o valor inicial através de `-Dtpf.r`; alterar R num líder não modifica outras instâncias nem as constantes das réplicas. A configuração deste comando vale para a execução atual: num reinício, o valor inicial volta a ser o indicado nas propriedades de arranque. A versão do manifesto continua persistente, independentemente desta configuração.

O limiar W acompanha o novo R segundo `max(W_MIN, floor(R/2) + 1)`. Por exemplo, com `W_MIN = 2`, R igual a 2, 4 e 3 exige, respetivamente, 2, 3 e 2 ACK. A atualização reescreve atomicamente os estados do catálogo antes de publicar o novo R em memória. Uma falha de persistência conserva a configuração anterior. A alteração gera `CONFIG_R;anterior;novo`; se a redução do limiar tornar duráveis confirmações já existentes, também regista o evento `DURAVEL` correspondente.

Após a alteração, o líder pede inventários e desencadeia uma ronda, mantendo depois as rondas periódicas. Os ACK de STORE ainda pendentes continuam a ser aceites até concluir essa tentativa, para que cópias recebidas durante uma redução de R possam entrar no catálogo e ser removidas por excesso. A escolha de destinos, a contagem de cópias e as condições de conclusão usam o R atual. R superior ao número de réplicas disponíveis é permitido; os chunks permanecem subreplicados até existirem destinos elegíveis.

As contagens de `/estado` consideram `VIVA` e `SUSPEITA`; `MORTA` e réplicas ainda sem telemetria não contam. As reparações em curso contam chunks distintos que estão a obter uma fonte ou a aguardar confirmações de uma reparação, sem duplicar o mesmo chunk na transição entre essas fases. Envios iniciais de chunks novos não são contabilizados como reparações.

Os testes de desenvolvimento verificam permissões, canal, limites numéricos, recuperação por comando, resultado parcial, anexo UTF-8 e menções desativadas com interfaces JDA controladas. Os testes de configuração verificam as cópias confirmadas e físicas nas transições 3 → 2 → 4 → 3, chunks novos com R alterado, ACK em trânsito, limiar de durabilidade e falha de persistência. Não enviam mensagens reais ao Discord nem executam as experiências do sprint, que continuam para depois da revisão teórica.

## 11. Concorrência e estruturas partilhadas

### Threads e encaminhamento do trabalho

| Origem | Onde se executa o trabalho |
|---|---|
| JDA: `/registar`, `/rajada` e mensagens de `#arquivo` | Pedidos submetidos ao executor de uma thread de `RegistoService`, com fila limitada a 1000 entradas. A fila preserva a ordem de submissão aceite; não se presume uma ordem global entre eventos que chegam simultaneamente. |
| Selagem por tempo ou tamanho | O temporizador e a thread de registo acedem ao mesmo `ArquivoLocal` sincronizado. Depois da persistência do par, `submeter` prepara os desafios e entrega a replicação à fila de `EscritaReplicada`. |
| Respostas WebSocket | O hub autentica e valida sob `PubSubHub.lock`, liberta esse bloqueio e chama `receber`. A fila de uma thread `tpf-escrita-replicada` processa `ACK`, `HB`, `INVENTARIO` e `DATA`. As respostas `POSSE` são encaminhadas para o executor do reconciliador. |
| Reconciliação | O executor de uma thread `tpf-reconciliador` executa rondas, respostas de posse e prazos de posse. O reconciliador é independente da fila de ACK; cada uma destas threads pode tentar aceder ao catálogo ao mesmo tempo. |
| Recuperação | A API assíncrona usa o executor de uma thread `tpf-recuperacao`. Pode esperar por `DATA` sem ocupar a fila que o recebe. Os métodos síncronos de `Recovery` só devem ser chamados fora das threads que entregam as respostas. |
| Administração | `/config r`, revogação e consulta de estado passam pela fila de `EscritaReplicada`. As respostas Discord são enviadas por callbacks, depois de concluído o futuro da operação. |

### Estruturas e mecanismos de proteção

| Estrutura partilhada | Acessos | Proteção e garantia |
|---|---|---|
| `Catalog.entradas`, R, revisão e versão de manifesto | ACK, inventários, selagem enfileirada, reconciliador e recuperação | Métodos de leitura e alteração `synchronized` no mesmo objeto `Catalog`. A alteração prepara uma nova representação, persiste por temporário e `ATOMIC_MOVE` e só depois publica o estado em memória. |
| Snapshots do catálogo | Reconciliador, recuperação e `/estado` | `snapshot` e `chunksEntre` devolvem listas imutáveis de `EntradaCatalogo`; os conjuntos de réplicas são copiados com `Set.copyOf`. Um leitor conserva uma fotografia válida, sem receber uma coleção interna que outra thread possa modificar. |
| `ReplicaRegistry.replicas`, quotas, usados, reservas, telemetria e `HeartbeatMonitor` | Fila de ACK/HB, temporizador de estados, reconciliador e recuperação | Métodos `synchronized` no registo. O monitor de heartbeat de cada réplica é usado sob essa proteção. `snapshot` devolve records de valores. Escolher destinos e reservar bytes são uma única secção crítica em `reserveAndChoose`. |
| `EscritaReplicada.emCurso` | Fila de escrita e consulta de existência pelo reconciliador | `ConcurrentHashMap` permite a consulta externa. O conteúdo mutável de cada `EscritaChunk` — pendentes, tentadas, entrada, ronda e prazo — é alterado apenas pela fila de escrita durante a execução normal. O encerramento limpa-o depois de drenar essa fila. |
| Transporte e modo de recuperação de `EscritaReplicada` | Arranque, fila de escrita e callbacks dos outros executores | `publicar` e `recuperacaoTotal` são `volatile`, garantindo visibilidade entre threads. Esta visibilidade não transforma operações sobre várias estruturas numa transação. |
| Fila de prioridade da ronda | Reconciliador | Variável local de `repararSubreplicados`; não é partilhada entre rondas nem com o hub. |
| `Reconciler.aObter` | Reconciliador, conclusão assíncrona de reparações e `/estado` | Conjunto de `ConcurrentHashMap`. Impede duplicar obtenções enquanto se espera pela fonte; `chunksEmReparacao` devolve uma cópia imutável. |
| `Reconciler.provas`, última revisão e instante do manifesto | Ronda, resposta e timeout de posse | Confinados ao executor de uma thread do reconciliador. O fecho só limpa as provas depois de o executor terminar. `iniciar` é sincronizado e a flag de encerramento é `volatile`. |
| `DesafiosPosse.desafios` e desafios consumidos | Selagem, reconciliador e recuperação total | Métodos `synchronized`. O consumo persiste o nonce antes de o devolver, evitando que consumidores concorrentes escolham o mesmo desafio ou que um reinício o reutilize. |
| `PedidosChunk.pendentes` | Recuperação, reconciliador, receção de `DATA` e timeout dos futuros | `ConcurrentHashMap` e um `CompletableFuture` por pedido. O identificador associa réplica e chunk. Sucesso, falha, timeout e fecho disputam a conclusão do mesmo futuro; apenas uma conclusão é aceite. A remoção condicional evita retirar outro pedido. |
| Operações assíncronas de `Recovery` | Chamadores, executor e encerramento | Conjunto concorrente de futuros e flag `fechado` `volatile`. O resultado e as falhas de cada recuperação são variáveis locais e devolvidos em estruturas imutáveis. |
| Manifestos, inventários, consultas e identificadores da recuperação total | Fila que recebe as respostas e thread de recuperação | `monitorTotal` protege a recolha e as transições de fase. `AtomicBoolean iniciouTotal` permite iniciar a recuperação total uma única vez. Contexto e fase têm visibilidade `volatile`. |
| Chunk aberto, prazo e falha de `ArquivoLocal` | Escrita de registos, temporizador e fecho | `registar`, `selarPorTempo` e `close` usam o monitor do arquivo. O temporizador conserva a identidade do chunk esperado e não sela um chunk que entretanto tenha sido substituído. |
| Canal, último LSN e estado de `RegistoLog` | Serviço de registo e consultas | Métodos `synchronized`, além do `FileLock` exclusivo para impedir outro processo de abrir o mesmo log para escrita. A flag `AtomicBoolean` de `RegistoService` coordena a rejeição de novos pedidos durante o fecho. |
| Sessões, chaves públicas, tokens e subscrições do hub | Threads WebSocket e comandos administrativos | Um único `PubSubHub.lock`. A flag de revogação de cada chave é `volatile`; uma publicação já enfileirada volta a verificar a autorização antes de ser processada. |
| `eventos-lider.txt` | Registo, hub, fila de ACK, reconciliador e recuperação | `EventosLider.registar` é `static synchronized`: serializa a escrita e `force(true)` de cada linha entre os componentes deste processo. Não é um bloqueio entre processos nem uma transação conjunta com `catalogo.txt`. |
| Material criptográfico e chunks em trânsito | Selagem, manifesto, recuperação e replicação | `ChunkCrypto` copia a master key no construtor e não a altera; cada operação cria os seus próprios `Cipher`, `Mac` e digest. `Sealed` copia os arrays ao receber e ao devolver bytes, evitando alterações externas ao payload partilhado. |
| Armazenamento da réplica | Operações recebidas e temporizador de heartbeat | A mesma fila de uma thread processa armazenamento, inventário, manifesto e heartbeat; `ArmazemReplica` não depende de acesso concorrente. A sessão usa futuros e campos `volatile` na comunicação com os callbacks WebSocket; o log da réplica tem escrita sincronizada. |

### Porque o reconciliador não lê um ACK a meio

Considere um chunk com uma cópia em A. Um ACK de B tem de acrescentar B e recalcular o estado segundo W. Se um leitor observasse o conjunto já com A/B e o estado ainda anterior, poderia publicar um manifesto incoerente. Se duas threads alterassem conjuntos lidos anteriormente, uma confirmação também poderia apagar a confirmação da outra.

`EscritaReplicada.confirmar` chama `Catalog.confirmar`, cujo método inteiro é `synchronized`. Dentro desse monitor, `confirmar` lê a entrada atual, cria o novo conjunto de cópias e calcula o novo estado. `guardarAlteracao` valida, publica o ficheiro por substituição atómica, substitui a entrada em memória e incrementa a revisão antes de libertar o monitor. O reconciliador usa o mesmo monitor para `snapshot`, `copias` e criação de manifestos: espera pelo ACK ou lê o estado anterior completo. Nunca recebe metade da alteração da entrada. Se a persistência falhar, a entrada anterior continua em memória e a confirmação não é contabilizada como aceite.

Os blocos explícitos `synchronized (catalogo)` de `removerExcesso` e `onInventario` protegem decisões que precisam de várias chamadas ao catálogo. Na remoção, a contagem atual, o R atual e as retiradas ficam na mesma secção crítica; um ACK não pode acrescentar uma cópia entre essa contagem e essas alterações. Na publicação do manifesto, snapshot, versão e revisão são obtidos sob o monitor; o envio ocorre depois de o libertar. Se houver outro ACK durante o envio, a revisão muda e uma ronda posterior publica a atualização.

### Esperas, revalidação e limites da atomicidade

Um snapshot pode envelhecer logo depois de ser obtido. O reconciliador pode selecionar um chunk subreplicado e, antes de obter a fonte, chegar um ACK ou mudar R. Por isso, `EscritaReplicada.reparar` volta a consultar a entrada, a existência de trabalho em curso e as cópias segundo o R atual na fila de escrita antes de iniciar o envio. As rondas seguintes tratam alterações posteriores. A remoção de excesso usa também o catálogo atual sob o seu monitor.

`Catalog.copiasNaoMortas` obtém primeiro um snapshot do registo de réplicas e só depois consulta as cópias, sem manter simultaneamente os dois monitores nesse método. O catálogo e a telemetria não constituem um snapshot global: uma réplica pode mudar de estado entre essas leituras. A política converge por rondas e conserva `SUSPEITA` na contagem. Os ACK atualizam o catálogo e a reserva em passos separados; o monitor do catálogo garante a coerência da entrada, não a atomicidade conjunta de catálogo, ocupação, eventos e rede. Os HB voltam a comunicar a ocupação real.

O callback do hub é invocado depois de libertar `PubSubHub.lock`; não executa uma alteração do catálogo enquanto mantém o bloqueio de autenticação. Os monitores do catálogo, do registo de réplicas e dos desafios podem abranger escrita em disco, mas não esperas por respostas remotas. `publish` enfileira o envio, sem esperar por um ACK. A recuperação espera pelos futuros fora da fila de receção e fora de `monitorTotal`. Não se deve acrescentar um `get`/`join` de um futuro dependente de ACK/DATA dentro da fila que recebe essas respostas, nem esperar por essa fila mantendo o monitor do catálogo.

A recuperação total é uma fase de arranque: o `LeaderBot` ainda não abriu `RegistoLog` nem ligou os listeners Discord. O reconciliador periódico e a escrita normal arrancam depois de reconstruir o arquivo; durante a recolha, a fila continua a entregar `DATA`, inventários e manifestos. `monitorTotal` coordena a transição da retenção dos inventários para a sua aplicação, evitando a aplicação contra um catálogo ainda vazio. O marcador persistente trata a interrupção entre as publicações do log e do catálogo, cuja atomicidade continua a ser por ficheiro.

No encerramento normal, o serviço de registo deixa de aceitar trabalho, drena a fila e sela o sufixo antes de fechar o log. A replicação deixa depois de iniciar rondas, termina a operação ativa do reconciliador, cancela as recuperações e pedidos pendentes e drena a fila de escrita antes de libertar as reservas. Um prazo de encerramento excedido é comunicado como erro; não é uma garantia de que uma operação de disco bloqueada terminará dentro desse prazo.

### Verificação de desenvolvimento

`ConcorrenciaTest` executa três verificações com threads simultâneas e pastas temporárias: confirmações de réplicas distintas preservam todas as cópias enquanto leitores verificam snapshots e o ficheiro publicado; duas colocações não reservam o mesmo espaço disponível; oito consumidores obtêm nonces distintos e estes continuam consumidos após reabrir os desafios. As barreiras coordenam o início das operações, sem depender de pausas arbitrárias. Os testes existentes cobrem ainda receção de `DATA` durante uma recuperação, ACK em trânsito durante alterações de R, revalidação das reparações e encerramento de uma operação ativa.

Executar `mvn test` no projeto do líder. Estas verificações não substituem as experiências com falhas e não demonstram a ausência de todas as intercalações possíveis; as experiências continuam para depois da revisão teórica.

## 12. Análise offline com ArquivoCheck

`ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]` lê apenas ficheiros. Não abre o log para escrita, não carrega nem cria chaves, não decifra chunks e não estabelece ligações ao hub ou ao Discord. O relatório é enviado para a saída padrão. Deve receber snapshots obtidos com os processos parados; ler pastas enquanto os processos escrevem não fornece uma fotografia consistente.

### Ficheiros de entrada

| Local | Ficheiro | Utilização |
|---|---|---|
| Pasta do líder | `registos.log` | Registos finais, no formato existente de `Registo.toLine()`. Obrigatório; um arquivo sem registos usa ficheiro vazio. |
| Pasta do líder | `catalogo.txt` | Catálogo final de seis campos. Obrigatório; pode estar vazio. |
| Pasta do líder | `registos-referencia.log` | Cópia de referência dos registos esperados, com os LSN e conteúdos originais. Sem este ficheiro, as perdas ficam indeterminadas. |
| Pasta do líder | `eventos-lider.txt` | Histórico de selagens, durabilidade, configuração, reparações, ACK e integridade. |
| Pasta do líder | `eventos-referencia.txt` | Histórico preservado antes de perder o disco do líder, necessário para classificar os registos perdidos e medir reparações anteriores à recuperação total. |
| Cada pasta de réplica | `<chunkId>.bin` e `.hdr` | Cópias físicas e tamanhos. O hash do `.bin` é calculado em leitura sequencial. |
| Cada pasta de réplica | `replica-info.txt` | Linha `id;quotaBytes`, escrita atomicamente pelo serviço no arranque, sem tokens ou chaves. |
| Caminho final opcional | `falhas.txt` | Uma linha `replica;instante` por falha, com instante em milissegundos Unix, no mesmo relógio dos eventos. |

O analisador não gera a referência a partir do resultado final. A referência tem de conservar os registos que se esperava recuperar; uma cópia feita apenas depois da recuperação esconderia as perdas. Preservar os registos e os eventos antes de apagar o disco do líder e, posteriormente, colocar essas cópias no snapshot de análise com os nomes indicados. Referência e resultado devem pertencer ao mesmo arquivo; diferenças de texto ou metadados para o mesmo LSN são apresentadas separadamente. Estes passos ficam para as experiências, depois da revisão teórica.

Snapshots anteriores à introdução de `replica-info.txt` continuam a poder ser analisados: o ID é inferido de `dados-<id>` (ou do nome da pasta), mas a quota e o desvio-padrão ficam indeterminados. É possível juntar ao snapshot um `replica-info.txt` com a quota efetivamente usada no ensaio; não se deve inventar uma quota. Bytes de manifesto, chaves, cabeçalhos e temporários não entram na ocupação de chunks. Um `.bin` com nome de hash entra na ocupação mesmo se estiver corrompido ou sem cabeçalho, tal como na réplica.

O líder regista `CONFIG_INICIAL;<R>` em cada arranque da escrita replicada e `CONFIG_R;<anterior>;<novo>` nas alterações. O último destes eventos no ficheiro final determina o R analisado, incluindo a reposição do valor inicial após um reinício. Se o snapshot não tiver estes eventos, o analisador usa `-Dtpf.r`, ou 3 por omissão; nesse caso, indicar explicitamente o valor usado no ensaio.

### Conteúdo do relatório

| Secção | Resultado |
|---|---|
| Durabilidade | LSN da referência ausentes no log final, agrupados em intervalos: nunca selados segundo o histórico, selados sem `DURAVEL` e duráveis perdidos. Mostra também o mesmo LSN com conteúdo/metadados diferentes. Sem referência não anuncia zero perdas; sem ficheiros de eventos não classifica a durabilidade. |
| Replicação final | União dos chunks do catálogo e das pastas: réplicas com `.bin`, pares com hash correto, cópias esperadas, ausentes e não catalogadas. Mostra separadamente as contagens `< R`, `= R`, `> R` dos chunks conhecidos com ficheiros físicos e com pares/hash válidos. Chunks desconhecidos são identificados, sem inflacionar as contagens dos conhecidos. |
| Ocupação | Bytes usados, quota e percentagem por réplica, excedentes de quota e desvio-padrão populacional em pontos percentuais. Quota zero tem percentagem indefinida. Se faltar uma percentagem, não apresenta um desvio-padrão parcial como se fosse global. |
| Reparações | Por falha: instante de `MORTA`, primeiro `REPARACAO`, último `ACK` correspondente, chunks com reparação confirmada e envios pendentes; inclui atraso até ao início e duração observada. |
| Zero-knowledge | Pesquisa em todos os ficheiros regulares, incluindo binários e subpastas, por qualquer janela de 9 pontos de código Unicode dos textos finais e de referência, codificada em UTF-8. Identifica ficheiro e LSN, sem imprimir o texto. |
| Integridade | Eventos `INTEGRIDADE` e `POSSE_FALHOU`, com instantes e contagens por réplica. |

A classificação de perdas depende de um histórico completo: a ausência de `DURAVEL` num ficheiro truncado não demonstra que o chunk nunca foi durável. Os dois ficheiros de eventos são unidos retirando apenas a sobreposição entre snapshots; eventos repetidos dentro de um ficheiro são conservados.

Para associar uma reparação a uma falha, o analisador identifica os chunks com ACK da réplica antes de `MORTA`, descontando remoções e falhas de posse observadas. Correlaciona depois cada `REPARACAO` com um ACK posterior do mesmo par chunk/destino. Não conta um ACK de outro destino nem um ACK anterior ao envio. Falhas repetidas da mesma réplica abrem janelas distintas; falhas sobrepostas podem partilhar reparações. As medidas são observações do histórico e o número de chunks com ACK de reparação não prova, por si só, a convergência de todo o arquivo para R.

O teste zero-knowledge pesquisa sequências literais UTF-8 com mais de oito caracteres, incluindo correspondências entre blocos de leitura. Conta ficheiros com ocorrências, mostrando uma por ficheiro. Sem textos com pelo menos nove pontos de código, o resultado é indeterminado. Zero ocorrências significa apenas que não foi encontrada essa forma de texto em claro, não constitui uma prova criptográfica. A validação de cópias neste utilitário exige o par `.bin`/`.hdr` e o hash correto; a autenticação GCM continua a pertencer à recuperação no líder. Ligações simbólicas, ficheiros ilegíveis e formatos inválidos provocam erro explícito, evitando um relatório de sucesso incompleto.

### Execução do analisador

A partir da raiz do repositório, após compilar o projeto do líder:

```powershell
mvn -f Sprints/E2-04/tpf-lider/pom.xml compile
java '-Dfile.encoding=UTF-8' -cp Sprints/E2-04/tpf-lider/target/classes tpf.ArquivoCheck './resultados/lider' './resultados/dados-A' './resultados/dados-B' './resultados/dados-C' './resultados/dados-D' './resultados/falhas.txt'
```

O último argumento é opcional. Para guardar o relatório em PowerShell, acrescentar `| Set-Content -Encoding utf8 './resultados/relatorio.txt'`; o destino deve ficar fora das pastas de réplica analisadas. O utilitário não precisa das dependências JDA no classpath.

Os testes de desenvolvimento usam apenas pastas temporárias: verificam as seis secções, perdas com histórico preservado, divergências de LSN, cópias corrompidas/incompletas, quotas, correlação das reparações, pesquisa Unicode entre blocos, ausência de informação e preservação dos ficheiros analisados. As experiências do sprint continuam para depois da revisão teórica.

## 13. Resultados e experiências

Estado: **não executadas**. Os testes automáticos não preenchem estas tabelas. Usar valores medidos apenas depois da revisão teórica, mantendo os snapshots de cada execução, os parâmetros efetivos, o log de referência, os eventos anteriores à perda do disco e `falhas.txt`. `Por medir` não significa zero. O ensaio 11(c) requer três execuções com réplicas diferentes.

### Métricas do épico, ponto 13

| Medida | Resultado |
|---|---|
| Latência até DURAVEL: média e máximo, em segundos | Por medir |
| MB guardados antes do primeiro SUBREPLICADO, para alfa 0 / 1 / 2 | Por medir |
| Dispersão da ocupação percentual em 11(b), para alfa 0 / 1 / 2 | Por medir |
| Atraso entre falha e início da reparação: mínimo, média e máximo, em segundos | Por medir |
| Intervalo entre MORTA e o último ACK da reparação, em segundos | Por medir |
| Tempo para convergir nas alterações de R para 2 / 4 / 3 | Por medir |
| Percentagem de chunks novos que chegam a E em 11(d) | Por medir |
| Chunks que terminam com quantidade de cópias diferente de R, por ensaio | Por medir |
| Ficheiros de réplicas onde se encontrou texto em claro | Por medir |

| Situação | Escritas aceites na falha | Mínimo de cópias observado | Registos perdidos | Deteção e instante | Reposição automática |
|---|---|---|---|---|---|
| Falha de réplica — 11(c) | Por medir | Por medir | Por medir | Por medir | Por verificar |
| Disco do líder perdido — 11(e) | Por medir | Por medir | Por medir | Por medir | Por verificar |
| Resposta com manifesto antigo — variante 11(e) | Por medir | Por medir | Por medir | Por medir | Por verificar |
| Byte adulterado — 11(f) | Por medir | Por medir | Por medir | Por medir | Por verificar |
| Ficheiros de chunks trocados — 11(f) | Por medir | Por medir | Por medir | Por medir | Por verificar |
| Chunks apagados com o processo ainda ativo — 11(f) | Por medir | Por medir | Por medir | Por medir | Por verificar |

### Preparação e origem das medidas

| Ensaio | Procedimento a realizar posteriormente | Evidência a conservar |
|---|---|---|
| 11(a) | Reproduzir a sequência da Figura 4, incluindo regresso de A, manifesto antigo e recuperação do líder. | Versões recebidas, LSN recuperados/perdidos, inventários, DELETE e log de referência. Os instantes e os 90/95 registos têm de resultar do ensaio, não de uma suposição do analisador. |
| 11(b) | Repetir colocação com alfa 0, 1 e 2 até surgir subreplicação. | Configuração, volume de `.bin`, quotas, percentagens e dispersão. |
| 11(c) | Falhar uma réplica durante a rajada e repetir com outras duas. | Instantes da falha, MORTA, REPARACAO, ACK, regresso e remoção do excesso. |
| 11(d) | Alterar R para 2, 4 e 3, juntar E com 10 MB e criar 200 registos. | Tempo até todos os chunks conhecidos terem R cópias e percentagem de chunks novos em E. |
| 11(e) | Interromper o líder durante a escrita, conservar referências e recuperar só com a chave e o registo de réplicas. | Registos esperados e finais, eventos de selagem/durabilidade, snapshots e relatório ArquivoCheck. |
| Variante 11(e) | Repetir com uma réplica a devolver manifesto antigo. | Versões, escolha do máximo autenticado e MANIFESTO-IGNORADO. |
| 11(f) | Adulterar um `.bin` em B, trocar dois em C e apagar três em D; recuperar. | Identificadores afetados, primeiro detetor, instante, reparações e perdas. |

Para a latência de um registo, associar o seu instante/LSN ao intervalo do chunk em SELADO e ao respetivo evento DURAVEL. Para a reparação, distinguir `primeiro REPARACAO - falha` de `último ACK - MORTA`; o analisador apresenta também `último ACK - primeiro REPARACAO`, que é uma duração diferente. Calcular em segundos a partir dos instantes em ms. Um snapshot final não revela sozinho o mínimo de cópias durante a falha: é necessário o histórico temporal. Para a convergência de R, começar em CONFIG_R e observar quando todos os chunks conhecidos atingem o novo alvo com pares válidos. Para E, o denominador é o número de chunks novos do período definido, não todos os chunks históricos nem o número de registos.

O enunciado usa `kill -9`, `kill -STOP` e `kill -CONT`. Os sinais STOP/CONT não estão disponíveis dessa forma no PowerShell Windows. Antes das experiências, definir um ambiente com esses sinais, por exemplo Linux/WSL, ou documentar um mecanismo equivalente e a diferença em relação ao enunciado. Nesta etapa não se suspenderam nem terminaram processos de ensaio.

### Falhas injetadas: pendência de implementação

As variantes seguintes são exigidas pelo sprint mas não têm ainda propriedades de ativação no código. Não utilizar nomes `tpf.*` inventados: `Wire` rejeita propriedades desconhecidas. A implementação e a validação dessas variantes continuam pendentes; não alterar silenciosamente o funcionamento normal para as simular.

| Variante | Comportamento a introduzir sob configuração de teste | Estado |
|---|---|---|
| 1 | Escolha de destinos sem reservar espaço, para observar excesso de quota. | Por implementar e executar |
| 2 | Identificador calculado sobre o conteúdo antes da cifra. | Por implementar e executar |
| 3 | ACK anterior à persistência da réplica, seguido de término imediato. | Por implementar e executar |
| 4 | Contar apenas VIVA na manutenção, excluindo SUSPEITA. | Por implementar e executar |
| 5 | Recuperação total que escolhe a primeira resposta de manifesto. | Por implementar e executar |
| 6 | Nonce de cifra fixo, em vez de aleatório. | Por implementar e executar |

## 14. Limitações e decisões de entrega

- Existe um único líder fixo. Enquanto está indisponível não se aceitam escritas nem se servem leituras decifradas. Não há eleição, replicação do líder, rotação da master key, códigos de apagamento, deduplicação ou comunicação direta entre réplicas.
- A confirmação de um registo local não assegura que o chunk já atingiu W ACK. Os cerca de 9 s são uma janela nominal com os valores por omissão; rede, quota, falta de réplicas, filas e retransmissões podem prolongá-la. Sem cópias suficientes não existe limite finito garantido até DURAVEL.
- A recuperação total só conhece os intervalos descritos pelo manifesto escolhido. Um inventário comunica IDs, não os LSN de chunks desconhecidos. Se o manifesto não os descreve, o protocolo manda apagá-los; não se pode garantir que todos os ACK posteriores ao último manifesto sejam recuperáveis após perda do disco.
- A escolha do manifesto considera as respostas recebidas na janela configurada. O máximo autenticado protege contra respostas antigas quando há uma versão superior disponível nessa janela; não prova que não exista outra versão mais recente numa réplica inacessível.
- A quota cobre os `.bin` dos chunks. Chaves, cabeçalhos, manifesto, temporários e logs também ocupam disco, fora dessa quota. Se não houver espaço ou candidatas elegíveis, um chunk pode continuar subreplicado.
- Existem oito desafios pré-calculados por chunk. Depois de consumidos, esse chunk deixa de ser selecionado para novos desafios; a leitura por FETCH continua a verificar hash e GCM. Não há reposição automática do conjunto esgotado.
- Hashes e GCM detetam conteúdo incorreto; não obrigam uma réplica a responder nem impedem apagar todas as cópias. Um ACK confirma a declaração da réplica; desafios e leituras verificam-na posteriormente. O DELETE não tem ACK próprio: a remoção física é observada por inventário e análise posterior.
- Os IDs de pedido correlacionam FETCH/DATA e os desafios POSSE. O protocolo de resposta MANIFESTO não transporta o pedido, pelo que a recolha usa identidade autenticada, fase e versão. A aplicação de inventários normais depende da ordem de receção; não existe uma versão global de inventário para ordenar snapshots entre ligações diferentes.
- As medidas dos heartbeats são atrasos de emissão até receção, não RTT. Pressupõem o relógio civil comum dos ensaios na mesma máquina; a deteção de falhas usa separadamente tempo monotónico. A ocupação e o catálogo não formam uma transação global.
- O transporte de exemplo é `ws://`: conteúdo dos registos cifrado, mas sem confidencialidade do transporte para tokens de registo, chaves públicas, tópicos, cabeçalhos e tráfego. O projeto não configura certificados TLS para disponibilizar um endpoint `wss://`.
- Publicações atómicas são por ficheiro e dependem de ATOMIC_MOVE no sistema de ficheiros. Marcadores permitem retomar interrupções; `force(true)` não garante sozinho a persistência de todos os metadados de diretório. A política de ACL Java deve ser avaliada no ambiente real e não elimina alterações maliciosas ao diretório por outros processos.
- `/config r` vale apenas para a execução atual. Um reinício usa o R inicial das propriedades JVM. O código herda `MORTA_MS = 10000`, enquanto o perfil temporal do épico usa 30000; os parâmetros efetivos têm de acompanhar os resultados.
- `ArquivoCheck` precisa de referência e histórico completos para classificar perdas. A pesquisa literal de texto não é uma prova criptográfica e não deteta, por si, problemas de geração de nonce. Ligações simbólicas ou ficheiros ilegíveis provocam erro, em vez de uma conclusão de sucesso parcial.
- A resolução de `.env` suporta a raiz do repositório e a pasta do projeto E2-04; outras pastas de execução não são detetadas automaticamente. As propriedades de falhas injetadas ficam para a preparação das experiências, depois da revisão teórica; medições, tabelas e aceitação experimental continuam por concluir.

## 15. Revisão teórica

Este guião prepara a discussão do código. A revisão oral com o grupo ainda não foi realizada. As respostas dependentes de ensaios permanecem em aberto até existirem medições; as explicações seguintes descrevem o funcionamento implementado.

### 1. Catálogo e informação necessária para recuperar

`master.key` permite derivar DEK e autenticar os chunks, mas não diz quais IDs existem, onde estão ou que intervalos cobrem. O catálogo associa esses elementos; o manifesto torna o catálogo recuperável a partir das réplicas. `replicas.txt` preserva as chaves públicas que permitem autenticar as fontes. O salt e o nonce não se perdem com o disco do líder: estão nos cabeçalhos guardados nas réplicas e regressam em DATA. Não são secretos. Saber apenas a chave e receber uma lista de IDs não substitui os intervalos do catálogo no protocolo implementado.

Percurso no código: `Catalog.chunksEntre`, `Recovery.pedirChunk`, `Sealed`, `ChunkCrypto.derive` e `ChunkCrypto.open`. Pergunta de verificação: que informação teria de ser acrescentada ao protocolo para recuperar um chunk desconhecido pelo manifesto?

### 2. Regresso de A e manifesto antigo

Depois de A ser declarada MORTA, as cópias dos seus chunks são repostas noutros destinos. Ao regressar, A autentica-se e envia o inventário; as suas cópias conhecidas voltam ao catálogo e podem criar excesso. O reconciliador remove das réplicas com menos espaço livre efetivo até R. Num arranque de recuperação total, o manifesto v1 de A é comparado com todas as respostas da janela; uma v5 que autentique prevalece sobre v1. Uma versão externa falsa falha a correspondência com a versão cifrada, e alterações ao conteúdo falham a autenticação GCM.

Código: `Reconciler.onInventario`, `removerExcesso`, `Catalog.abrirManifesto` e `Recovery.recuperarTudo`. Pergunta: uma v6 com tag inválida deve ganhar a uma v5 válida? Não; a comparação só usa candidatos autenticados.

### 3. O que a réplica aprende com o manifesto

A réplica vê versão externa, ID, salt, nonce, tamanho e momento de chegada. Guarda a representação cifrada e sabe qual versão devolver. Não obtém IDs dos outros chunks, réplicas de destino, LSN, autores ou conteúdos do catálogo, porque não tem a master key para derivar a DEK. O modelo protege conteúdo, mas deixa visíveis volume e ritmo. A geração do manifesto não torna a réplica capaz de autenticar a tag GCM.

### 4. Hash sobre o cifrado, hash e autenticação

O hash do cifrado identifica os bytes opacos guardados e permite verificar correspondência sem conhecer a chave. Hash do conteúdo em claro obrigaria a decifrar para verificar essa correspondência e poderia revelar a igualdade de conteúdo ou facilitar tentativas sobre textos previsíveis. O hash não impede um atacante de fabricar outros bytes e outro hash; a ligação ao ID esperado e a tag GCM são verificações distintas. GCM autentica conteúdo e AAD, incluindo versão, salt e nonce.

Código: `ChunkCrypto.hash`, `ChunkCrypto.aad`, `ChunkCrypto.open`, `PedidosChunk.onData` e `Catalog.abrirManifesto`. Primeiro verifica-se o hash; só depois se deriva a chave e se tenta GCM. Um salt trocado pode deixar o hash do `.bin` correto e, ainda assim, provocar falha GCM.

### 5. Parcial e total

Na parcial, o catálogo já existe: escolher chunks, ordenar as fontes não mortas pelo heartbeat observado, pedir DATA, verificar hash e tag, desserializar e filtrar os LSN. A parcial não lê o log nem a cache, mesmo que isso permitisse ocultar uma falha das réplicas. Uma lacuna produz `RecuperacaoIncompletaException` com diagnóstico e resultado parcial.

Na total, autenticar primeiro as réplicas, recolher manifestos durante toda a janela, escolher o máximo autenticado, instalar o catálogo, aplicar inventários, obter todos os chunks recuperáveis, validar continuidade e publicar log e catálogo. Só depois abrir o serviço de registos e ligar o Discord. A versão seguinte excede a recuperada e o LSN seguinte excede o último reconstruído. Se faltar um chunk exigido como durável, não se apresenta um log incompleto como recuperação bem-sucedida.

### 6. Concorrência no ACK

Sem sincronização, duas confirmações poderiam partir do mesmo conjunto e uma perder a cópia da outra; um manifesto também poderia ver cópias novas com um estado antigo. `Catalog.confirmar` e os leitores usam o mesmo monitor, publicam a nova entrada completa depois de persistir e devolvem snapshots imutáveis. A reserva de espaço é outra secção crítica, em `ReplicaRegistry.reserveAndChoose`; proteger apenas a escolha não protegeria a reserva feita depois. Consultar a secção 11 e os três testes de `ConcorrenciaTest`.

### 7. SUSPEITA, MORTA e janela de reparação

SUSPEITA ainda conta para R para evitar copiar todos os chunks durante uma interrupção curta. MORTA deixa de contar, originando reparação por prioridade. Diminuir o prazo de morte reduz a exposição a cópias efetivamente perdidas, mas aumenta reparações desnecessárias. A ronda acrescenta espera até à próxima verificação. Com falhas independentes de probabilidade p na mesma janela, perder todas as R cópias tem probabilidade `p^R`: `p²` para R=2 e `p³` para R=3. Falhas correlacionadas não seguem essa hipótese.

### 8. Durabilidade, perda e colocação

Com R=3 e W_MIN=2, W=2: duas cópias permitem DURAVEL, mas o chunk continua subreplicado até R. Maioria de ACK de armazenamento não equivale a consenso ou eleição de líder. Enquanto um chunk está aberto só existe no líder; um chunk sem W ACK não tem a mesma garantia de durabilidade. Os cerca de 9 s são nominais e a descoberta após perda do disco depende também do manifesto.

`Placement` ordena por uma transformação logarítmica da pontuação `livre^alfa / -ln(u)`, preservando a ordenação e evitando transbordo. Alfa=0 retira o peso do espaço entre candidatas elegíveis; alfa=1 pondera pelo espaço livre; alfa=2 acentua diferenças. A quota e as reservas continuam a filtrar candidatos em todos os casos. A distribuição observada, o momento de subreplicação e a dispersão só podem ser concluídos depois de medir 11(b). A proporção da primeira escolha não deve ser confundida com a distribuição das R escolhas.

### 9. Desafios, integridade e nonces

O líder pré-calcula o hash de um nonce seguido de um intervalo aleatório dos bytes cifrados. A réplica precisa desses bytes para responder; guardar apenas o hash integral do chunk não permite calcular a resposta pedida. O nonce de desafio é consumido e persistido antes do envio: reutilizá-lo permitiria responder com um resultado anterior. Oito desafios implicam um orçamento finito de verificações, e um desafio só verifica o intervalo selecionado. FETCH verifica o chunk inteiro quando é lido; o desafio pode detetar antes de uma leitura, mas depende da seleção aleatória, da ronda e da cobertura do intervalo.

O nonce de 12 bytes de AES-GCM é diferente do nonce de 32 bytes de desafio. Reutilizar um nonce GCM **com a mesma chave** compromete confidencialidade e autenticação. Neste projeto, cada chunk deriva uma DEK com salt próprio: fixar apenas o nonce, mantendo salts distintos, não demonstra por si reutilização do par chave/nonce entre chunks. A Falha 6 deve ser analisada com esta distinção, sem concluir que dois nonces iguais implicam automaticamente a mesma chave. `ArquivoCheck` procura texto literal, não certifica esta propriedade criptográfica.

### 10. Líder único e fronteiras do modelo

As réplicas têm apenas fragmentos cifrados: não conseguem servir os registos decifrados sem catálogo, ordenação e master key. Eleger outro líder exigiria coordenar um único escritor, evitar split-brain e preservar sequência, catálogo e versões; partilhar a master key alargaria também o conjunto de entidades capazes de decifrar ou forjar conteúdo autenticado. Esse trabalho está fora do âmbito. Códigos de apagamento reduziriam redundância para `(k+m)/k` e poderiam tolerar m fragmentos perdidos por conjunto, mas exigiriam obter e reconstruir fragmentos para reparar, também fora do âmbito.

Para a revisão oral, seguir estes dez temas por ordem e pedir que cada resposta indique a classe e o método relevantes. Só depois discutir as experiências. As conclusões sobre quantos registos se perderam, qual detetor atuou primeiro e que alfa teve melhor ocupação aguardam os resultados reais.

## 16. Verificação dos critérios de aceitação

Esta é uma revisão de código e testes, não uma aceitação experimental. Todos os ensaios e as medições finais continuam pendentes. As referências a testes são classes em `tpf-lider/src/test/java/tpf`, salvo indicação da réplica.

| Critério do sprint | Evidência atual | Falta para a aceitação final |
|---|---|---|
| SUSPEITA conserva cópias; MORTA desencadeia reposição até R. | `Reconciler.repararSubreplicados`; `ReconcilerTest.suspeitaNaoReparaMasMortaDesencadeiaReparacaoLocal`; integração em `EscritaReconciliacaoTest`. | Medir a falha real e o regresso em 11(c), incluindo três execuções. |
| Reparação prefere cache e usa FETCH verificado quando necessário. | `Reconciler.lerLocal`, `PedidosChunk.onData`; testes de fontes local, remota e corrompida em `ReconcilerTest`. | Evidência com cache ausente e processo de réplica real. |
| Regresso por inventário, remoção do excesso pelo espaço e DELETE de desconhecidos. | `onInventario` e `removerExcesso`; testes de regresso, ausência e excesso. | Observar inventário, DELETE e ficheiros após regresso real. |
| Corrupção detetada e cópia reposta. | `ReconcilerTest` cobre posse errada/timeout e reparação posterior; `RecoveryTest` cobre hash e GCM. | Executar adulterações de 11(f) e medir primeiro detetor, tempo e perdas. |
| Réplica persiste apenas manifesto superior e anuncia versão no HB. | `ArmazemReplica` e `OperacoesReplica`; `OperacoesReplicaTest` no projeto da réplica cobre persistência, versões e HB. | Verificar ficheiros e HB em processos reais, incluindo reinício. |
| Recuperação do intervalo exato, por réplicas, com alternativas e diagnóstico. | `RecoveryTest`, `RecoveryFilaTest` e `ComandosDiscordTest`: intervalos, corrupção, ausência de cache/log e resultado parcial. | Exercitar `/recuperar` no Discord e confirmar registos e anexo. |
| Hash anterior à decifra em chunks e manifestos. | `PedidosChunk.onData`, `ChunkCrypto.open`, `Catalog.abrirManifesto`; testes com hash e nonce adulterados. | Conservar os eventos de integridade dos ensaios. |
| Reconstrução só com chave e chaves públicas, seguida de continuação do LSN. | `RecoveryTotalTest` e `RecoveryArranqueTest`, incluindo hub controlado, marcador e retoma sem recifrar prefixo. | Fazer a perda real do disco em 11(e), preservar referências e comparar o log final. |
| Manifesto antigo perde para o máximo autenticado; variante incorreta usa a primeira resposta. | Percurso normal coberto por `RecoveryTotalTest`, incluindo resposta superior atrasada e forjada. | **Implementar a Falha 5** e executar a variante com manifesto antigo. Critério apenas parcialmente satisfeito. |
| Alterar R converge por reparação ou remoção. | `ConfiguracaoRTest` verifica 3→2→4→3, cópias físicas, ACK em trânsito e novos chunks; permissões em `ComandosDiscordTest`. | Medir convergência em 11(d), juntar E e medir a sua participação. |
| ArquivoCheck apresenta seis secções e confirma ausência de perdas duráveis/texto em claro na execução final. | `ArquivoCheckTest` verifica secções, perdas, corrupção, quotas, pesquisa literal e análise sem alterações. | Gerar relatório sobre snapshots reais e referências completas. Os zeros finais ainda não foram medidos. |
| Experiências e tabelas concluídas. | Tabelas e origem das medidas preparadas na secção 13. | **Por cumprir:** implementar as seis variantes, realizar a revisão oral, executar ensaios e preencher resultados. |

Pendências de entrega: revisão teórica com o grupo; implementação das variantes de teste; definição do ambiente dos sinais de falha; execução e conservação das evidências; preenchimento das tabelas; comparação final com estes critérios. Não foram efetuados commits, push, PR ou submissão nesta etapa de documentação.
