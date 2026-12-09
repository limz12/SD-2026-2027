# E2-04 — manutenção e recuperação

## Arranque

Compilar e testar com `../../.tools/apache-maven-3.9.16/bin/mvn.cmd test` dentro de cada projeto. O líder usa o mesmo `-Dtpf.dataDir` e credenciais Discord da E2-03. Cada réplica executa `tpf.ReplicaService <id> <ws://host:porto> <quotaBytes> [token]` numa pasta própria. A opção `tpf.falha=1..6` ativa uma falha experimental e deve ser usada apenas nos ensaios indicados.

`tpf.reconciliacao=5000`, `tpf.manifesto=10000`, `tpf.esperaManifesto=10000` e `tpf.reparacoes=20` são milissegundos, milissegundos, milissegundos e chunks por ronda. Escolhemos 10 s para o manifesto para publicar depressa uma alteração sem produzir uma versão a cada heartbeat. A janela de perda após falha do líder inclui até `SELAGEM_MS + ACK_TIMEOUT_MS`, 9 s com os valores por omissão, além dos registos de uma selagem ainda sem quórum.

## Protocolo

Todas as mensagens são texto com `;` e campos binários em Base64. `FETCH;pedido;chunkId` pede `DATA;replica;pedido;chunkId;versaoChave;salt;nonce;dados`. `DELETE;chunkId` apaga uma cópia. `MANIFESTO;versao;chunkId;versaoChave;salt;nonce;dados` transporta o catálogo cifrado. `MANIFESTO?;pedido` pede a versão guardada. `INVENTARIO?;pedido` obtém `INVENTARIO;replica;pedido;n;chunkIds`, com os IDs separados por vírgulas. `POSSE?;pedido;chunkId;inicio;comprimento;nonce` obtém `POSSE;replica;pedido;sha256(nonce || bytes)`. O tópico dirigido é `tpf-r-<id>`, as difusões usam `tpf-ctl` e as respostas chegam por `tpf-lider`. O líder valida a identidade autenticada da ligação e o identificador do pedido.

O manifesto contém uma linha inicial `versão;R` e, depois, as linhas de `catalogo.txt` em UTF-8. É cifrado com `ChunkCrypto` usando HKDF e AES-256-GCM. O nome/hash refere-se ao texto cifrado. A linha de versão dentro do conteúdo autenticado impede que uma réplica aumente a versão exterior de um manifesto antigo. `manifesto-versao.txt` guarda a versão publicada mais recente. O alvo R também é guardado localmente em `r.txt`. Cada réplica guarda apenas a versão superior em `manifesto.bin`, com substituição atómica.

Na recuperação total, o inventário pode conter chunks confirmados depois da última publicação do manifesto. O líder verifica hash e GCM desses chunks, lê os intervalos LSN e acrescenta os que têm quórum. Rejeita intervalos sobrepostos ou uma sequência recuperada com lacunas.

## Concorrência

`Catalog` e `ReplicaRegistry` protegem as suas alterações com métodos sincronizados e publicam ficheiros por `ATOMIC_MOVE`. `EscritaReplicada` serializa selagem, ACK, heartbeat, inventário, posse e rondas de reconciliação numa fila única. O temporizador do `Reconciler` apenas submete trabalho a essa fila. `Recovery` mantém pedidos `FETCH` por UUID em `ConcurrentHashMap`, permitindo aguardar numa thread separada enquanto a fila trata as respostas. O reconciliador observa um snapshot completo do catálogo depois de cada ACK, nunca uma alteração a meio.

## ArquivoCheck

Executar `tpf.ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]` com o classpath do líder. Para medir perdas, guardar antes da falha uma cópia do log de referência como `referencia.log` na pasta do líder analisada. `falhas.txt` usa `<replica>;<instanteUnixMs>`. O relatório apresenta durabilidade, replicação no disco, ocupação, reparações, texto em claro e integridade. Cada réplica grava `quota.txt` para permitir a análise offline.

## Questões de reflexão

1. Os chunks identificam bytes, mas o catálogo liga IDs a intervalos LSN e a cópias. Sem esse mapa, a recuperação não saberia quais os chunks necessários nem a sua ordem.
2. O manifesto v1 de A é ignorado quando existe v3 válido. A cifra autenticada por GCM impede uma réplica sem a master key de forjar um catálogo novo. A versão autenticada está dentro do texto cifrado.
3. Uma réplica vê apenas a versão, o hash e bytes cifrados do manifesto. Não conhece registos, intervalos LSN nem os IDs de outras réplicas nele contidos.
4. O hash do texto cifrado permite validar bytes sem divulgar igualdade de textos em claro. A Falha 2 faz o `STORE` falhar porque a réplica calcula o hash dos bytes cifrados.
5. `ChunkCrypto.aad` constrói o AAD. `Recovery.pedirChunk` compara SHA-256 antes de `ChunkCrypto.open`. `Recovery.recuperarTudo` escolhe a maior versão cujo conteúdo abre e cuja versão interna coincide.
6. Um snapshot durante um ACK poderia mostrar a nova cópia antes da gravação do catálogo. A fila de `EscritaReplicada` e os métodos sincronizados de `Catalog` evitam essa leitura intermédia.
7. Uma réplica `SUSPEITA` ainda pode guardar os bytes. Contá-la evita reparações desnecessárias numa pausa curta. A Falha 4 mostra o excesso temporário se só `VIVA` contar.
8. A contagem exata de registos perdidos em 11(e) depende da execução manual. Deve ser comparada com o chunk aberto e as selagens ainda sem quórum, dentro da janela aproximada de 9 s.
9. Os desafios são pré-calculados sobre bytes conhecidos do líder, guardados em `desafios.txt` e retirados do ficheiro quando usados. A reutilização permitiria responder com uma resposta antiga sem ler o chunk.
10. Vários candidatos a líder com a mesma chave precisariam de coordenação de autoridade e versão. Sem ela, poderiam publicar catálogos divergentes e executar DELETE incompatíveis.

## Secção 13 — resultados dos ensaios

Os valores abaixo pertencem aos ensaios manuais 11(a)–11(f) e às falhas injetadas. Preencher após guardar as pastas e executar `ArquivoCheck` em cada cenário.

| Ensaio | Escritas aceites durante falha | Mínimo de cópias | Registos perdidos | Deteção e instante | Reposição automática |
| --- | ---: | ---: | ---: | --- | --- |
| 11(a) | por medir | por medir | por medir | por medir | por medir |
| 11(b) | por medir | por medir | por medir | por medir | por medir |
| 11(c) | por medir | por medir | por medir | por medir | por medir |
| 11(d) | por medir | por medir | por medir | por medir | por medir |
| 11(e) e variante | por medir | por medir | por medir | por medir | por medir |
| 11(f) | por medir | por medir | por medir | por medir | por medir |
| Falhas 1–6 | por medir | por medir | por medir | por medir | por medir |
