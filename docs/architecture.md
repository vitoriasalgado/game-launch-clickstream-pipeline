# Arquitetura

O gerador publica eventos sintéticos no tópico `game-clickstream-events`, usando `session_id` como chave de partição. Isso preserva a ordem dos eventos dentro da mesma sessão.

### Decisão de particionamento

`session_id` é uma decisão intencional do MVP, e não uma simplificação acidental. O pipeline mede comportamento de navegação e atividade recente, ambos conceitos naturalmente organizados por sessão. A consequência aceita é que sessões diferentes do mesmo `user_id` podem cair em partitions distintas; portanto, não há garantia de ordem entre sessões de um mesmo usuário. Se uma extensão futura exigir uma linha do tempo global por usuário, a chave poderá ser alterada para `user_id`, com o trade-off de concentrar mais tráfego de usuários muito ativos na mesma partition.

Dois consumer groups leem o mesmo tópico de forma independente:

- `campaign-metrics`: produz agregações por página, campanha, tipo de evento e janela de tempo.
- `active-users`: guarda a última atividade de cada sessão e permite consultar sessões ativas e usuários distintos em uma janela configurável.

Dentro de um consumer group, cada partition é atribuída a apenas um consumer por vez, mas um consumer pode receber várias partitions. Por exemplo, seis partitions podem ser distribuídas entre três consumers, com duas para cada um em uma atribuição equilibrada. Outro group recebe sua própria atribuição e lê essas mesmas partitions de forma independente.

Com seis partitions nesse tópico, no máximo seis consumers do mesmo group podem ter partitions atribuídas simultaneamente. Ao adicionar um sétimo, pelo menos um fica sem partition desse tópico; o limite de paralelismo do group não aumenta. Aumentar consumers até esse limite também não garante ganho proporcional de throughput: os experimentos devem medir o efeito da distribuição dos eventos e dos gargalos locais.

O PostgreSQL guarda os agregados de campanha e o estado de atividade por sessão. O Kafka UI mostra o lag e os offsets, os logs em JSON registram throughput e latência conforme o componente, e o `docker stats` mostra CPU e memória dos containers.

### Geração de carga e confirmação de entrega

O gerador lê taxa alvo, duração, quantidade de sessões, pesos dos tipos e prazos de entrega de `config/load-profiles.yaml`. Usa um relógio monotônico para planejar os envios a partir do início da execução e tenta acompanhar a taxa alvo sem garanti-la. Publica com `session_id` como chave e mantém a idempotência do producer habilitada para preservar a ordenação em retentativas. Se a fila local do cliente encher, processa confirmações e aguarda espaço até o fim da janela. Essa fila pertence ao cliente Kafka e não substitui o broker como buffer do pipeline.

As contagens distinguem eventos gerados, enfileirados, entregas confirmadas, falhas e pendências. O `flush` final tem prazo limitado; a taxa de entrega observada usa o total confirmado dividido pelo tempo de geração mais drenagem, enquanto a taxa de enfileiramento usa apenas a janela de geração. Não há `flush` nem log por evento. Os testes unitários simulam relógio e producer; as taxas efetivas do MacBook dependem de execução real documentada.

MinIO e Parquet não integram o caminho crítico do MVP. Foram deliberadamente adiados para evitar que armazenamento de eventos brutos desvie o foco dos experimentos de Kafka, consumer lag e paralelismo.

### Persistência de métricas de campanha

As decisões aprovadas usam janelas fixas de um minuto em UTC, calculadas a partir de `occurred_at`, com contagens por campanha, página e tipo de evento. O módulo `agregacao.py` valida o JSON e o contrato, calcula o início do minuto e prepara as dimensões. `occurred_at` deve conter fuso UTC; timestamps sem fuso ou com deslocamento diferente de zero são rejeitados. Eventos atrasados atualizam sua janela de origem, sem um mecanismo de fechamento definitivo de janelas. Eventos antigos sem `page` são agrupados como `pagina_nao_informada`, sem inferir sua página pelo tipo. Os novos eventos recebem a página em `criar_evento`, conforme o contrato.

A persistência em `src/consumers/campaign_metrics/persistencia.py` recebe eventos já preparados e exige uma conexão Psycopg 3 em autocommit, sem transação externa em curso, com uma transação explícita por lote. Essa exigência impede que um savepoint seja confundido com o commit definitivo antes de avançar offsets Kafka. A tabela `eventos_contabilizados_campanha` tem `event_id` como chave primária; apenas os identificadores inseridos nessa transação contribuem para `metricas_campanha`. A chave do agregado é `(inicio_janela, campaign_id, page, event_type)`. O registro do identificador e o incremento do agregado são confirmados juntos; uma falha desfaz ambos.

Os eventos são ordenados por identificador e os agregados por chave para manter uma ordem consistente de aquisição de locks entre consumers. A função retorna a quantidade de eventos novos somente após concluir a transação. O consumer confirma offsets Kafka depois desse retorno e somente para mensagens tratadas com sucesso. São enviados explicitamente o tópico, a partition e o offset seguinte à última mensagem tratada em cada partition; erros individuais no resultado do commit síncrono são verificados. Se o commit SQL ocorrer e o commit Kafka falhar, a releitura encontrará os identificadores e não incrementará novamente. Isso não torna PostgreSQL e Kafka uma transação distribuída.

Foi escolhido SQL direto com Psycopg, sem ORM ou coordenação distribuída de transações. O identificador do contrato permite reconhecer eventos repetidos mesmo que sejam republicados em outra posição Kafka. A tabela de identificadores é exclusiva das métricas de campanha; não será compartilhada com `active-users`, pois os grupos devem produzir seus efeitos independentemente. Os identificadores não são removidos automaticamente: removê-los permitiria duplicar contagens em um replay. Os IDs, os agregados e o estado de sessão não têm limpeza automática. `sql/inspecionar_crescimento.sql` consulta o tamanho total e a estimativa de linhas das três tabelas. Uma política de retenção precisa definir por quanto tempo o replay continuará idempotente e por quanto tempo uma sessão ainda pode ser atualizada.

`python -m src.admin.aplicar_schema` aplica `sql/init/001_schema.sql` em uma transação e cria tabelas e índices faltantes. Alterações de definição ou transformação de dados continuam exigindo um plano de migração. PostgreSQL foi configurado para acesso do Python no Mac apenas por `127.0.0.1:5432`. Os testes de persistência usam schemas temporários exclusivos em um banco de testes e não dependem do `.env`.


O group `campaign-metrics` lê o tópico independentemente do consumer mínimo e de `active-users`. Os lotes fecham por tamanho ou prazo desde a primeira mensagem: os defaults são 100 mensagens e 1 segundo, configuráveis por `CAMPAIGN_METRICS_BATCH_SIZE` e `CAMPAIGN_METRICS_BATCH_SECONDS`. O prazo controla a formação do lote, não limita o tempo de SQL ou do commit Kafka.

Ao encontrar um evento inválido, o comando do consumer conclui o lote válido pendente, confirma a entrega do evento rejeitado a `game-clickstream-events-dlq` e só então confirma seu offset original. O envelope guarda grupo, tópico, partição, offset, motivo e o payload em Base64. Os bytes ficam fora dos logs. O envelope aumenta o tamanho da mensagem. Se o broker recusar o envio à DLQ, o offset original permanece pendente. A chave de origem distingue os dois grupos e permite localizar duplicações se ocorrer falha entre publicar na DLQ e confirmar o offset. Quem lê a DLQ pode encontrar uma cópia da mesma mensagem original por grupo consumidor. Para identificar repetições dentro do mesmo grupo, use a chave com grupo, tópico, partição e offset.

Erros de leitura, SQL, entrega à DLQ ou commit Kafka interrompem o consumer. Um conflito entre sessão e usuário continua causando rollback do lote. Ctrl+C, revogação e perda de partições descartam o lote não confirmado para permitir releitura. O loop protege sua inicialização e fecha o consumer em `finally`.

A validação com Kafka e PostgreSQL reais usa um group de teste exclusivo e schemas SQL descartáveis. A falha entre os commits é injetada na chamada Kafka, mantendo reais a leitura e a gravação no banco. O procedimento e as limitações estão em [Validação da persistência de campanha](experiments/validacao-campaign-metrics.md). `active-users` e descrito abaixo.

## Atividade por sessao e usuario

O group `active-users` le o mesmo topico com offsets independentes de `campaign-metrics`. Uma unica tabela `sessoes_ativas` armazena `session_id` como chave primaria, `user_id` e `ultima_atividade`. A tabela guarda o estado mais recente, inclusive sessoes que ja expiraram; o nome nao significa que todas as suas linhas estao ativas na consulta.

Foi escolhido acompanhar sessoes e obter usuarios por `COUNT(DISTINCT user_id)`, em vez de manter duas tabelas de estado. Assim, duas sessoes recentes de uma pessoa contam como duas sessoes e um usuario, sem sincronizar uma segunda copia da atividade.

O horario e o do evento (`occurred_at`), e nao o momento do processamento. Isso evita tornar atual uma navegacao antiga ao recuperar backlog. A janela padrao aprovada e de cinco minutos e pode ser alterada na consulta. A faixa inclui seus dois limites: inicio da janela e instante consultado. O índice B-tree em `ultima_atividade` favorece janelas seletivas; o PostgreSQL pode preferir outra estratégia conforme a distribuição.

A persistencia usa `GREATEST` para manter a atividade maxima. Uma repeticao ou um evento atrasado preserva o estado, sem uma tabela adicional de deduplicacao. O UPSERT so atualiza se o usuario coincide; uma divergencia gera erro e rollback de todo o lote, inclusive das linhas anteriores. As sessoes sao ordenadas antes da gravacao para manter uma ordem consistente de locks.

O consumer segue o padrao existente de lotes: 100 mensagens ou um segundo, configuraveis por `ACTIVE_USERS_BATCH_SIZE` e `ACTIVE_USERS_BATCH_SECONDS`. Confirma offsets explicitos por partition somente depois do commit SQL. Falhas interrompem o consumo; revogacao, perda de partitions e Ctrl+C descartam o lote ainda nao gravado para permitir releitura. A validacao de contrato foi extraida para `src/common/eventos.py` e e usada pelos dois consumers. Os dois grupos compartilham o loop de lotes, a confirmação de offsets e a inicialização em `src/consumers/consumo_em_lotes.py`. Cada módulo de entrada define seu grupo, suas variáveis de lote e as funções de preparo e persistência.

O estado mais recente atende a atividade atual, nao reconstroi snapshots historicos. Horarios futuros nao entram na faixa consultada, mas, se recebidos, podem manter um maximo futuro ate o relogio alcanca-lo. Nao ha correcao automatica de relogio ou limpeza das sessoes antigas; o crescimento da tabela e uma limitacao para os experimentos posteriores.

## Observabilidade dos consumers

Cada processo registra em JSON a taxa de mensagens com offsets confirmados. O intervalo é de aproximadamente cinco segundos e o cálculo usa a duração efetiva, medida com relógio monotônico. Um intervalo que ainda não terminou no momento do desligamento não gera resumo. Se o Kafka devolver um erro em alguma partição, o consumer interrompe a execução e o lote inteiro fica fora da métrica, mesmo que offsets de outras partições tenham avançado.

A latência usa dois pontos. A primeira amostra compara o `occurred_at` com o relógio UTC na leitura. A segunda inclui o tempo monotônico até o término da transação SQL. Média e máximo usam somente horários válidos de mensagens cujo offset foi confirmado. Horários futuros ficam em um contador à parte.

O Kafka UI exibe lag por grupo e partição. O `docker stats` fornece CPU e memória dos containers durante a carga. O procedimento e as evidências estão no [registro do Marco 7](experiments/validacao-observabilidade.md).

O loop emite os marcos de atribuição de partições e de primeira mensagem. O resumo de cada intervalo informa p50, p95, máximo, total e número de amostras de quatro etapas: preparo e validação por mensagem, formação por lote, gravação SQL e commit Kafka. Os percentis usam o posto mais próximo para cima. A formação vai da inclusão da primeira mensagem ao início da gravação e pode incluir o preparo das seguintes. Por isso, somar as durações de preparo e formação contaria parte do tempo duas vezes.
