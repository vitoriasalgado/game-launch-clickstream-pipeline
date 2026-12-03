# game-launch-clickstream-pipeline

Estudo reproduzível de planejamento de capacidade com um pipeline de clickstream inteiramente sintético, inspirado em uma campanha fictícia de pré-venda de GTA VI. Usa Kafka para simular e analisar picos de tráfego, monitorar consumer lag e experimentar a escala de consumidores.

> **Nota de transparência:** este é um projeto de simulação. Todos os eventos, volumes, campanhas e métricas são sintéticos; não representam dados, previsões ou sistemas oficiais da Rockstar Games.

## Objetivo

Demonstrar, em um ambiente local reproduzível, como Kafka absorve rajadas de eventos quando a produção supera a capacidade de consumo. O experimento mede throughput, consumer lag, latência de fila, recuperação de backlog e os limites de paralelismo impostos pelo número de partitions.

O cenário pode ser executado antes ou depois do lançamento do jogo: os experimentos independem do calendário oficial e não acompanham uma campanha real. Seu valor está na reprodução dos testes e na análise das medições locais.

## Arquitetura

```mermaid
flowchart LR
    P["Gerador de eventos sintéticos"] -->|chave session_id| K["Kafka · game-clickstream-events · 6 partições"]
    K --> C["campaign-metrics · agregados por minuto"]
    K --> A["active-users · última atividade por sessão"]
    C --> DB["PostgreSQL"]
    A --> DB
    K -.-> UI["Kafka UI · lag e offsets"]
    P -.-> L["Logs · throughput e latência"]
    C -.-> L
    A -.-> L
```

Os dois grupos leem o tópico de forma independente e confirmam seus offsets após gravar no PostgreSQL. O `docker stats` complementa a observabilidade com CPU e memória dos containers. Consulte [as decisões de arquitetura](docs/architecture.md) para detalhes.

## Reproduzir o cenário principal

No ensaio de backlog, o producer entregou 5.000 eventos em dez segundos. Com um consumer, o lag zerou nas seis partições em aproximadamente 5,6 s, e o PostgreSQL registrou os 5.000 eventos.

1. Inicie o Kafka, crie o tópico e instale as dependências conforme as seções abaixo.
2. Prepare um PostgreSQL descartável e execute `python -m scripts.experimento_backlog` com as variáveis e os comandos do [roteiro de backlog](docs/experiments/experimento-backlog.md#reproduzir).
3. Confira no JSONL que o lag começa em zero, cresce enquanto o grupo está parado e volta a zero quando o consumer retoma. A última linha confere a contagem no banco.

O [relatório final](docs/relatorio-final.md) relaciona as medições às cinco perguntas do projeto. O [ensaio de escala](docs/experiments/experimento-escala.md) mostra a comparação com 3, 6 e 7 consumers. O [ensaio complementar de capacidade](docs/experiments/experimento-capacidade.md) mede rajadas com producer e consumer ativos e compara threads e processos. O [ensaio de contenção](docs/experiments/experimento-contencao.md) repete a comparação, mede esperas no PostgreSQL e varia o tamanho dos lotes.

## Cenários de carga sintéticos

| Perfil | Taxa alvo |
| --- | ---: |
| Normal | 500 eventos/s |
| Campanha/trailer | 5.000 eventos/s |
| Pico viral | 20.000 eventos/s |

## Como iniciar a infraestrutura local

Com Docker e Docker Compose disponíveis, execute na raiz do repositório:

```bash
cp -n .env.example .env
docker compose up -d kafka postgres kafka-ui
docker compose ps
```

O `cp -n` cria o `.env` apenas se ele ainda não existir, sem sobrescrever sua configuração local. Esse arquivo não deve ser versionado. O `docker compose ps` deve mostrar os três serviços em execução. A interface Kafka UI fica em <http://localhost:8081>.

Para parar os serviços sem remover os volumes de dados:

```bash
docker compose down
```

## Criar os tópicos Kafka

Com o Kafka iniciado conforme a seção anterior, execute os comandos abaixo na raiz do repositório. O script usa caminhos relativos a essa pasta.

Use Python 3.14. Se ainda não tiver um ambiente virtual, crie-o para manter as dependências do projeto separadas das demais instalações Python:

```bash
python3 -m venv .venv
```

Ative o ambiente no terminal e instale as dependências, incluindo as ferramentas de desenvolvimento:

```bash
source .venv/bin/activate
python -m pip install ".[dev]"
```

Defina o endereço do Kafka para o programa executado no Mac:

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

Essa variável vale para a sessão atual do terminal. Em um novo terminal, defina-a novamente antes de executar o script. O programa não carrega o arquivo `.env` automaticamente.

No mesmo terminal, execute o script de administração:

```bash
python src/admin/create_topic.py
```

O script garante que os tópicos de `config/topics.yaml` existam e aguarda a confirmação do Kafka ao criar cada um. A configuração padrão tem o tópico `game-clickstream-events` e o tópico de mensagens rejeitadas `game-clickstream-events-dlq`, ambos com seis partições, replicação 1 e retenção de um dia. Para instalações existentes, execute o comando novamente para provisionar a DLQ. Configurações dos tópicos já criados podem ser conferidas no Kafka UI em <http://localhost:8081>.

## Publicar um evento de exemplo

Com o Kafka rodando, o tópico criado e o ambiente virtual ativo, execute na raiz do repositório. Defina o endereço do broker na mesma sessão do terminal:

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

Execute o programa de publicação:

```bash
python -m src.producer.publish_example
```

Cada execução gera um evento sintético `game_page_view` com novo UUID e horário UTC, converte os dados para JSON e publica uma mensagem no primeiro tópico de `config/topics.yaml`. A chave Kafka recebe o mesmo valor do campo `session_id`: `session_exemplo_01` neste exemplo. O campo `page` segue o mapeamento por tipo de evento de `src/common/eventos.py`. O contrato e o mapeamento estão em [docs/event-contract.md](docs/event-contract.md).

O programa mostra `Evento entregue ao Kafka.` quando o callback recebe a confirmação de sucesso. Depois, exibe a quantidade de mensagens ainda pendentes ao terminar a espera de até dez segundos. O valor `0` significa que não restaram mensagens pendentes; sozinho, ele não confirma sucesso, pois uma falha de entrega também pode concluir a operação. Confira a resposta do callback.

Para inspecionar a publicação, abra <http://localhost:8081>, selecione `game-clickstream-events` e entre em **Messages**. Confira a chave, o JSON, a partition e o offset. Execute o programa novamente e atualize a lista para comparar dois eventos da mesma sessão.

Na validação manual de 27/10/2026, foram observados dois eventos com UUIDs diferentes e a seguinte distribuição:

| Evento | Chave Kafka | Partition | Offset |
| --- | --- | ---: | ---: |
| Primeiro | `session_exemplo_01` | 0 | 0 |
| Segundo | `session_exemplo_01` | 0 | 1 |

Essa observação confirma que, nessa execução, a mesma chave encaminhou os dois eventos à mesma partition, com offsets crescentes. Os números acima são evidência desse teste local, não valores que toda execução deva reproduzir. Outras sessões podem ir para outras partitions; a escolha também depende da regra de particionamento e da quantidade de partitions.

## Executar o consumer mínimo

Com o Kafka rodando, o tópico criado e as dependências instaladas em `.venv`, execute na raiz do projeto. Defina o endereço do broker na sessão do terminal:

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

Inicie o consumer para ler o tópico definido em `config/topics.yaml`:

```bash
.venv/bin/python -m src.consumers.consumir_eventos
```

O group `minimal-consumer` imprime partition, offset e conteúdo de cada mensagem e depois confirma o offset de forma síncrona. O commit registra a próxima posição de leitura daquela partition. O programa continua esperando quando não recebe mensagens; encerre com Ctrl+C, que mostra `Consumo interrompido.` e fecha o consumer.

Ao reiniciar o mesmo group, a leitura retoma dos offsets confirmados. Sem um offset válido, `auto.offset.reset=earliest` permite começar pelas mensagens mais antigas ainda disponíveis. Uma interrupção após imprimir e antes de confirmar pode causar releitura. A impressão é o processamento observável deste marco; não há gravação no PostgreSQL.

O procedimento de pausa, publicação e retomada, com offsets e lag observados, está em [Validação do consumer mínimo](docs/experiments/validacao-consumer-minimo.md). Um group recém-iniciado pode não ter offsets confirmados; o lag zero da interface, sozinho, não comprova que não há mensagens aguardando.

## Executar o gerador de carga sintética

Com o Kafka rodando, o tópico criado e o ambiente virtual ativo, execute na raiz do projeto. Defina o endereço do broker e escolha um dos perfis `normal`, `campaign_trailer` ou `viral_peak`:

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export LOAD_PROFILE=normal
python -m src.producer.gerar_eventos
```

`LOAD_PROFILE` seleciona a configuração em `config/load-profiles.yaml`; se não for definido, o padrão é `normal`. Cada perfil configura:

- `target_events_per_second`: taxa alvo de enfileiramento, não garantia de entrega.
- `duration_seconds`: janela em que o programa tenta gerar e enfileirar eventos.
- `active_sessions`: quantidade de sessões sintéticas reutilizadas durante a execução.
- `event_type_weights`: pesos relativos para sortear os seis tipos. Eles não representam conversões reais nem garantem proporções exatas em cada sessão.
- `delivery_timeout_ms`: prazo de entrega de uma mensagem, usado pelo cliente Kafka.
- `flush_timeout_seconds`: espera máxima pela conclusão dos envios ao terminar a janela de geração.

O gerador sorteia uma sessão e um tipo por evento, publica o JSON usando `session_id` como chave e processa as confirmações durante a execução. Se a fila local do cliente estiver cheia, espera espaço e tenta novamente o mesmo evento, respeitando a janela de geração. Não há impressão nem `flush` por mensagem: a drenagem ocorre uma vez ao final. A criação automática de tópicos está desabilitada, e a idempotência do producer está habilitada para preservar a ordenação nas retentativas do cliente. Isso não representa tolerância a falhas distribuída: o ambiente continua com um broker e fator de replicação 1.

Ao terminar, o programa imprime um resumo JSON com contagens e tempos medidos:

| Campo | Significado |
| --- | --- |
| `gerados` | Eventos construídos em memória. |
| `enfileirados` | Eventos aceitos na fila local do producer; não são confirmações de entrega. |
| `entregues` | Entregas confirmadas com sucesso pelo callback. |
| `falhas_entrega` | Envios concluídos com erro no callback. |
| `nao_enfileirados` | Eventos gerados que não entraram na fila antes do fim da janela. |
| `pendentes` | Mensagens ainda pendentes quando a espera final terminou. |
| `esperas_fila_cheia` | Tentativas adiadas por falta de espaço na fila local; não equivalem a consumer lag. |
| `primeiro_erro` | Primeira falha de entrega reportada, quando houver. |
| `tempo_geracao_s` | Duração observada da geração, incluindo controle de taxa e espera por espaço. |
| `tempo_drenagem_s` | Tempo gasto aguardando os envios após encerrar a geração. |
| `tempo_total_s` | Geração mais drenagem final. |
| `taxa_enfileiramento_observada_eventos_s` | Enfileirados divididos pelo tempo de geração. |
| `taxa_entrega_observada_eventos_s` | Entregues divididos pelo tempo total, incluindo a drenagem. |

A taxa alvo é apresentada separadamente das taxas observadas. Falhas, pendências ou eventos não enfileirados resultam em código de saída 1; uma taxa observada abaixo da meta não é, por si só, erro de execução. O processo pode durar mais que `duration_seconds` devido à drenagem final. Atingir 500, 5.000 ou 20.000 eventos/s deve ser verificado no MacBook e registrado com o resumo da execução; testes unitários não comprovam essas taxas reais.

O sorteio modela intensidade e mistura de eventos, não um funil de navegação causal: ele não exige que uma sessão passe por checkout antes de um evento de conclusão. Essa é uma simplificação explícita do experimento sintético de capacidade.

## Executar as métricas de campanha

O group `campaign-metrics` conta eventos por minuto UTC de `occurred_at`, campanha, página e tipo. Ele lê o tópico completo independentemente de `minimal-consumer`, grava os resultados no PostgreSQL e confirma offsets depois da transação. O processamento fecha lotes por quantidade ou prazo; não há gravação por evento fora da transação do lote.

Com a configuração local já ajustada pela autora, inicie o PostgreSQL. O Compose publica a porta 5432 somente em `127.0.0.1` e preserva o volume existente:

```bash
docker compose up -d postgres
```

Instale as dependências desta versão no ambiente virtual, incluindo Psycopg:

```bash
.venv/bin/python -m pip install ".[dev]"
```

No terminal que executará os comandos Python, defina `KAFKA_BOOTSTRAP_SERVERS`, `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER` e `POSTGRES_PASSWORD` com os valores do seu ambiente. `.env.example` documenta as chaves e contém somente exemplos. Os programas Python não carregam `.env` automaticamente. Não publique os valores da senha.

Aplique o SQL versionado em uma transação antes de iniciar os consumers. O comando pode ser repetido para criar tabelas ou índices faltantes.

```bash
.venv/bin/python -m src.admin.aplicar_schema
```

Com Kafka, tópico e tabelas disponíveis, inicie o consumer:

```bash
.venv/bin/python -m src.consumers.campaign_metrics.consumir_eventos
```

`CAMPAIGN_METRICS_BATCH_SIZE` e `CAMPAIGN_METRICS_BATCH_SECONDS` têm defaults 100 e 1. São limites de formação do lote, não garantias de throughput ou latência. Ctrl+C fecha o consumer; o lote ainda não gravado fica disponível para releitura.

Uma repetição de `event_id` não incrementa novamente o agregado. Eventos antigos sem `page` entram em `pagina_nao_informada`. Em execução pelos comandos da aplicação, mensagens inválidas no contrato são publicadas na DLQ. O consumer grava o lote válido pendente antes e só confirma o offset da rejeição depois da entrega à DLQ. Falhas de persistência ou de entrega interrompem o processo. O log indica grupo, tópico, partição, offset e razão da rejeição, sem mostrar os bytes originais. As consultas de conferência estão em `sql/consultar_metricas.sql`, e os testes e resultados em [Validação de campaign-metrics](docs/experiments/validacao-campaign-metrics.md).

## Consultar sessões e usuários ativos

Com o mesmo tópico, esquema e variáveis de conexão da seção anterior, inicie o group de atividade:

```bash
.venv/bin/python -m src.consumers.active_users.consumir_eventos
```

Em outro terminal, com as variáveis de conexão do PostgreSQL, consulte as sessões e os usuários distintos ativos nos últimos cinco minutos. Use `--janela-minutos 10` para consultar uma janela de dez minutos.

```bash
.venv/bin/python -m src.consumers.active_users.consultar_atividade
```

A consulta usa a última atividade registrada por sessão no horário do evento. Duas sessões recentes do mesmo usuário contam como duas sessões e um usuário. Os resultados dependem dos eventos já consumidos. O índice em `ultima_atividade` permite buscar a faixa da janela. Para acompanhar crescimento, execute `sql/inspecionar_crescimento.sql` na conexão PostgreSQL do projeto. A consulta mostra tamanho total e uma estimativa das linhas. O schema preserva as sessões antigas e o histórico de deduplicação. Veja o procedimento e os resultados em [Validação de active-users](docs/experiments/validacao-active-users.md).

## Acompanhar o pipeline durante uma carga

Com Kafka, PostgreSQL e os dois consumers em execução, rode o gerador conforme a seção de perfis de carga. O resumo do producer mostra a taxa alvo e a taxa de entrega confirmada ao Kafka, em eventos/s.

Cada processo de consumo emite um resumo JSON aproximadamente a cada cinco segundos. `mensagens_por_s` usa a quantidade de mensagens de lotes cujos offsets foram confirmados por completo, dividida pela duração efetiva do intervalo. O resumo inclui a média e o máximo, em milissegundos, da idade do evento na leitura e do tempo entre sua criação e a confirmação da gravação no PostgreSQL. Sem amostras válidas, os campos de latência retornam `null`. Eventos com `occurred_at` posterior ao horário de leitura são contados em `horarios_futuros`. Aguarde a próxima emissão após a carga para capturar o último intervalo completo.

Os marcos `atribuicao` e `primeira_mensagem` são emitidos como `consumo_inicio`. O resumo periódico inclui `etapas_ms` com amostras, p50, p95, máximo e total do preparo, da formação do lote, da gravação SQL e do commit Kafka. `mensagens_dlq` conta rejeições com entrega confirmada e offset original confirmado.

Abra o Kafka UI em `localhost:8081` e selecione **Consumers**. Abra `campaign-metrics` e `active-users` para acompanhar o lag e os offsets por partição. Durante a carga, execute `docker stats` em outro terminal para observar CPU e memória dos containers. Ctrl+C fecha a visualização.

O [registro do Marco 7](docs/experiments/validacao-observabilidade.md) descreve o ensaio, os pontos de medição e suas limitações.

## Verificações locais

Com o ambiente virtual ativo, os comandos abaixo verificam problemas no código, conferem a formatação e executam os testes, respectivamente:

```bash
python -m ruff check src tests scripts
python -m ruff format --check src tests scripts
python -m pytest tests -v
```

Os testes automatizados verificam a configuração de partitions, o contrato do evento, os seis tipos permitidos, usuário e sessão, o formato do primeiro UUID e a diferença entre identificadores, além do horário ISO 8601 em UTC. Para o gerador de carga, um relógio e um producer simulados verificam controle de taxa, chave igual ao `session_id` do JSON, contagem de confirmações e falhas, fila cheia, drenagem limitada e cálculos de throughput. Esses testes não acessam um broker. A entrega do evento de exemplo e sua partition foram validadas manualmente conforme o procedimento acima; a carga real do gerador precisa de sua própria execução e registro.

Os testes do consumer usam um cliente Kafka simulado para verificar processamento antes do commit, ausência de confirmação quando o processamento falha ou a mensagem contém erro e fechamento na interrupção ou em falhas. Eles não comprovam recuperação de offsets ou lag no broker real; a validação manual está no documento do consumer mínimo acima.

## Convenção de nomes de funções

As funções criadas no projeto devem ter nomes em português, em `snake_case` e sem acentos, como `criar_evento` e `confirmar_entrega`. Funções de teste preservam o prefixo `test_`, seguido de um nome em português. Essa convenção também se aplica a novas funções e à revisão gradual do código existente.

Nomes de funções e métodos das bibliotecas, campos do contrato de evento e chaves de configuração de APIs permanecem conforme suas definições originais.

## Documentação do projeto

Consulte [o PRD](docs/prd.md), [a arquitetura](docs/architecture.md), [o contrato de eventos](docs/event-contract.md) e [o roadmap](docs/roadmap.md).

## Testes de integração

A execução padrão de pytest pula os testes de banco se `TEST_POSTGRES_DSN` não estiver definido. Use um PostgreSQL reservado para testes: cada caso cria e remove somente um schema exclusivo. Com a variável configurada no terminal, execute a persistência real:

```bash
.venv/bin/python -m pytest tests/integration/test_persistencia_campaign_metrics.py -v
```

A validação conjunta também exige `TEST_KAFKA_BOOTSTRAP_SERVERS`. Ela publica seis eventos sintéticos em `game-clickstream-events`, um em cada partition, e deixa esses eventos sujeitos à retenção normal do tópico. Usa offsets iniciais em um group novo e exclusivo; não redefine offsets dos grupos da aplicação. Evite outras publicações durante essa rodada. O group de teste e o schema SQL são removidos ao final:

```bash
.venv/bin/python -m pytest tests/integration/test_campaign_metrics_kafka.py -v -s
```

O workflow tem jobs separados para lint e testes unitários, e para integração. O job de integração sobe Kafka e PostgreSQL descartáveis com Docker Compose, espera os serviços responderem e cria os tópicos de teste.
