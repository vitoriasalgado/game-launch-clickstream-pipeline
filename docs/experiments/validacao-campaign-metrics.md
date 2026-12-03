# Validação de campaign-metrics — persistência e reprocessamento

## Contexto

Validação local com Kafka e PostgreSQL reais em **30/11/2026**. Todos os eventos são sintéticos; não representam dados ou sistemas da Rockstar Games/GTA VI. O objetivo foi conferir agregados conhecidos e simular uma falha entre o commit SQL e a confirmação de offsets Kafka. Não foi um experimento de capacidade.

O teste usa `executar_consumo`, a mesma função usada pelo programa do group `campaign-metrics`, mas configura um group exclusivo `validacao-campaign-<uuid>` para preservar os offsets da aplicação. A inicialização dos offsets desse group novo usa os finais atuais das seis partitions antes da publicação, isolando os seis eventos desta rodada. Essa preparação não demonstra recuperação do histórico inteiro do tópico.

## Configuração e medições

| Item | Condição ou resultado |
| --- | --- |
| Ambiente | MacBook, Kafka 4.3.1 e PostgreSQL 17.11 em containers locais |
| Carga | Seis eventos sintéticos conhecidos; sem perfil contínuo e sem taxa alvo |
| Tópico | `game-clickstream-events`, seis partitions |
| Particionamento do teste | Um evento explicitamente enviado a cada partition, com chave `session_id` |
| Group validado | Group de teste exclusivo, executando a função do consumer de métricas |
| Consumers | Um por vez; primeiro na execução com falha injetada e depois na retomada |
| Outros groups | Quantidades e atividade não medidas |
| PostgreSQL | Container temporário sem volumes existentes; schema exclusivo por teste |
| Lote desta validação | Seis mensagens, prazo de formação de 20 segundos |
| Defaults da aplicação | 100 mensagens ou 1 segundo desde a primeira mensagem |
| Janelas de evento | Duas janelas UTC de um minuto, iniciadas em 12:03 e 12:04 |
| Tipos de evento | Os seis tipos do contrato |
| Página antiga | Um evento sem `page`, contado em `pagina_nao_informada` |
| Entregas ao Kafka | Seis confirmações sem erro; zero mensagens pendentes no produtor |
| Resultado após a primeira gravação | Seis identificadores e soma das contagens igual a seis |
| Resultado após releitura | Seis identificadores e soma das contagens ainda igual a seis |
| Offsets após falha injetada | Iguais aos offsets iniciais nas seis partitions |
| Offsets após retomada | Avanço de uma posição em cada partition |
| Duração | A execução isolada bem-sucedida do teste levou 7,16 s, incluindo preparação e limpeza; fases não cronometradas separadamente |
| Taxas efetivas de produção e consumo | Não medidas em eventos/s |
| Lag por group/partition | Não amostrado ao longo do teste; foram comparados offsets antes e depois |
| Latência de fila/processamento | Não medida |
| Tempo de recuperação | Não isolado do tempo total do teste |
| CPU e memória | Não coletadas |

## Procedimento reproduzível

O teste está em `tests/integration/test_campaign_metrics_kafka.py`. Com dependências instaladas, Kafka acessível e um banco reservado para testes, configure no terminal `TEST_POSTGRES_DSN` e `TEST_KAFKA_BOOTSTRAP_SERVERS`. Não é necessário carregar `.env`. A conexão do banco deve permitir criar schemas de teste.

Execute na raiz do projeto:

```bash
.venv/bin/python -m pytest tests/integration/test_campaign_metrics_kafka.py -v -s
```

O teste realiza as seguintes etapas:

1. Cria um group exclusivo com offsets iniciais nos finais atuais do tópico.
2. Publica seis eventos conhecidos, um por partition, com seis tipos e duas janelas.
3. Executa o consumer até gravar o lote; injeta uma exceção na chamada que confirmaria offsets Kafka.
4. Consulta o PostgreSQL e confirma seis identificadores e seis contagens. Confere que os offsets Kafka não avançaram.
5. Reinicia o consumo com o mesmo group e permite a releitura e a confirmação Kafka.
6. Confere novamente seis identificadores e seis contagens, preservando os tipos, páginas e janelas, e verifica o avanço dos offsets.
7. Remove o group exclusivo e o schema de teste. Os eventos publicados ficam no tópico até sua retenção normal.

## Persistência e rollback

`tests/integration/test_persistencia_campaign_metrics.py` verifica duplicação dentro do mesmo lote e em lotes seguintes, separação das dimensões, rollback da inserção do identificador quando a gravação do agregado falha, lote vazio e rejeição de uma conexão que não permita concluir a transação antes de retornar.

Os testes unitários verificam a função de janela escrita pela autora, contrato e UTC, compatibilidade de eventos sem página, confirmação por partition somente após persistir, fechamento por prazo mesmo sem novas mensagens, erros de SQL/Kafka, interrupção e descarte do lote pendente em rebalanceamento. Eles não substituem a execução real descrita acima.

## Conclusão e limitações

A validação observou a releitura após uma gravação SQL já confirmada sem incremento duplicado dos agregados. Os offsets só avançaram na execução que permitiu o commit Kafka. A falha foi injetada na chamada do cliente; não houve queda real do broker, perda de rede ou encerramento abrupto do processo.

O primeiro ensaio completou as verificações de dados, mas falhou na limpeza por um timeout do cliente administrativo temporário. A limpeza foi corrigida para manter `AdminClient` vivo até a operação terminar e usar prazo explícito; a repetição terminou com sucesso. Esse ensaio não foi tratado como teste aprovado.

Os resultados cobrem poucos eventos e um consumer por vez, sem demonstrar capacidade, ganho com múltiplos consumers ou estabilidade prolongada. A atribuição explícita de partitions no teste não mede a distribuição pelo particionador padrão. A deduplicação depende da retenção dos identificadores no PostgreSQL, e sua tabela cresce com o número de eventos únicos. O teste não constitui uma transação distribuída entre SQL e Kafka e não valida efeitos externos adicionais.


## Verificações finais locais

Em 30/11/2026, a suíte completa com as conexões de teste configuradas terminou com **98 testes passando**: 90 unitários, sete de persistência PostgreSQL e um combinando Kafka e PostgreSQL. Essa execução levou 7,39 s, incluindo preparação e limpeza dos casos de integração. Ruff lint passou e Ruff formatação conferiu 17 arquivos Python. A revisão independente dos arquivos não apontou bloqueadores.

Os 98 resultados acima são da execução local. Após a integração do [PR #7](https://github.com/vitoriasalgado/game-launch-clickstream-pipeline/pull/7), o [CI da branch principal](https://github.com/vitoriasalgado/game-launch-clickstream-pipeline/actions/runs/46651983046) passou. A suíte padrão pulava os oito casos que dependiam dos serviços reais quando as variáveis de integração não estavam configuradas.
