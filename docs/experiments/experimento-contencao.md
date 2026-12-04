# Contenção no PostgreSQL e escala de consumo

Em 3 de dezembro de 2026, o ensaio repetiu a recuperação do mesmo backlog com três, seis e sete consumers de métricas de campanha em threads e processos separados. Uma comparação adicional variou o tamanho máximo dos lotes com seis threads.

## Desenho

O producer publicou uma vez com o perfil sintético `campaign_trailer`, a 5.000 eventos/s por 10 s e com 6.000 sessões possíveis. Confirmou **50.000 mensagens a 4.999,55/s**, sem falhas ou pendências. As partições 0 a 5 receberam **8.317, 8.715, 8.462, 7.776, 8.290 e 8.440** mensagens, com 12,1% de diferença entre a menor e a maior. A chave Kafka continuou sendo `session_id`.

Cada condição teve três rodadas em grupos e schemas PostgreSQL novos. Todas releram os mesmos eventos a partir do offset zero, mantendo as partições, as chaves Kafka, os IDs e as chaves de agregação. A escala usou lotes de até 100 mensagens. A comparação de lotes usou limites 100, 500 e 1.000, com o prazo de 1 s em todos os casos. A ordem dos tamanhos de grupo e dos lotes girou a cada repetição. Para cada tamanho de grupo, a ordem entre threads e processos alternou por repetição.

Os workers rodaram no host com Python 3.14.6 no macOS 26.4.1 ARM64. Kafka 4.3.1, PostgreSQL 17.11 e Kafka UI rodaram em containers. Cada worker abriu seu próprio cliente Kafka e sua própria conexão PostgreSQL. Os processos usaram `spawn` e um evento de encerramento do `multiprocessing`, sem usar um servidor de eventos intermediário a cada verificação. A série anterior usava um proxy de `Manager` no modo processos. Esta comparação usa apenas as rodadas deste ensaio.

## Tempos de recuperação

Os tempos partem do acionamento dos workers. **Último SQL** é o maior instante de retorno da função de gravação, que encerra a transação. **Último commit** é o maior instante de retorno bem-sucedido do commit síncrono dos offsets no consumidor. **Lag zero** é a primeira leitura Kafka em que os offsets confirmados alcançaram o final das seis partições. O observador consulta Kafka separadamente, então pode enxergar o offset antes de o commit retornar ao cliente. A vazão usa 50.000 divididos pelo tempo da primeira mensagem ao último commit.

### Escala com lote de 100

Cada célula mostra mediana [mínimo–máximo] de três rodadas. Tempo em segundos e vazão em mensagens/s.

| Grupo | Primeira mensagem | Último SQL | Último commit | Lag zero | Vazão após primeiro evento |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3 threads | 6,172 [6,115–6,196] | 19,586 [17,819–21,436] | 19,587 [17,820–21,437] | 19,662 [17,884–21,602] | 3.711 [3.281–4.292] |
| 3 processos | 6,448 [6,420–7,538] | 15,847 [15,727–22,270] | 15,848 [15,728–22,271] | 16,091 [15,815–22,381] | 5.303 [3.394–5.388] |
| 6 threads | 6,126 [6,117–6,137] | 14,590 [14,491–16,938] | 14,591 [14,492–16,939] | 14,689 [14,672–17,208] | 5.907 [4.629–5.970] |
| 6 processos | 6,517 [6,507–6,572] | 13,916 [13,401–17,357] | 13,916 [13,401–17,358] | 14,099 [13,533–17,446] | 6.758 [4.636–7.252] |
| 7 threads | 6,126 [6,113–6,127] | 14,565 [14,163–23,829] | 14,567 [14,164–23,831] | 14,664 [14,362–23,942] | 5.914 [2.824–6.220] |
| 7 processos | 6,608 [6,450–6,706] | 16,941 [13,409–17,605] | 16,942 [13,411–17,606] | 17,112 [13,532–17,752] | 4.885 [4.546–7.183] |

### Lote com seis threads

| Limite por lote | Primeira mensagem | Último SQL | Último commit | Lag zero | Vazão após primeiro evento |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 6,129 [6,122–6,133] | 15,337 [15,074–17,441] | 15,338 [15,075–17,443] | 15,486 [15,209–17,500] | 5.430 [4.421–5.585] |
| 500 | 6,127 [6,116–6,136] | 15,027 [14,263–15,622] | 15,027 [14,264–15,624] | 15,289 [14,528–15,669] | 5.611 [5.270–6.145] |
| 1000 | 6,118 [6,107–6,128] | 15,417 [13,979–16,176] | 15,418 [13,981–16,178] | 15,655 [14,007–16,230] | 5.376 [4.965–6.367] |

O último commit retornou 1,0 [0,6–2,6] ms após a última transação SQL. A diferença assinada entre a primeira observação de lag zero e o último commit foi 131,9 [26,8–268,6] ms. As duas distribuições resumem as 27 rodadas. Todas chegaram a lag zero e reconciliaram 50.000 eventos e IDs únicos no banco.

De três a seis membros, a vazão mediana depois da primeira mensagem aumentou 59,2% nas threads e 27,4% nos processos. Com sete membros, um ficou sem partição nas seis rodadas. A mediana mudou pouco nas threads e piorou nos processos. Com seis membros, os processos chegaram ao último commit mais cedo na mediana, com sobreposição das faixas dos dois modos. A dispersão, o startup e os recursos compartilhados limitam a comparação. O ensaio não isolou o custo do GIL.

Com seis threads, o tamanho 500 teve a menor mediana até o último commit, seguido de 100 e 1.000. As três faixas se sobrepõem. A redução de transações de 503 para 102 ou 53 conviveu com gravações individuais mais longas nas janelas medidas. O caminho SQL ainda deduplica cada evento e atualiza as agregações. A série não sustenta mudar o padrão do lote com base no tempo de recuperação.

### Efeito do lote parcial na vazão

Com seis workers, cada um recebeu uma partição. Em todas as rodadas, os totais de 503, 102 e 53 transações coincidiram com o mínimo calculado a partir dos volumes por partição e dos limites de lote. Como nenhum desses volumes é múltiplo dos limites testados, houve pelo menos um lote parcial por worker. Quando o último lote parcial fecha pelo prazo, sua formação pode acrescentar até cerca de 1 s à janela de vazão, aproximadamente 11–12% de uma drenagem de 8,5 a 9,3 s. A coleta não registrou quais lotes fecharam pelo prazo nem quanto dessa espera entrou em cada rodada.

**Análise de sensibilidade.** Se descontarmos 1 s da duração implícita nas vazões medianas de três e seis threads, elas passam de 3.711 para cerca de 4.009 eventos/s e de 5.907 para cerca de 6.698 eventos/s. Nesse cenário, o ganho seria de cerca de 67%, ante os 59,2% observados. A conta mostra como uma espera fixa afetaria mais a configuração rápida. O ensaio não mediu essa espera separadamente nas duas configurações.

## Esperas no PostgreSQL

O runner identificou as conexões de cada rodada por `application_name`. Consultou `pg_stat_activity` em uma conexão de observação fora do grupo, registrando estado, `wait_event_type` e `wait_event` por sessão. Para as sessões observadas em `Lock`, chamou `pg_blocking_pids(pid)`. A tabela soma as três rodadas por condição e considera as consultas entre a primeira mensagem do grupo e a última transação SQL.

**Amostras** conta consultas ao PostgreSQL. **Sessões observadas** soma a quantidade de sessões retornadas por consulta. **Com Lock** conta consultas com pelo menos uma sessão nesse estado. **Com bloqueador** conta consultas com pelo menos um PID retornado para essas sessões. **Sessões em Lock** conta observações individuais e uma sessão pode aparecer em mais de uma consulta. A fração usa consultas, sem estimar porcentagem de tempo bloqueado. Esperas inteiramente entre duas amostras podem passar despercebidas.

| Grupo, lote de 100 | Amostras | Sessões observadas | Com Lock | Com bloqueador | Observações de sessão em Lock | Amostras com Lock |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 threads | 155 | 465 | 2 | 2 | 3 | 1,3% |
| 3 processos | 129 | 387 | 0 | 0 | 0 | 0,0% |
| 6 threads | 106 | 636 | 0 | 0 | 0 | 0,0% |
| 6 processos | 97 | 582 | 3 | 3 | 3 | 3,1% |
| 7 threads | 120 | 840 | 2 | 1 | 2 | 1,7% |
| 7 processos | 105 | 735 | 5 | 4 | 5 | 4,8% |

| Limite por lote, seis threads | Amostras | Sessões observadas | Com Lock | Com bloqueador | Observações de sessão em Lock | Amostras com Lock |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 114 | 684 | 2 | 2 | 2 | 1,8% |
| 500 | 100 | 600 | 3 | 3 | 4 | 3,0% |
| 1000 | 104 | 624 | 1 | 1 | 3 | 1,0% |

O intervalo mediano entre consultas ao PostgreSQL foi 0,259 s considerando as medianas das rodadas. No total, houve 1.030 consultas e 5.553 observações de sessões. Locks apareceram em 18 consultas, com PID bloqueador em 16.

Das 22 observações individuais em `Lock`, 21 foram `transactionid` e uma foi `tuple`. Por exemplo, 10,707 s após acionar seis processos na primeira repetição, o PID PostgreSQL 128 aguardava `transactionid` com o PID 126 como bloqueador, enquanto 126 aparecia em `IO/WalSync`. As observações mostram contenção entre sessões nesse ambiente. A consulta não identifica a relação, a chave de agregação ou o tempo total de bloqueio.

### Transações e latência amostrada

O total de transações veio do wrapper de gravação. Já as médias de duração da gravação e da formação de lote vieram das janelas periódicas que o consumer conseguiu emitir antes de parar. Dentro de cada rodada, a média de cada etapa usa a quantidade de lotes nas janelas. Operações finais podem ficar pendentes de emissão, por isso a tabela registra quantas mensagens entraram no resumo de latência. A idade começa no `occurred_at` e aumenta ao reler a mesma carga mais tarde. A média até gravar variou de 17,71 a 474,99 s nas janelas emitidas, acompanhando a idade do backlog ao longo do experimento. Compare a vazão e os tempos desde o acionamento para avaliar configurações.

| Grupo, lote de 100 | Transações | SQL médio por lote (ms) | Formação média (ms) | Mensagens nas janelas |
| --- | ---: | ---: | ---: | ---: |
| 3 threads | 502 [502–502] | 69,95 [60,02–81,02] | 2,29 [2,28–8,23] | 49.200 [42.600–50.000] |
| 3 processos | 502 [502–502] | 46,95 [46,12–77,23] | 2,04 [1,70–3,72] | 49.900 [49.900–49.938] |
| 6 threads | 503 [503–503] | 82,76 [81,70–111,52] | 12,79 [2,41–12,83] | 46.924 [46.700–46.924] |
| 6 processos | 503 [503–503] | 73,71 [66,98–111,85] | 1,80 [1,64–2,42] | 34.400 [31.400–46.600] |
| 7 threads | 503 [503–503] | 80,79 [79,91–191,39] | 5,20 [2,55–13,82] | 45.800 [32.515–50.000] |
| 7 processos | 503 [503–503] | 102,94 [67,70–117,14] | 2,20 [1,73–2,30] | 45.700 [34.000–49.200] |

| Limite por lote, seis threads | Transações | SQL médio por lote (ms) | Formação média (ms) | Mensagens nas janelas |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 503 [503–503] | 92,10 [88,67–116,45] | 6,18 [2,41–14,22] | 49.866 [44.900–50.000] |
| 500 | 102 [102–102] | 443,43 [396,20–485,76] | 44,42 [19,95–67,85] | 48.276 [40.617–50.000] |
| 1000 | 53 [53–53] | 886,05 [814,81–1.040,24] | 39,05 [21,09–136,04] | 47.776 [30.000–50.000] |

## Recursos e reprodução

Foram 154 amostras por container, da abertura de cada rodada à primeira observação de lag zero, coletadas a cada cerca de 3 s. Os picos de CPU e memória foram 691,76% e 1,14 GiB no Kafka, 204,23% e 55,06 MiB no PostgreSQL e 50,45% e 506,4 MiB na Kafka UI. A porcentagem de CPU do Docker agrega o uso de mais de um núcleo. CPU e memória podem ter atingido seus picos em momentos diferentes. A coleta cobre os containers.

Use Kafka local e um PostgreSQL descartável, como no [ensaio de backlog](experimento-backlog.md#reproduzir). O broker precisa permitir criação e remoção dos tópicos e grupos temporários. O usuário do banco precisa criar schemas. O script cria o tópico, os grupos e os schemas do ensaio e remove esses recursos ao encerrar.

```bash
porta_contencao=$(docker port backlog-postgres 5432)
porta_contencao=${porta_contencao##*:}

KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 \
BACKLOG_POSTGRES_DSN="postgresql://teste:senha_sintetica_teste@127.0.0.1:${porta_contencao}/teste" \
  .venv/bin/python -B -m scripts.experimento_capacidade contencao \
    > /tmp/ensaio-contencao.jsonl
```

O JSONL identifica comparação, repetição, grupo, tamanho do lote, atribuição, marcos por worker, offsets, esperas PostgreSQL e o total validado. Para replicar os recursos dos containers, colete `docker stats --no-stream` a cada iteração com horário UTC e uma pausa de 1 s entre consultas.
