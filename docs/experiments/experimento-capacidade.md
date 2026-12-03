# Capacidade local com produção simultânea e escala

Em 3 de dezembro de 2026, os perfis sintéticos `campaign_trailer` e `viral_peak` formaram backlog mesmo com o consumer já ativo. O ensaio de escala comparou três, seis e sete consumers em threads e em processos Python separados, relendo uma única publicação. O [ensaio de contenção](experimento-contencao.md) repetiu as combinações, variou o tamanho do lote e mediu a separação entre a gravação, o commit e o lag zero.

## Configuração

- Kafka 4.3.1, Kafka UI e PostgreSQL 17.11 em containers locais. Producer e consumers em Python 3.14.6 no macOS 26.4.1 (ARM64).
- Um tópico descartável de seis partições por cenário, chave Kafka `session_id`, espaço de 6.000 sessões sintéticas e política de particionamento padrão do producer. Um grupo e um schema PostgreSQL vazios por rodada.
- Consumer de `campaign-metrics` com lote de até 100 mensagens ou 1 s. Cada membro usou cliente Kafka e conexão PostgreSQL próprios. Os cenários simultâneos usaram um membro.
- O produtor leu os perfis de `config/load-profiles.yaml`. O burst `viral_peak` usou 3 s e os demais usaram 10 s. As sessões e a duração do burst foram configuradas no runner.
- O runner consultou offsets confirmados e finais por partição com uma pausa configurada de 0,25 s entre consultas. As leituras de offsets não são atômicas entre partições. O primeiro lag zero é identificado na amostra seguinte à recuperação.

## Produção e consumo simultâneos

Antes de publicar, o runner conferiu pelo Kafka o grupo em estado `STABLE`, um membro com as seis partições e lag zero em todas as partições.

| Perfil | Duração alvo | Taxa alvo | Entregues | Taxa efetiva de entrega | Confirmadas durante a sobreposição | Pico de lag | Do fim da produção ao lag zero | Consumo até lag zero |
| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| `campaign_trailer` | 10 s | 5.000/s | 49.995 | 4.998,92/s | 19.600 em 9,971 s (1.965,65/s) | 30.210 | 14,887 s | 2.008,44/s |
| `viral_peak` | 3 s | 20.000/s | 60.000 | 19.922,01/s | 3.100 em 2,907 s (1.066,26/s) | 56.800 | 26,921 s | 2.004,24/s |

A taxa efetiva de entrega inclui o flush do producer. A sobreposição vai do início da produção à última consulta antes do fim do flush e inclui apenas offsets confirmados. O consumo até lag zero usa todo o intervalo da produção ao primeiro lag zero observado. Os dois ensaios terminaram com os seis offsets atualizados e totais de agregados e IDs únicos no PostgreSQL iguais aos entregues. O producer registrou zero falhas, mensagens pendentes e descartes antes do enfileiramento.

| Perfil | Lag nas partições 0–5 no pico | Lag nas partições 0–5 na primeira amostra após a produção | Amostras de lag e intervalo mediano / máximo |
| --- | --- | --- | --- |
| `campaign_trailer` | 4.987, 5.303, 5.073, 4.723, 4.999, 5.125 | 4.920, 5.232, 5.003, 4.660, 4.929, 5.051 | 110, 0,256 / 0,265 s |
| `viral_peak` | 9.571, 10.017, 9.375, 8.768, 9.448, 9.621 | 9.571, 10.017, 9.375, 8.768, 9.448, 9.621 | 129, 0,258 / 0,279 s |

| Perfil | Primeiro `poll` | `on_assign` | Grupo observado estável | Primeira mensagem | Idade na leitura média / máx. | Idade até gravar média / máx. |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `campaign_trailer` | 0,013 s | 3,083 s | 3,141 s | 3,221 s | 7,179 / 13,850 s | 7,226 / 14,906 s |
| `viral_peak` | 0,017 s | 3,090 s | 3,155 s | 3,234 s | 14,231 / 26,804 s | 14,278 / 26,843 s |

Os marcos de startup partem do acionamento do worker e incluem a conexão PostgreSQL até a primeira chamada a `poll`. A idade começa em `occurred_at`, então inclui o tempo no producer e no Kafka. As médias de idade ponderam todas as mensagens confirmadas e os máximos são os maiores valores observados.

O pico curto entregou quase quatro vezes mais mensagens por segundo. O consumer confirmou menos mensagens por segundo durante a janela de 3 s e, ao incluir a drenagem, os dois cenários ficaram em torno de 2 mil por segundo. O backlog mais alto no pico curto aumentou a idade das mensagens e prolongou a recuperação. Essa é a vazão observada de um consumer e da configuração local testada.

## Escala sobre a mesma carga

O producer confirmou **50.000 entregas a 4.999,12 mensagens/s** com o mesmo perfil `campaign_trailer`, sem falhas ou pendências. As seis partições receberam, em ordem, **8.283, 8.699, 8.424, 7.701, 8.389 e 8.504** mensagens. A maior recebeu cerca de 13% mais mensagens que a menor. No [ensaio anterior de 5.000 mensagens](experimento-escala.md), essa razão foi 2,40. O total permaneceu idêntico entre as seis rodadas, sem produção concorrente, e o grupo de cada rodada terminou com lag zero e 50.000 agregados e IDs confirmados no PostgreSQL.

As rodadas alternaram threads e processos para cada quantidade de membros. O runner verificou pelo Kafka a atribuição das seis partições e registrou o PID de cada membro. Os modos usaram o mesmo loop e o mesmo tópico. Processos usaram `spawn`.

| Rodada | Partições por membro | Ociosos | Primeira queda de lag (s) | Até lag zero (s) | Vazão desde acionamento (msg/s) | Vazão desde a primeira mensagem (msg/s) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 3 threads | 2, 2, 2 | 0 | 6,339 | 17,979 | 2.781,06 | 4.230,92 |
| 3 processos | 2, 2, 2 | 0 | 6,563 | 18,162 | 2.753,03 | 4.249,32 |
| 6 threads | 1, 1, 1, 1, 1, 1 | 0 | 6,291 | 15,590 | 3.207,26 | 5.279,78 |
| 6 processos | 1, 1, 1, 1, 1, 1 | 0 | 6,607 | 16,197 | 3.086,94 | 5.128,93 |
| 7 threads | 1, 1, 1, 1, 1, 1, 0 | 1 | 6,314 | 14,834 | 3.370,68 | 5.743,83 |
| 7 processos | 1, 1, 1, 1, 1, 1, 0 | 1 | 6,884 | 16,921 | 2.954,93 | 4.829,76 |

| Rodada | Primeiro `poll` (s) | `on_assign` (s) | Primeira mensagem (s) | Amostras de lag | Intervalo mediano / máx. (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3 threads | 0,024–0,025 | 6,100–6,101 | 6,161–6,180 | 70 | 0,258 / 0,332 |
| 3 processos | 0,287 | 6,358 | 6,395–6,414 | 71 | 0,259 / 0,266 |
| 6 threads | 0,020–0,022 | 6,090 | 6,120–6,177 | 61 | 0,259 / 0,266 |
| 6 processos | 0,332–0,334 | 6,419–6,420 | 6,449–6,500 | 63 | 0,261 / 0,271 |
| 7 threads | 0,019–0,023 | 6,093 | 6,129–6,181 | 58 | 0,259 / 0,300 |
| 7 processos | 0,447–0,491 | 6,537–6,538 | 6,568–6,632 | 65 | 0,261 / 0,355 |

Os intervalos de startup mostram o mínimo e o máximo entre os workers. A primeira mensagem considera apenas membros atribuídos. A vazão sem startup usa o início da primeira leitura entre os membros até a primeira amostra de lag zero, mantendo o tempo dos commits finais e da amostragem. Quando o último lote parcial fecha por prazo, sua formação pode adicionar cerca de 1 s antes do SQL e do commit. Depois da confirmação final, a próxima amostra de lag pode acrescentar mais atraso à observação.

| Rodada | Amostras | Idade na leitura (inclui espera entre rodadas), média / máx. (s) | Idade até gravar (inclui espera entre rodadas), média / máx. (s) |
| --- | ---: | ---: | ---: |
| 3 threads | 50.000 | 16,734 / 18,832 | 16,799 / 18,904 |
| 3 processos | 50.000 | 41,171 / 43,230 | 41,233 / 43,319 |
| 6 threads | 50.000 | 64,095 / 65,142 | 64,196 / 65,241 |
| 6 processos | 50.000 | 86,846 / 87,596 | 86,946 / 87,704 |
| 7 threads | 50.000 | 108,380 / 109,654 | 108,473 / 109,741 |
| 7 processos | 50.000 | 130,726 / 131,510 | 130,833 / 131,827 |

A idade inclui o tempo de espera até cada rodada, pois os grupos releram mensagens com o mesmo `occurred_at`. Para comparar os modos, use a vazão e os tempos medidos dentro da rodada.

Ao passar de três para seis membros, a vazão desde a primeira mensagem subiu 24,8% nas threads e 20,7% nos processos. Seis membros já ocuparam todas as partições e, com sete, um membro ficou ocioso nos dois modos. A rodada com sete threads foi mais rápida que a de seis, enquanto a de sete processos foi mais lenta. Houve uma execução por combinação. A diferença entre seis e sete mostra a variação entre rodadas com a mesma capacidade de atribuição.

Os processos demoraram mais até a primeira chamada a `poll` nesta execução. O executor é provisionado antes do cronômetro, e os workers são iniciados no envio das tarefas. Nas duas rodadas com três membros, descontar o startup deixou a vazão próxima. Na escala, o compartilhamento do PostgreSQL, os acessos pelas mesmas chaves de agregação e o custo de inicializar os workers podem afetar os tempos. As medições não isolam o efeito do GIL nem medem espera por locks no PostgreSQL.

## Tempo por etapa

O consumer registra p50, p95, máximo e duração acumulada por janela. A tabela compara a faixa de p95 das janelas com amostras. Preparo é medido por evento. Formação, gravar no PostgreSQL e confirmar offsets Kafka são medidos por lote. A formação começa quando a primeira mensagem entra no lote e inclui a espera até o lote encher ou alcançar o prazo. As faixas não são percentis de todos os eventos combinados.

| Cenário | Preparo p95, ms | Formação p95, ms | PostgreSQL p95, ms | Commit Kafka p95, ms |
| --- | ---: | ---: | ---: | ---: |
| `campaign_trailer` | 0,010–0,023 | 1,55–3,14 | 49,05–77,19 | 1,29–1,68 |
| `viral_peak` | 0,013–0,024 | 2,04–3,21 | 48,31–114,03 | 1,41–1,79 |
| 3 threads | 0,023–0,024 | 2,88–4,49 | 67,61–99,64 | 0,82–1,52 |
| 3 processos | 0,025–0,030 | 6,57–1.015,82 | 71,13–100,49 | 1,29–2,21 |
| 6 threads | 0,018–0,023 | 2,54–1.022,08 | 4,54–136,55 | 0,86–2,33 |
| 6 processos | 0,041–0,047 | 9,36–1.019,06 | 4,37–186,80 | 0,63–5,38 |
| 7 threads | 0,021–0,023 | 2,77–3,36 | 114,70–134,29 | 1,31–1,80 |
| 7 processos | 0,017–0,054 | 9,46–1.023,97 | 3,70–333,62 | 1,08–4,06 |


Nos cenários simultâneos, a gravação SQL teve os maiores p95 entre as etapas cronometradas por lote. O código realiza operações de deduplicação por evento e atualizações por chave de agregação na mesma transação. Somando formação, SQL e commit nas janelas emitidas por um único consumer, SQL representou **89,74%** do tempo medido no `campaign_trailer` e **93,06%** no `viral_peak`. A soma exclui espera fora de lotes e não adiciona o preparo, que parcialmente se sobrepõe à formação. Pelo critério definido antes do ensaio, a persistência é a primeira etapa a investigar. Em algumas últimas janelas da escala, lotes parciais aguardaram o prazo de 1 s, elevando o p95 de formação. Percentis das janelas com poucos lotes são sensíveis a essas observações.

## CPU e memória

Picos de uso observados por `docker stats --no-stream` com pausas de 1 s entre consultas, além do tempo da coleta, com marca de tempo no início da consulta. O intervalo foi de cerca de 3 s entre coletas. O recorte vai do início da produção ao lag zero nos cenários simultâneos e do acionamento ao lag zero na escala. Os picos de CPU e memória podem vir de instantes diferentes. A coleta é esparsa e cobre os containers, sem incluir o uso de CPU e memória dos workers no host.

| Rodada | Amostras por container | Kafka (CPU / memória) | PostgreSQL (CPU / memória) | Kafka UI (CPU / memória) |
| --- | ---: | --- | --- | --- |
| `campaign_trailer` | 8 | 46,91% / 1,13 GiB | 14,47% / 35,38 MiB | 12,77% / 505,9 MiB |
| `viral_peak` | 9 | 10,42% / 1,13 GiB | 12,03% / 36,89 MiB | 0,07% / 505,9 MiB |
| 3 threads | 6 | 16,00% / 1,127 GiB | 26,37% / 41,84 MiB | 0,07% / 505,9 MiB |
| 3 processos | 6 | 6,91% / 1,127 GiB | 33,32% / 41,08 MiB | 0,05% / 505,9 MiB |
| 6 threads | 5 | 8,44% / 1,124 GiB | 53,24% / 46,45 MiB | 0,04% / 505,9 MiB |
| 6 processos | 6 | 22,30% / 1,127 GiB | 57,66% / 46,14 MiB | 0,15% / 505,9 MiB |
| 7 threads | 5 | 6,00% / 1,124 GiB | 56,51% / 48,5 MiB | 0,09% / 505,9 MiB |
| 7 processos | 5 | 13,13% / 1,125 GiB | 57,16% / 48,96 MiB | 0,16% / 505,9 MiB |

## Reprodução

Use o Kafka local e um PostgreSQL descartável como no [ensaio de backlog](experimento-backlog.md#reproduzir). O broker precisa permitir criação e remoção dos tópicos e grupos do ensaio. O usuário PostgreSQL precisa poder criar schemas. O runner remove seus tópicos, grupos e schemas ao encerrar.

```bash
porta_capacidade=$(docker port backlog-postgres 5432)
porta_capacidade=${porta_capacidade##*:}

for cenario_capacidade in campaign_trailer viral_peak escala; do
  KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 \
  BACKLOG_POSTGRES_DSN="postgresql://teste:senha_sintetica_teste@127.0.0.1:${porta_capacidade}/teste" \
    .venv/bin/python -B -m scripts.experimento_capacidade "$cenario_capacidade" \
      > "/tmp/capacidade-${cenario_capacidade}.jsonl"
done
```

Em outro terminal, colete os recursos dos containers Kafka, PostgreSQL e Kafka UI, com horário UTC, e filtre pela janela da rodada registrada no JSONL. Os eventos do JSONL incluem a prova de atribuição e estabilidade, timestamps, lag por partição, taxa real de entrega, latências dos consumers e totais conferidos no banco.
