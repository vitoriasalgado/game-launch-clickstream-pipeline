# Marco 9 — Escala de consumers e limite de partições

Em 3 de dezembro de 2026, comparamos **3, 6 e 7 consumers no mesmo grupo por rodada**, em um tópico Kafka com seis partições. Todas as rodadas recuperaram os mesmos 5.000 eventos e terminaram com lag zero. Com sete consumers, um membro ficou sem partição.

## Configuração

O ensaio reaproveita o producer, o consumer de métricas de campanha e a coleta de lag do [Marco 8](experimento-backlog.md). O producer publicou uma única vez com o perfil sintético `normal`, de 500 eventos/s por 10 s e 100 sessões. Confirmou **5.000 entregas a 499,95 eventos/s**, sem falhas nem mensagens pendentes.

Os três grupos de teste começaram dos mesmos offsets, definidos antes da publicação. O backlog inicial de cada grupo, nas partições 0 a 5, foi **1.082, 789, 451, 748, 969 e 961**. As rodadas ocorreram em sequência, com um schema PostgreSQL vazio para cada grupo, sem produção durante a drenagem. Cada consumer usou lotes de 100 mensagens ou 1 s.

A execução usou Kafka 4.3.1, Kafka UI e PostgreSQL 17.11 em containers locais. Os consumers rodaram em threads no host, cada um com seu próprio cliente Kafka e conexão ao banco. A tabela de resultados considera a segunda execução, que aguardou o resumo de latência depois da recuperação.

## Recuperação e atribuição

| Consumers | Partições por membro | Ociosos | Primeira queda de lag | Primeiro lag zero | Throughput médio |
| ---: | --- | ---: | ---: | ---: | ---: |
| 3 | 2, 2, 2 | 0 | 6,277 s | 8,350 s | 598,82 msg/s |
| 6 | 1, 1, 1, 1, 1, 1 | 0 | 6,291 s | 8,099 s | 617,40 msg/s |
| 7 | 1, 1, 1, 1, 1, 1, 0 | 1 | 6,265 s | 8,349 s | 598,84 msg/s |

Cada rodada começou com lag 5.000 e terminou com **5.000 identificadores contados no PostgreSQL** e lag zero nas seis partições. O tempo vai do acionamento dos consumers até a primeira amostra de lag zero, incluindo conexão, entrada no grupo e espera pela próxima leitura. A taxa divide 5.000 por esse tempo. O script amostrou o lag a cada 0,25 s mais o tempo da consulta e confirmou a atribuição pelo Kafka com o grupo estável.

## Latência e recursos

| Consumers | Amostras | Idade na leitura, média / máx. | Até gravar, média / máx. |
| ---: | ---: | ---: | ---: |
| 3 | 5.000 | 11,814 / 16,912 s | 11,914 / 16,992 s |
| 6 | 5.000 | 27,242 / 31,860 s | 27,392 / 31,973 s |
| 7 | 5.000 | 42,624 / 47,177 s | 42,792 / 47,280 s |

As médias combinam os resumos por consumer, ponderadas pela quantidade de amostras. As rodadas releram os mesmos eventos em horários diferentes. A idade maior nas rodadas posteriores inclui a espera entre rodadas, por isso esses números não servem para comparar desempenho de latência entre grupos.

| Consumers | Amostras por container | Kafka, pico CPU / memória | PostgreSQL, pico CPU / memória | Kafka UI, pico CPU / memória |
| ---: | ---: | --- | --- | --- |
| 3 | 4 | 10,39% / 1,116 GiB | 12,71% / 75,42 MiB | 2,20% / 505,8 MiB |
| 6 | 4 | 6,03% / 1,116 GiB | 29,53% / 80,04 MiB | 0,50% / 506,1 MiB |
| 7 | 5 | 10,70% / 1,116 GiB | 9,76% / 84,09 MiB | 4,42% / 505,8 MiB |

Os picos são das amostras de `docker stats`, com horário em segundos, durante a janela de recuperação. Os picos de CPU e memória podem vir de instantes diferentes. A coleta não inclui os processos Python do host e é insuficiente para isolar um gargalo.

## O que o ensaio mostrou

Atribuir seis partições a seis membros deixou sem trabalho o sétimo. Subir de três para seis membros reduziu o tempo em cerca de 0,25 s na execução completa, perto do intervalo de amostragem. Na rodada piloto, os tempos com 3, 6 e 7 foram, respectivamente, 8,315 s, 8,344 s e 8,101 s. Essa variação não sustenta uma ordem estável de desempenho.

A primeira queda visível do lag ocorreu por volta de 6,3 s em todos os cenários. Esse atraso inicial ocupou a maior parte da janela medida. O ensaio não separou conexão e rebalanceamento nem mediu qual recurso limita o consumo. A distribuição desigual de mensagens entre partições, os commits em lote e o PostgreSQL compartilhado também podem afetar a recuperação. A conclusão direta é o limite de atribuição, com seis consumers recebendo partições e o sétimo ocioso.

## Reproduzir

Use o Kafka local com o tópico de seis partições e um PostgreSQL descartável. O [roteiro do Marco 8](experimento-backlog.md#reproduzir) mostra como iniciar o container. Neste ensaio, o script aplica o esquema em uma área nova por rodada. O usuário do banco de teste precisa poder criar schemas. Evite publicações concorrentes no tópico enquanto mede.

```bash
porta_escala=$(docker port backlog-postgres 5432)
porta_escala=${porta_escala##*:}

KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
BACKLOG_POSTGRES_DSN="postgresql://teste:senha_sintetica_teste@127.0.0.1:${porta_escala}/teste" \
  .venv/bin/python -B -m scripts.experimento_escala > /tmp/ensaio-escala.jsonl
```

Colete CPU e memória com `docker stats` em outro terminal. O JSONL registra lag por partição, throughput, atribuição, latências e a verificação no banco. O script remove seus grupos e schemas ao terminar. Os eventos publicados permanecem no tópico até a retenção normal.
