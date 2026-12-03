# Marco 8 — Formação e recuperação de backlog

Em 3 de dezembro de 2026, a partir de 17:59:24 UTC, o producer entregou **5.000 eventos sintéticos** enquanto o grupo de teste estava sem consumer. Depois que a produção terminou, um consumer de métricas processou o backlog. A primeira amostra com lag zero nas seis partições veio **5,608 s** após o início da recuperação.

| Condição | Valor |
| --- | --- |
| Perfil | `normal`, alvo de 500 eventos/s por 10 s, 100 sessões sintéticas |
| Tópico | `game-clickstream-events`, seis partições |
| Consumer do ensaio | 0 na formação, 1 na recuperação, lote de 100 mensagens ou 1 s |
| Estado inicial | Grupo temporário com offsets confirmados no fim de cada partição |
| Serviços | Kafka 4.3.1 e Kafka UI em containers locais, PostgreSQL 17.11 descartável |
| Taxa efetiva do producer | 499,99 eventos/s confirmados, sem falhas ou pendências |
| Taxa média de recuperação | 891,59 mensagens/s, incluindo entrada do consumer no grupo |
| Verificação final | 5.000 eventos contabilizados no PostgreSQL |

## Lag por fase

Durante a formação, o grupo permaneceu parado. O relógio da tabela começou antes da primeira leitura de offsets.

| Tempo (s) | Lag total | Partições 0 a 5 |
| ---: | ---: | --- |
| 0,457 | 0 | 0, 0, 0, 0, 0, 0 |
| 1,469 | 501 | 104, 80, 48, 72, 101, 96 |
| 5,505 | 2.522 | 516, 399, 227, 364, 509, 507 |
| 10,551 | 5.000 | 1.052, 807, 441, 723, 991, 986 |

A recuperação começou após a confirmação de entrega do producer. O relógio abaixo mede desde o acionamento do consumer.

| Tempo (s) | Lag total | Partições 0 a 5 |
| ---: | ---: | --- |
| 0,005 | 5.000 | 1.052, 807, 441, 723, 991, 986 |
| 3,062 | 5.000 | 1.052, 807, 441, 723, 991, 986 |
| 3,570 | 4.100 | 152, 807, 441, 723, 991, 986 |
| 4,076 | 3.000 | 0, 0, 300, 723, 991, 986 |
| 4,586 | 1.900 | 0, 0, 0, 0, 914, 986 |
| 5,098 | 800 | 0, 0, 0, 0, 0, 800 |
| 5,608 | 0 | 0, 0, 0, 0, 0, 0 |

O lag por partição é o offset final menos o confirmado. A recuperação terminou entre as amostras de 5,098 s e 5,608 s. As consultas das partições são feitas em sequência, enquanto o consumer pode avançar.

## Latência e recursos

O resumo JSON do consumer cobriu 4.200 mensagens confirmadas em 5,027 s (835,49 mensagens/s). Nesse intervalo, a idade média dos eventos na leitura foi **9,334 s** (máximo de 15,028 s), e a latência média até a gravação foi **9,377 s** (máximo de 15,073 s). Os 800 eventos restantes caíram no intervalo parcial e integram a taxa calculada pelos offsets e a conferência no banco.

O `docker stats` coletou 33 amostras por container ao longo da execução, incluindo a preparação e o encerramento. Os máximos de CPU e memória podem corresponder a instantes diferentes.

| Container | CPU máxima | Memória máxima |
| --- | ---: | ---: |
| Kafka | 84,10% | 1,13 GiB |
| Kafka UI | 4,20% | 505,8 MiB |
| PostgreSQL de teste | 11,47% | 69,6 MiB |

## Reproduzir

Deixe Kafka e o tópico com seis partições disponíveis. Reserve o tópico para este ensaio durante a janela de medição para que outros producers não misturem eventos com a carga. O script usa um grupo temporário e remove esse grupo ao terminar. Os grupos operacionais mantêm seus offsets, e os eventos publicados ficam disponíveis até a retenção normal.

Na raiz do repositório, prepare um banco descartável vazio com o esquema do projeto. As credenciais abaixo servem somente para esse container local.

```bash
docker run --detach --rm --name backlog-postgres \
  --publish 127.0.0.1::5432 \
  --env POSTGRES_USER=teste --env POSTGRES_PASSWORD=senha_sintetica_teste \
  --env POSTGRES_DB=teste \
  --mount type=tmpfs,destination=/var/lib/postgresql/data postgres:17.11

docker exec backlog-postgres pg_isready -h 127.0.0.1 -U teste -d teste
docker exec -i backlog-postgres psql -U teste -d teste -v ON_ERROR_STOP=1 \
  -f - < sql/init/001_schema.sql
```

Quando `pg_isready` indicar que aceita conexões, aplique o esquema. Em outro terminal, rode `docker stats` e acompanhe o broker, o Kafka UI e `backlog-postgres`. A porta do banco é atribuída pelo Docker. O comando abaixo usa essa porta para conectar apenas ao banco do ensaio.

```bash
porta_backlog=$(docker port backlog-postgres 5432)
porta_backlog=${porta_backlog##*:}

KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
BACKLOG_POSTGRES_DSN="postgresql://teste:senha_sintetica_teste@127.0.0.1:${porta_backlog}/teste" \
  .venv/bin/python -B -m scripts.experimento_backlog > /tmp/ensaio-backlog.jsonl
```

O arquivo JSONL registra a configuração, o lag por fase, o resumo de latência, a taxa de drenagem e a conferência final no banco. Se quiser observar o grupo enquanto roda, use o nome `backlog-…` da linha de configuração no Kafka UI. Ao terminar a coleta, pare apenas o banco descartável com `docker stop backlog-postgres`.

## Conclusão

Com consumo zero, o Kafka acumulou todos os eventos entregues. O retorno do consumer reduziu o lag a zero e o resultado no banco coincidiu com a quantidade publicada. O ensaio mede a recuperação depois de o producer parar. A taxa inclui o tempo de entrada no grupo e a espera pela primeira amostra de lag zero. A capacidade máxima com produção e consumo simultâneos fica fora deste cenário.
