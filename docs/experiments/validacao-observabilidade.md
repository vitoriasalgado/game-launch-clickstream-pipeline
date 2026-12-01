# Validação da observabilidade essencial

Em 01/12/2026, a partir de 20:26:26 UTC, o mesmo fluxo de eventos sintéticos alimentou dois grupos exclusivos de validação. Cada grupo tinha um consumer e leu o tópico `game-clickstream-events` com seis partições. O PostgreSQL 17.11 temporário recebeu as gravações. Os lotes fecharam com 100 mensagens ou um segundo, conforme os defaults.

O ensaio reutilizou os pesos do perfil `normal`, com taxa alvo de 40 eventos/s durante oito segundos e 12 sessões sintéticas. O producer gerou e entregou 320 eventos, sem falhas nem mensagens pendentes, e registrou taxa efetiva de **39,99 eventos/s**. O PostgreSQL registrou 320 eventos contabilizados e 12 sessões. Depois da produção, os consumers permaneceram em execução até a coleta final, cerca de 12 segundos após o início.

| Grupo | Intervalo | Confirmadas | Mensagens/s | Idade na leitura, média / máx. (ms) | Até gravar, média / máx. (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `campaign-metrics` | 5,01 s | 167 | 33,36 | 1.179,50 / 3.111,55 | 1.535,55 / 3.965,02 |
| `campaign-metrics` | 5,41 s | 153 | 28,27 | 10,11 / 95,23 | 599,52 / 1.127,23 |
| `active-users` | 5,01 s | 167 | 33,36 | 1.178,02 / 3.111,08 | 1.516,02 / 3.546,77 |
| `active-users` | 5,41 s | 153 | 28,28 | 10,19 / 86,21 | 607,06 / 1.118,44 |

As taxas de consumo correspondem aos respectivos intervalos de cada processo. A primeira janela coincide com a entrada dos grupos, e a segunda inclui o fim da produção. Nenhuma amostra foi excluída por horário futuro.

| Grupo de teste | Lag durante a carga, partições 0 a 5 | Lag final, partições 0 a 5 |
| --- | --- | --- |
| Campanhas | 4, 1, 8, 11, 7, 32 | 0, 0, 0, 0, 0, 0 |
| Atividade | 15, 2, 9, 12, 4, 24 | 0, 0, 0, 0, 0, 0 |

As amostras vieram do Kafka, pela diferença entre o fim da partição e o offset confirmado. As leituras por grupo e partição ocorreram em sequência durante a produção e representam instantes ligeiramente diferentes.

Em uma verificação separada pelo Kafka UI, dois grupos temporários foram mantidos com uma mensagem pendente em cada partição. A API que alimenta o painel retornou lag total 6 e lag 1 em cada uma das seis partições para ambos. Os offsets dos grupos operacionais foram preservados.

| Container | CPU | Memória |
| --- | ---: | ---: |
| Kafka | 20,21% | 1,104 GiB |
| Kafka UI | 0,04% | 505,5 MiB |
| PostgreSQL de teste | 1,16% | 70,18 MiB |

O `docker stats --no-stream` forneceu uma amostra durante a carga. Os consumers Python rodaram no host, fora dessa medição.

## Como repetir a observação

1. Siga o README para iniciar os serviços, aplicar o esquema e rodar os dois consumers. Abra os dois grupos no Kafka UI e anote os offsets e o lag por partição.
2. Inicie `docker stats` e rode um perfil sintético do gerador. Registre a taxa de entrega confirmada e os resumos JSON produzidos pelos consumers, junto às amostras de lag, CPU e memória.
3. Deixe os consumers rodando depois que o producer terminar e observe a drenagem até o lag voltar a zero. O ensaio isolado usou os finais das seis partições como offsets iniciais apenas nos grupos de teste, em vez de alterar a posição dos grupos operacionais.

## Como interpretar as latências

A idade na leitura é a diferença entre o horário UTC após `poll()` e `occurred_at`. Ela inclui publicação, espera no Kafka e entrega ao código do consumer. A latência até gravar soma a idade na leitura ao tempo monotônico entre a leitura e o retorno da transação SQL, incluindo a formação do lote. O resumo incorpora as amostras após confirmar os offsets Kafka, embora a segunda medição termine antes dessa confirmação.

O ensaio confirma que as quatro medições podem ser coletadas com os serviços locais. A taxa observada depende da duração da carga, do início dos grupos e dos limites do lote. Capacidade máxima, tempo preciso de recuperação e escala serão avaliados em experimentos próprios.

A suíte local terminou com **129 testes aprovados**, incluindo Kafka e PostgreSQL reais. Lint, formatação e `git diff --check` passaram. Os grupos e o PostgreSQL temporários foram encerrados. Os eventos sintéticos permanecem no tópico até a retenção normal.
