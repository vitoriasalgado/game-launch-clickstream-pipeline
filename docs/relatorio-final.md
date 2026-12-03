# Relatório final do MVP

O projeto usa eventos de clickstream sintéticos para estudar, em um MacBook, como um pipeline com Kafka e PostgreSQL acumula e recupera backlog. O cenário principal produziu 5.000 eventos em dez segundos. Quando um consumer foi iniciado, o lag zerou em 5,608 s no ensaio original e em 5,614 s na reprodução. Na comparação de escala, seis partições ocuparam até seis consumers do mesmo grupo.

## 1. O que acontece quando a produção supera o consumo?

O grupo acumula mensagens pendentes no Kafka. No ensaio de backlog, o producer confirmou **499,99 eventos/s**, enquanto o grupo de teste estava sem consumer. O lag total subiu de 0 para 501 na primeira leitura após iniciar a carga, depois para 2.522 e, ao fim, para 5.000. O backlog ficou disponível para processamento após a entrada do consumer. [Ensaio de backlog](experiments/experimento-backlog.md#lag-por-fase)

## 2. Como o lag e a latência evoluem durante uma rajada?

Na fase de produção do ensaio, o lag cresceu nas seis partições. A latência só pôde ser observada após o início do consumer. Na primeira janela com 4.200 mensagens confirmadas, os eventos tinham, em média, **9,334 s de idade na leitura** e **9,377 s até a gravação no PostgreSQL**. Os 800 eventos restantes integram a conferência por offsets e no banco. [Latência no ensaio de backlog](experiments/experimento-backlog.md#latência-e-recursos)

Em uma carga menor com consumidores rodando, a média de idade na leitura de `campaign-metrics` caiu de **1.179,50 ms** na janela inicial, que incluiu o ingresso do grupo, para **10,11 ms** na janela seguinte. A latência até gravar caiu de **1.535,55 ms** para **599,52 ms**. O lag terminou em zero. Essas duas janelas mostram a transição observada nessa carga de 39,99 eventos/s. Uma série contínua de latência durante uma rajada que sature consumers já ativos ficou fora dos ensaios. [Validação da observabilidade](experiments/validacao-observabilidade.md)

## 3. Quanto tempo levou para recuperar o backlog?

Com a produção encerrada e um consumer, o primeiro lag zero ocorreu em **5,608 s**. O tempo foi contado a partir do acionamento do consumer e inclui a entrada no grupo e a espera pela primeira coleta que encontrou lag zero. A última coleta com mensagens pendentes ocorreu em 5,098 s, com lag de 800. [Tempos e offsets do ensaio](experiments/experimento-backlog.md#lag-por-fase)

Na reprodução do roteiro em 3 de dezembro de 2026, o producer confirmou **5.000 eventos a 499,93 eventos/s**, o lag chegou a zero nas seis partições em **5,614 s** e o PostgreSQL confirmou 5.000 eventos. A taxa média de recuperação foi de 890,64 mensagens/s. O banco temporário foi encerrado ao final. Os dois tempos refletem execuções locais com a produção já encerrada.

## 4. Até que ponto adicionar consumers aumentou o throughput?

| Consumers | Lag inicial | Tempo até lag zero | Taxa média de recuperação |
| ---: | ---: | ---: | ---: |
| 3 | 5.000 | 8,350 s | 598,82 msg/s |
| 6 | 5.000 | 8,099 s | 617,40 msg/s |
| 7 | 5.000 | 8,349 s | 598,84 msg/s |

As três rodadas processaram o mesmo lote em grupos independentes, com tabelas vazias no PostgreSQL. A diferença de cerca de 0,25 s ficou próxima do intervalo de amostragem, e a rodada piloto apresentou outra ordem de desempenho. O ensaio não estabeleceu um ganho consistente de throughput ao aumentar o grupo de três para seis consumers. A taxa média mede a recuperação inteira, incluindo a espera inicial. [Comparação de escala](experiments/experimento-escala.md#recuperação-e-atribuição)

## 5. Como as partições limitaram o paralelismo?

Com três consumers, cada um recebeu duas partições. Com seis, cada um recebeu uma. Com sete, seis receberam uma partição e **um consumer ficou ocioso**. A atribuição observada confirma que seis partições limitam a seis o número de consumers ativos simultaneamente para esse tópico dentro de um grupo. Grupos diferentes têm atribuições e offsets próprios. [Atribuição observada no Kafka](experiments/experimento-escala.md#recuperação-e-atribuição)

## Limites dos resultados

- Os resultados são sintéticos e se restringem ao ambiente local, com Kafka de um broker e PostgreSQL em containers. Os perfis de 5.000 e 20.000 eventos/s são metas de configuração sem validação nestes ensaios.
- A produção e a drenagem foram separadas nos ensaios de backlog e escala. As taxas de recuperação incluem a entrada no grupo e não medem a capacidade máxima sob carga contínua.
- As amostras de CPU e memória cobrem os containers. Os consumers Python rodaram no host. A coleta não isolou um gargalo entre broker, banco, processamento e reconfiguração do grupo.
- A idade na leitura inclui publicação, espera no Kafka e entrega ao consumer. As rodadas de escala releram eventos em horários diferentes, o que impede comparar suas idades como se fossem medições de latência equivalentes.

## Reproduzir

Comece pelo [ensaio de backlog](experiments/experimento-backlog.md#reproduzir). Ele usa o perfil `normal`, um grupo temporário e um banco descartável. Para repetir a comparação entre 3, 6 e 7 consumers, siga o [ensaio de escala](experiments/experimento-escala.md#reproduzir). As páginas registram a configuração, as amostras, os resultados e as limitações de cada execução.
