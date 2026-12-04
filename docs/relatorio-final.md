# Relatório final do MVP

O projeto usa eventos de clickstream sintéticos para estudar, em um MacBook, como um pipeline com Kafka e PostgreSQL acumula e recupera backlog. O cenário principal produziu 5.000 eventos em dez segundos. Quando um consumer foi iniciado, o lag zerou em 5,608 s no ensaio original e em 5,614 s na reprodução. Na comparação de escala, seis partições ocuparam até seis consumers do mesmo grupo.

## 1. O que acontece quando a produção supera o consumo?

O grupo acumula mensagens pendentes no Kafka. No ensaio de backlog, o producer confirmou **499,99 eventos/s**, enquanto o grupo de teste estava sem consumer. O lag total subiu de 0 para 501 na primeira leitura após iniciar a carga, depois para 2.522 e, ao fim, para 5.000. O backlog ficou disponível para processamento após a entrada do consumer. [Ensaio de backlog](experiments/experimento-backlog.md#lag-por-fase)

O [ensaio complementar de capacidade](experiments/experimento-capacidade.md) iniciou um consumer e esperou o grupo estabilizar antes de produzir. O perfil `campaign_trailer` entregou perto de 5.000 eventos/s e atingiu pico amostrado de 30.210 mensagens pendentes. Em uma rajada de três segundos, `viral_peak` entregou perto de 20.000 eventos/s e o pico foi de 56.800. Nos dois casos, o lag cresceu com produção e consumo simultâneos.

## 2. Como o lag e a latência evoluem durante uma rajada?

Na fase de produção do ensaio, o lag cresceu nas seis partições. A latência só pôde ser observada após o início do consumer. Na primeira janela com 4.200 mensagens confirmadas, os eventos tinham, em média, **9,334 s de idade na leitura** e **9,377 s até a gravação no PostgreSQL**. Os 800 eventos restantes integram a conferência por offsets e no banco. [Latência no ensaio de backlog](experiments/experimento-backlog.md#latência-e-recursos)

Em uma carga menor com consumidores rodando, a média de idade na leitura de `campaign-metrics` caiu de **1.179,50 ms** na janela inicial, que incluiu o ingresso do grupo, para **10,11 ms** na janela seguinte. A latência até gravar caiu de **1.535,55 ms** para **599,52 ms**. O lag terminou em zero. Essas duas janelas mostram a transição observada nessa carga de 39,99 eventos/s. O ensaio complementar registrou a evolução do lag com o consumer ativo e também mediu os tempos de preparo, formação do lote, SQL e commit. A idade do evento na leitura inclui a espera antes de chegar ao consumer, enquanto os tempos por etapa medem trechos do processamento. [Validação da observabilidade](experiments/validacao-observabilidade.md)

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

Na repetição complementar, as seis configurações releram o mesmo backlog de 50.000 eventos, com 6.000 sessões sintéticas configuradas. De três para seis consumers, a taxa desde a primeira mensagem aumentou **24,8% em threads** e **20,7% em processos** nesse lote. Os processos separados não mostraram um ganho consistente sobre as threads. Com uma rodada por combinação, as diferenças se limitam ao ambiente e à carga observados. O resultado não isola o GIL, o PostgreSQL ou o commit Kafka como gargalo. [Resultados da comparação entre threads e processos](experiments/experimento-capacidade.md)

Em um [ensaio posterior com três repetições](experiments/experimento-contencao.md), a mediana até observar lag zero caiu de **19,662 s para 14,689 s** entre três e seis threads, e de **16,091 s para 14,099 s** entre três e seis processos. O sétimo membro continuou sem partição.

Com seis threads e três rodadas por tamanho de lote, os limites de 100, 500 e 1.000 eventos resultaram em 503, 102 e 53 transações SQL. As medianas do tempo médio de SQL por lote foram 92,1, 443,4 e 886,1 ms, o equivalente a cerca de **0,9 ms por evento** nos três casos. A persistência executa uma instrução de deduplicação por evento, o que ajuda a explicar por que a redução de transações pouco alterou a vazão. As medianas foram **5.430, 5.611 e 5.376 eventos/s**, com faixas sobrepostas. Os resultados não justificam mudar o lote padrão.

Ao passar de três para seis workers, a mediana do tempo médio de SQL por lote aumentou cerca de 18% com threads e 57% com processos. As faixas só se sobrepuseram nos processos. A coleta observou sessões em `Lock` em 1,7% das consultas ao PostgreSQL e não estabeleceu que a disputa por chaves de agregação limitou a escala. Nas rajadas do ensaio de capacidade, os p95 por janela do commit Kafka ficaram abaixo de 2 ms por lote, enquanto os de SQL ficaram entre 48 e 114 ms.

Na série com três repetições, as medianas de vazão favoreceram processos com três consumers (5.303 contra 3.711 eventos/s) e seis (6.758 contra 5.907 eventos/s). Com sete, favoreceram threads (5.914 contra 4.885 eventos/s). As faixas se sobrepuseram nas três comparações, e o ensaio não isolou o efeito do GIL.

## 5. Como as partições limitaram o paralelismo?

Com três consumers, cada um recebeu duas partições. Com seis, cada um recebeu uma. Com sete, seis receberam uma partição e **um consumer ficou ocioso**. A atribuição observada confirma que seis partições limitam a seis o número de consumers ativos simultaneamente para esse tópico dentro de um grupo. O sétimo membro também ficou ocioso na repetição com threads e com processos. Grupos diferentes têm atribuições e offsets próprios. [Atribuição observada no Kafka](experiments/experimento-escala.md#recuperação-e-atribuição)

## Limites dos resultados

- Os resultados são sintéticos e se restringem ao ambiente local, com Kafka de um broker e PostgreSQL em containers. Os perfis de 5.000 e 20.000 eventos/s foram exercitados em rajadas curtas no ensaio complementar. As taxas de entrega observadas nessas janelas não estabelecem a capacidade sustentada do conjunto.
- A produção e a drenagem foram separadas nos ensaios originais de backlog e escala. As taxas de recuperação daqueles ensaios incluem a entrada no grupo. O ensaio complementar mediu rajadas com um consumer já ativo e não determina a capacidade máxima sob carga contínua.
- As amostras de CPU e memória cobrem os containers. Os consumers Python rodaram no host. O tempo de persistência representou entre 89,74% e 93,06% da duração medida das etapas por lote nas duas rajadas simultâneas. A coleta não isolou uso de CPU dos workers, espera por locks ou a capacidade máxima do banco.
- A idade na leitura inclui publicação, espera no Kafka e entrega ao consumer. As rodadas de escala releram eventos em horários diferentes, o que impede comparar suas idades como se fossem medições de latência equivalentes.

## Reproduzir

Comece pelo [ensaio de backlog](experiments/experimento-backlog.md#reproduzir). Ele usa o perfil `normal`, um grupo temporário e um banco descartável. Para repetir a comparação entre 3, 6 e 7 consumers, siga o [ensaio de escala](experiments/experimento-escala.md#reproduzir). Para testar produção e consumo simultâneos ou comparar threads e processos, confira o [ensaio complementar](experiments/experimento-capacidade.md). Use o [ensaio de contenção](experiments/experimento-contencao.md#recursos-e-reprodução) para repetir as três rodadas por condição de escala ou variar o tamanho do lote. As páginas registram a configuração, as amostras, os resultados e as limitações.
