# Validação de active-users

## Objetivo e estado

Validacao funcional local em 01/12/2026, com eventos inteiramente sinteticos. Confere atualizacao idempotente das sessoes e offsets independentes dos dois groups. Confere também a consulta que conta sessões e usuários distintos dentro da janela de atividade.

## Condicoes e resultados observados

| Item | Condicao ou resultado |
| --- | --- |
| Servicos | Kafka 4.3.1 existente e PostgreSQL 17.11 temporario |
| Topico | game-clickstream-events, seis partitions |
| Carga | Seis eventos sinteticos conhecidos, sem perfil continuo ou taxa alvo |
| Distribuicao do teste | Um evento explicitamente enviado a cada partition, com session_id como chave |
| Identidades | Seis sessoes, tres usuarios distintos |
| Groups | Dois groups exclusivos de teste, usando as funcoes de active-users e campaign-metrics |
| Consumers | Um por vez; os groups foram executados sequencialmente |
| Banco | Container descartavel em loopback, sem volumes existentes; schemas exclusivos por caso |
| Posicao inicial | Finais das seis partitions antes da publicacao; groups da aplicacao preservados |
| Entrega | Seis callbacks sem erro e nenhuma mensagem pendente no producer |
| Falha injetada | Commit Kafka de active-users falha depois da transacao SQL |
| Resultado da falha | Seis sessoes e tres usuarios persistidos; offsets desse group inalterados |
| Independencia | campaign-metrics conta os mesmos seis eventos e avanca sem alterar offsets do group de atividade |
| Retomada | Releitura mantem as seis sessoes e tres usuarios; offsets avancam uma posicao por partition |
| Suite local | 125 testes passaram em 19,93 s, incluindo testes existentes, PostgreSQL real e dois testes Kafka/PostgreSQL |
| Qualidade | Ruff lint passou; 27 arquivos Python com formatacao conferida; git diff --check sem erros |
| Throughput e taxas efetivas | Nao medidos |
| Lag ao longo do tempo | Nao amostrado; somente offsets iniciais e finais comparados |
| Latencia e recuperacao | Nao medidas separadamente; a duracao da suite nao representa tempo de recuperacao |
| CPU e memoria | Nao coletadas |

Os testes de persistencia tambem verificaram eventos repetidos e atrasados, renovacao da atividade, duas sessoes do mesmo usuario, conflito entre usuarios e rollback do lote inteiro. As verificacoes de consumo com clientes simulados cobrem falhas, fechamento, lotes por prazo e tamanho e ausencia de commit antes da persistencia.

O teste da consulta retornou duas sessões e um usuário com a janela padrão, três sessões e dois usuários ao ampliar a janela para seis minutos, e zero após expirar todas as sessões. O teste cobre os dois limites inclusivos e a exclusão de horários futuros. O comando com `--janela-minutos 6` também foi executado contra o banco temporário e retornou duas sessões e um usuário.

## Reprodução

Use um PostgreSQL reservado para testes e um Kafka com o topico de seis partitions existente. Configure diretamente no terminal `TEST_POSTGRES_DSN` e `TEST_KAFKA_BOOTSTRAP_SERVERS`, sem carregar `.env`. A conexao de banco precisa permitir criar e remover schemas de teste.

Na raiz do projeto, execute:

```bash
.venv/bin/python -m pytest tests/integration/test_persistencia_active_users.py tests/integration/test_consulta_atividade.py -v
.venv/bin/python -m pytest tests/integration/test_active_users_kafka.py -v -s
```

O teste Kafka cria seus proprios groups, inicializa seus offsets e publica eventos. Nao redefina offsets dos groups da aplicacao. Evite publicacoes concorrentes durante essa rodada: o teste espera exatamente seus seis eventos. Ao final, remove os groups e o schema; as mensagens permanecem no topico ate a retencao normal.

## Limites

Nao houve queda real do broker nem encerramento abrupto do processo; a falha foi injetada na chamada do cliente. Os groups exclusivos exercitam as funcoes reais dos consumidores, mas nao sao os groups operacionais da aplicacao. A atribuicao explicita de partitions nao valida o particionador padrao. A execucao sequencial comprova offsets independentes, nao capacidade concorrente.

Sem as variaveis de teste, os casos de integracao sao explicitamente pulados. Os resultados locais nao comprovam CI remoto.
