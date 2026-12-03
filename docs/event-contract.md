# Contrato de evento

Todos os eventos são sintéticos e serializados inicialmente como JSON.

```json
{
  "event_id": "uuid",
  "event_type": "game_page_view",
  "occurred_at": "2026-09-28T12:00:00Z",
  "user_id": "user_123",
  "session_id": "session_456",
  "campaign_id": "trailer_wave_01",
  "page": "game-detail",
  "edition": "standard",
  "source": "synthetic-generator"
}
```

## Tipos permitidos

- `game_page_view`
- `trailer_play`
- `wishlist_added`
- `edition_compared`
- `preorder_checkout_started`
- `preorder_completed`

## Regras

- A chave Kafka é `session_id`.
- A escolha preserva ordem somente dentro da mesma sessão. Eventos de sessões distintas de um mesmo usuário podem ser processados em partitions diferentes e não têm ordenação relativa garantida.
- `event_id` é único; o grupo `campaign-metrics` usa esse identificador para deduplicação.
- `occurred_at` usa UTC no formato ISO 8601.
- Campos de negócio adicionais devem ser opcionais para manter compatibilidade do contrato.


## Página do evento

`page` permanece opcional para aceitar eventos antigos. Os novos eventos do gerador usam o mapeamento abaixo, centralizado em `src/common/eventos.py`:

| `event_type` | `page` |
| --- | --- |
| `game_page_view` | `game-detail` |
| `trailer_play` | `game-detail` |
| `wishlist_added` | `game-detail` |
| `edition_compared` | `editions` |
| `preorder_checkout_started` | `checkout` |
| `preorder_completed` | `checkout` |

A associação indica onde a ação sintética ocorreu; não cria uma sequência causal de navegação. O gerador ainda pode produzir uma conclusão de compra sem um checkout anterior na mesma sessão.

O consumer `campaign-metrics` agrupa eventos antigos sem `page` como `pagina_nao_informada`. A ausência do campo não permite inferir a página a partir do tipo. Se informado, `page` deve ser um texto não vazio; `null` não é equivalente a um campo ausente.

## Identidade e atividade da sessao

Cada `session_id` deve pertencer a um unico `user_id`. O consumer `active-users` rejeita uma associacao conflitante, desfaz o lote e nao confirma seus offsets. O gerador atual mantem uma associacao fixa entre sessao e usuario; eventos sintéticos de teste tambem podem representar varias sessoes do mesmo usuario.

O estado de atividade usa o maior `occurred_at` recebido por sessao, sem arredondamento para minutos. Repetir ou receber um evento mais antigo nao recua esse horario. O group de atividade nao usa a tabela de identificadores de `campaign-metrics`: atualizar o maximo ja e idempotente para esse efeito.
