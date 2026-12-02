# Modelo semântico: Mercado de Fundos

> **Estado:** especificação e medidas escritas sem acesso ao Power BI. O arquivo `.pbix` **não** está no
> repositório. Para montá-lo, siga este documento e valide as medidas com `bi/reconciliation.sql`.

## Fonte e conexão

- Conector: **Google BigQuery**, dataset `marts`.
- Conta de consumo: a conta de serviço `reporter` do Terraform, que só lê o `marts` (o `raw`, com CPF, é
  inacessível a ela).
- Tabelas importadas: `fct_fundo_dia`, `agg_fundo_mensal`, `agg_mercado_mensal`, `agg_gestora_mensal`,
  `dim_fundos`, `dim_gestoras`, `fundo_mes_historico`, `dq_audit_log`.

## Esquema estrela

```mermaid
erDiagram
    dim_gestoras ||--o{ dim_fundos : "gestor_chave"
    dim_fundos   ||--o{ agg_fundo_mensal : "fundo_cnpj"
    dim_fundos   ||--o{ fct_fundo_dia : "fundo_cnpj"
    dim_fundos   ||--o{ fundo_mes_historico : "fundo_cnpj"
    Mes          ||--o{ agg_fundo_mensal : "Mes = mes"
    Mes          ||--o{ fundo_mes_historico : "Mes = mes"
    Calendario   ||--o{ fct_fundo_dia : "Date = dt_comptc"
```

Relações: todas **um-para-muitos, filtro em uma direção** (da dimensão para o fato). Sem bidirecional.
`agg_mercado_mensal` e `agg_gestora_mensal` são tabelas pré-agregadas: use-as só nas páginas executivas
(rápidas), sem relacioná-las à dimensão de fundo.

## Modo de armazenamento e atualização

| Tabela | Modo | Motivo |
|---|---|---|
| `agg_*`, `dim_*`, `dq_audit_log`, `fundo_mes_historico` | Import | pequenas; consulta instantânea e **zero custo** no BigQuery por interação |
| `fct_fundo_dia` | Import com **atualização incremental** por `dt_comptc` | a maior; só os últimos meses são recarregados |

Atualização incremental: parâmetros `RangeStart` e `RangeEnd` (tipo data/hora) filtrando `dt_comptc`.
Como `fct_fundo_dia` é **particionada por `dt_comptc`**, o filtro é traduzido para o BigQuery e lê só as
partições do período (comprove com `ci/cost_report.py`). Mantenha 12 meses arquivados e atualize os 2
últimos, que é a janela em que a CVM aceita reapresentações.

**DirectQuery** foi evitado de propósito: cada clique em um visual viraria uma consulta cobrada no BigQuery.

## Passos no Power BI Desktop

1. Obter dados > Google BigQuery > projeto > `marts`; marque as 8 tabelas.
2. Crie as tabelas calculadas `Mes` e `Calendario` (primeiras linhas de `measures.dax`); marque `Calendario`
   como tabela de datas.
3. Crie as relações do diagrama acima. Ordene `Mes[Ano-Mês]` por `Mes[Mes]`.
4. Cole as medidas de `measures.dax` (uma tabela `_Medidas` vazia mantém tudo organizado).
5. Formatos: PL e captação em `R$ #,0`; rentabilidade em `0,00%`. Oculte chaves técnicas (`agg_sk`,
   `informe_sk`, `_loaded_at`).
6. **Segurança por linha (RLS):** papel "Gestora" com filtro `dim_gestoras[gestor_chave] = USERPRINCIPALNAME()`
   mapeado em uma tabela de acesso, se o relatório for compartilhado com gestoras.
7. Valide com `bi/reconciliation.sql` (abaixo) antes de publicar.

## Validação (o que fazer antes de confiar nos números)

`bi/reconciliation.sql` calcula direto no BigQuery as mesmas métricas das medidas. Escolha um mês e confira:

| Medida | Consulta de conferência |
|---|---|
| `PL Final` (total, último mês) | `pl_final_total` |
| `Captação Líquida 12M` | `captacao_liquida_12m` |
| `Rentabilidade Ponderada` | `rentabilidade_ponderada` |
| `Participação da Gestora` (top 1) | `participacao_top_gestora` |

Se uma medida não bater com o SQL, o erro está na medida (ou na relação), não no dado.

## Azure Analysis Services

Este é um modelo **tabular** (mesmo motor do Analysis Services). A mesma modelagem (tabelas, relações,
medidas DAX, RLS) pode ser publicada em Azure Analysis Services ou em um modelo semântico do Fabric, com
as medidas editadas no Tabular Editor. **Não operei Azure Analysis Services**; o que este repositório
demonstra é a modelagem e o DAX, que são a parte reaproveitável.
