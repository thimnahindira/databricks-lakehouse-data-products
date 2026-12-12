# Lakehouse com produtos de dados no Databricks

> **Projeto de estudos.** Construí este repositório para aprender Databricks na
> prática, aplicando o que já faço como engenheira de dados na AWS (infraestrutura
> como código, observabilidade desde o início, Data Mesh e dado como produto) a uma
> plataforma nova. Os dados são sintéticos.

Um pipeline que recebe arquivos brutos de um e-commerce fictício, organiza em camadas
**bronze, prata e ouro** e entrega **produtos de dados por domínio** (Vendas,
Logística e Clientes), cada um com dono, documentação e um contrato verificado
automaticamente.

## Arquitetura

```mermaid
flowchart LR
    G[Gerador sintético<br/>Python] -->|JSON por lote| V[(Volume<br/>landing/raw)]
    V -->|Auto Loader| B[Bronze<br/>texto, como chegou]
    B -->|tipagem + regras<br/>de qualidade| S[Prata<br/>MERGE incremental]
    B -.->|reprovados| Q[(ops.quarentena)]
    S --> GV[gold_vendas]
    S --> GL[gold_logistica]
    S --> GC[gold_clientes]
    GV & GL & GC -->|contratos YAML| C{Verificação<br/>de contrato}
    C --> D[Dashboard SQL]
    B & S & GV & GL & GC -.->|métricas| M[(ops.metricas_execucao)]
```

Tudo roda como **um job com 6 tarefas** (`setup → generate → bronze → silver → gold →
contracts`), definido como código num **Databricks Asset Bundle**.

## O que o projeto mostra

| Tema | Onde está |
|---|---|
| Ingestão incremental com Auto Loader e checkpoint | [`src/jobs/02_bronze.py`](src/jobs/02_bronze.py) |
| Qualidade de dados com quarentena (nada some em silêncio) | [`src/lakehouse/quality.py`](src/lakehouse/quality.py) |
| MERGE incremental em Delta, "versão mais nova vence" | [`src/jobs/03_silver.py`](src/jobs/03_silver.py) |
| Produtos de dados por domínio (Data Mesh) | [`src/lakehouse/transforms.py`](src/lakehouse/transforms.py), [`src/jobs/04_gold.py`](src/jobs/04_gold.py) |
| Contratos de dados verificados no pipeline | [`contracts/`](contracts), [`src/jobs/05_contracts.py`](src/jobs/05_contracts.py) |
| Observabilidade: métricas por camada | [`src/lakehouse/ops.py`](src/lakehouse/ops.py) |
| Infraestrutura como código (dev e prod) | [`databricks.yml`](databricks.yml), [`resources/`](resources) |
| Testes com Spark local e CI no GitHub Actions | [`tests/`](tests), [`.github/workflows/ci.yml`](.github/workflows/ci.yml) |
| Self-Service BI | [`sql/dashboard.sql`](sql/dashboard.sql) |

## Os dados

Um gerador em Python ([`src/lakehouse/generator.py`](src/lakehouse/generator.py))
simula um e-commerce brasileiro inspirado no modelo de dados público da Olist:
clientes, vendedores, produtos, pedidos, itens, pagamentos e avaliações.

Para o pipeline ter problemas reais para resolver, o gerador:

- traz **atualizações de status** de pedidos do dia anterior (aprovado → enviado →
  entregue), o que exige MERGE em vez de só acrescentar linhas;
- injeta **~2% de registros com defeito**: cliente nulo, preço negativo, nota fora da
  escala, entrega antes da compra e arquivos duplicados;
- faz entregas para estados mais distantes **atrasarem mais**, e atraso **derrubar a
  nota** da avaliação, para o ouro ter algo interessante a mostrar.

## Produtos de dados

| Domínio | Tabela | Pergunta que responde |
|---|---|---|
| Vendas | `receita_diaria` | Quanto vendemos por dia, estado e categoria? |
| Vendas | `desempenho_vendedores` | Quais vendedores vendem mais e são mais bem avaliados? |
| Logística | `entregas` | Quanto tempo cada pedido levou e se atrasou |
| Logística | `sla_por_uf` | Em quais estados o prazo estoura mais? |
| Clientes | `rfm` | Quem é cliente fiel, novo, em risco ou inativo? |
| Clientes | `satisfacao` | Atraso na entrega derruba a nota? |

Cada tabela tem um contrato em [`contracts/`](contracts) com colunas, tipos, chave,
colunas obrigatórias e prazo de atualização. As descrições do contrato viram
comentários da tabela no catálogo, e o job falha se o contrato for quebrado.

## Como rodar

**Testes locais** (precisa de Python 3.12 e Java 17):

```bash
pip install -e ".[dev]"
pytest -q
```

Os testes rodam o fluxo bronze → prata → ouro em memória com Spark local e conferem
que cada produto ouro respeita o contrato.

**No Databricks:** siga o passo a passo em [`docs/free-edition.md`](docs/free-edition.md).
Em resumo:

```bash
databricks auth login --host https://<seu-workspace>.cloud.databricks.com
databricks bundle deploy -t dev
databricks bundle run lakehouse_pipeline -t dev
```

## Estrutura

```
contracts/           contratos de dados por domínio (YAML)
docs/                passo a passo do Free Edition e decisões de arquitetura
resources/           definição do job (Asset Bundle)
sql/                 consultas do dashboard
src/jobs/            uma tarefa do job por arquivo
src/lakehouse/       código reutilizável: gerador, qualidade, transformações, contratos
tests/               testes com Spark local
databricks.yml       bundle: targets dev e prod
```

## Decisões e próximos passos

As escolhas de arquitetura e os trade-offs estão em [`docs/decisoes.md`](docs/decisoes.md).

Próximos passos de estudo:

- [ ] Trocar o ouro recalculado por atualização incremental por data
- [ ] Alertas quando a taxa de rejeição passar de um limite
- [ ] Reescrever a prata como pipeline declarativo (Lakeflow) e comparar

## Diário de estudo

<!-- Anote aqui o que você aprendeu ao rodar: o que quebrou, o que surpreendeu,
     quanto tempo levou cada execução. Isso vira ótima conversa em entrevista. -->
