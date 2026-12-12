# Como rodar no Databricks Free Edition

O Free Edition é uma conta gratuita do Databricks com computação serverless. Não
precisa de cartão nem de conta na AWS.

## 1. Criar a conta

1. Acesse a página do Databricks Free Edition e crie a conta com seu e-mail.
2. Ao entrar, você cai num workspace que já tem um catálogo chamado `workspace`.
   É nele que este projeto cria os schemas.

## 2. Instalar as ferramentas no seu computador

```bash
# CLI do Databricks (macOS/Linux com Homebrew; no Windows use winget ou o instalador)
brew tap databricks/tap && brew install databricks

# uv, usado para empacotar o código em wheel
curl -LsSf https://astral.sh/uv/install.sh | sh
```

## 3. Conectar a CLI ao workspace

```bash
databricks auth login --host https://<seu-workspace>.cloud.databricks.com
```

O endereço do workspace aparece na barra do navegador quando você está logada.

## 4. Subir e rodar

```bash
git clone https://github.com/thimnahindira/databricks-lakehouse-data-products
cd databricks-lakehouse-data-products

databricks bundle validate          # confere a configuração
databricks bundle deploy -t dev     # envia código e cria o job
databricks bundle run lakehouse_pipeline -t dev
```

Rode o `bundle run` duas ou três vezes: cada execução gera um lote novo, e a partir
do segundo lote chegam atualizações de status de pedidos, que exercitam o MERGE.

## 5. Conferir o resultado

- **Catalog** no menu lateral: schemas `bronze_dev`, `silver_dev`, `gold_*_dev` e `ops_dev`.
- **Jobs & Pipelines**: o job `[dev ...] lakehouse-data-products-dev` com as 6 tarefas.
- **SQL Editor**: rode as consultas de [`sql/dashboard.sql`](../sql/dashboard.sql) e monte
  um dashboard com elas.

## Limites do Free Edition que afetam o projeto

- Computação só serverless e com limite de uso. O volume de dados aqui é pequeno de
  propósito para caber nele.
- Se algo falhar por limite de uso, espere e rode de novo; os checkpoints garantem
  que nada é processado em dobro.

## Começar do zero

```bash
databricks bundle destroy -t dev
```

Depois apague os schemas `*_dev` no Catalog (o destroy remove o job, não os dados).
