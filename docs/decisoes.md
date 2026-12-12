# Decisões de arquitetura

Registro curto do porquê de cada escolha, no formato que eu usaria num time.

## PySpark "na mão" em vez de pipeline declarativo
Escrevi bronze, prata e ouro como scripts PySpark para entender cada peça: Auto
Loader, checkpoint, `foreachBatch`, `MERGE`. Um pipeline declarativo (Lakeflow) faria
parte disso sozinho; ele é o foco de um segundo projeto de estudo.

## Bronze guarda tudo como texto
A bronze é a cópia fiel da origem. Inferir tipos ali esconderia problemas (um preço
que chega como `"abc"` viraria nulo sem ninguém ver). A tipagem acontece na prata,
onde as regras de qualidade conseguem enxergar o erro.

## Quarentena em vez de descarte
Linha reprovada não some: vai para `ops.quarentena_<entidade>` com a lista de regras
que quebrou. Assim dá para medir a qualidade da origem e conversar com quem gera o dado.

## MERGE com "versão mais nova vence"
Pedidos chegam mais de uma vez conforme mudam de status. O MERGE só atualiza quando
`updated_at` da origem é maior ou igual ao da tabela, então um arquivo atrasado não
desfaz uma atualização mais nova.

## Ouro recalculado inteiro
Com volumes pequenos, recalcular é mais simples e evita inconsistência. Num volume
real eu trocaria por atualização incremental por partição de data.

## Um schema por domínio no ouro
`gold_vendas`, `gold_logistica` e `gold_clientes` separam a responsabilidade de cada
time, que é a ideia central de Data Mesh: dado com dono. O contrato em YAML é o
acordo explícito entre quem produz e quem consome.

## Contratos verificados no próprio job
Se um produto ouro mudar de esquema, perder a chave única ou ficar desatualizado, o
job falha. Prefiro quebrar no pipeline a quebrar no dashboard de alguém.

## Dados sintéticos e determinísticos
O gerador usa sementes fixas: o mesmo lote sai sempre igual. Isso deixa os testes
estáveis e qualquer pessoa reproduz o projeto sem baixar bases de terceiros.
