# SQL Advanced Cost Audit — Auditoria de Custos em PostgreSQL

Projeto de portfólio em SQL e análise de dados que demonstra regras de auditoria de compras em PostgreSQL: identificação de valores acima de um teto de referência e detecção de possíveis cobranças duplicadas.

> **Dados de exemplo:** o script inclui uma pequena massa de teste inserida em `bronze.compras`. Os valores e fornecedores são fictícios e servem para demonstrar as consultas.

## Problema

Em processos de compras e suprimentos, pagamentos acima do preço acordado e registros duplicados podem passar despercebidos quando a revisão é manual. Uma camada SQL de auditoria ajuda a sinalizar exceções para análise posterior.

## Solução

O arquivo `projeto_auditoria.sql` implementa:

1. **Schemas Bronze e Gold** para separar dados brutos e objetos analíticos.
2. **Tabela `bronze.compras`** com fornecedor, produto, quantidade, valor unitário, data e centro de custo.
3. **View `gold.v_analise_vazamento_custo`**, que lista compras com valor unitário acima de R$ 500,00 e calcula a diferença por unidade em relação a esse teto.
4. **Procedure `gold.sp_detectar_duplicados()`**, que agrupa registros por fornecedor, produto, data e valor unitário para sinalizar possíveis duplicidades.
5. **Consulta de resumo**, que agrega quantidade × valor unitário dos itens sinalizados por fornecedor e produto.

## Tecnologias e técnicas

- PostgreSQL
- SQL
- Views analíticas
- Stored procedure em PL/pgSQL
- `GROUP BY` e `HAVING` para detecção de duplicidades
- Organização em schemas Bronze e Gold

## Estrutura do repositório

```text
sql-advanced-cost-audit/
├── projeto_auditoria.sql  # schemas, tabela, view, procedure, massa de teste e consulta
└── README.md
```

## Como executar

Pré-requisito: PostgreSQL instalado e um banco de dados disponível para teste.

```bash
git clone https://github.com/Sharkduh/sql-advanced-cost-audit.git
cd sql-advanced-cost-audit
psql -d nome_do_banco -f projeto_auditoria.sql
```

Depois da carga de exemplo, consulte a view e execute a procedure:

```sql
SELECT *
FROM gold.v_analise_vazamento_custo;

CALL gold.sp_detectar_duplicados();
```

> Atenção: o script executa `DROP TABLE IF EXISTS bronze.compras` antes de recriar a tabela. Use um banco de testes ou ajuste o script antes de aplicá-lo em um ambiente com dados que precisam ser preservados.

## Limites do projeto

- O teto de R$ 500,00 é uma regra fixa de demonstração, não uma tabela real de contratos.
- A procedure sinaliza possíveis duplicidades; ela não exclui registros nem bloqueia pagamentos.
- O projeto não comprova economia financeira ou impacto em uma operação real.

## Aprendizados

- Modelagem simples em camadas Bronze e Gold dentro do PostgreSQL.
- Criação de view para transformar uma regra de negócio em consulta reutilizável.
- Uso de agregações para detectar registros repetidos.
- Encapsulamento de uma verificação recorrente em stored procedure.

## Autor

Eduardo dos Santos Miranda — [LinkedIn](https://www.linkedin.com/in/eduardodossantosmiranda/) · [GitHub](https://github.com/Sharkduh)
