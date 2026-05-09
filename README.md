# Steam Pipeline — Top 50 Jogos em Tempo Real

Pipeline de dados completo que coleta dados dos 50 jogos mais jogados da Steam diariamente, processando preços, avaliações, número de jogadores e descontos até o BigQuery para analytics.

## Arquitetura

![Arquitetura do Pipeline](docs/arquitetura_steam.png)

O pipeline segue o fluxo clássico de engenharia de dados em camadas:

**Ingestão:** Python consome a Steam API (gratuita, sem autenticação) extraindo os top 50 jogos mais jogados, com detalhes completos de preço, Metacritic, gêneros, desenvolvedores e jogadores simultâneos em tempo real.

**Data Lake local:** Dados brutos armazenados no MinIO antes de qualquer transformação — garantindo reprocessamento sem precisar chamar a API novamente.

**Transformação:** Apache Spark processa os dados calculando custo-benefício por jogo, identificando promoções ativas e criando rankings por categoria.

**Staging:** Dados carregados no PostgreSQL para validação via SQL antes de ir para a nuvem.

**Data Lake na nuvem:** Arquivos enviados para o Google Cloud Storage.

**Data Warehouse:** Dados disponíveis no BigQuery para queries SQL e analytics.

**Orquestração:** Apache Airflow agenda e monitora todo o pipeline diariamente ao meio-dia.

**Infraestrutura como código:** Toda infraestrutura no GCP provisionada via Terraform.

**Ambiente containerizado:** Airflow, Spark, MinIO e PostgreSQL rodam em Docker Compose.

## Tecnologias

| Tecnologia | Função |
|---|---|
| Python | Extração via Steam API |
| Apache Airflow | Orquestração do pipeline |
| Apache Spark (PySpark) | Transformação e analytics |
| MinIO | Data Lake local |
| PostgreSQL | Staging e validação |
| Google Cloud Storage | Data Lake na nuvem |
| BigQuery | Data Warehouse analytics |
| Terraform | Infraestrutura como código |
| Docker + Compose | Ambiente containerizado |

## Decisões técnicas

**Por que a Steam API?** Completamente gratuita, sem autenticação, retorna dados ricos — preço em BRL, jogadores simultâneos, Metacritic, gêneros, desenvolvedores. Atualizada em tempo real.

**Por que top 50 e não uma lista fixa?** O pipeline captura automaticamente os jogos mais relevantes do momento. Quando o GTA 6 lançar, ele vai aparecer automaticamente no ranking sem nenhuma alteração no código.

**Por que calcular custo-benefício?** Preço dividido por número de jogadores simultâneos é uma métrica real que gamers usam — mostra se um jogo tem uma comunidade ativa em relação ao que você paga.

**Por que Spark?** A estrutura escala para processar histórico de anos de dados sem alterar uma linha de código.

## Resultado analítico

Queries disponíveis no BigQuery:

```sql
-- Top 10 jogos mais jogados agora
SELECT name, current_players, price_brl, is_free
FROM `steam-pipeline-495803.analytics.steam_games`
ORDER BY current_players DESC
LIMIT 10;

-- Jogos em promoção ordenados por desconto
SELECT name, price_brl, discount_percent, current_players
FROM `steam-pipeline-495803.analytics.steam_games`
WHERE has_discount = true
ORDER BY discount_percent DESC;

-- Melhor custo-beneficio entre jogos pagos
SELECT name, price_brl, current_players, cost_per_1k_players
FROM `steam-pipeline-495803.analytics.steam_games`
WHERE is_free = false AND cost_per_1k_players IS NOT NULL
ORDER BY current_players DESC
LIMIT 10;

-- Jogos gratuitos vs pagos
SELECT is_free, COUNT(*) as total, AVG(current_players) as media_jogadores
FROM `steam-pipeline-495803.analytics.steam_games`
GROUP BY is_free;
```

## Insights do dia

- **CS2** lidera com 651k jogadores simultâneos — gratuito
- **Rust** com 50% de desconto e 105k jogadores ativos
- **R.E.P.O.** melhor custo-benefício: R$20,99 com 78k jogadores
- **Hearts of Iron IV** com 70% de desconto

## Como rodar

### 1. Subir o ambiente
```bash
cd docker
docker compose up airflow-init
docker compose up -d
```

### 2. Criar infraestrutura GCP
```bash
cd terraform
terraform init
terraform apply
```

### 3. Rodar o pipeline
Acesse o Airflow em `http://localhost:8084` e ative a DAG `pipeline_steam`.

## Autor

**Lucas Magalhães** — Engenheiro de Dados

[![GitHub](https://img.shields.io/badge/GitHub-lucasmagalhaess-black)](https://github.com/lucasmagalhaess)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-lucasmagalhaes--data-blue)](https://linkedin.com/in/lucasmagalhaes-data)
