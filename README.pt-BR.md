[English](README.md) | **Português (BR)**

# Weather Airflow Pipeline

Pipeline de dados meteorológicos desenvolvido com **Python, Apache
Airflow, PostgreSQL e Docker**.

O projeto consulta dados meteorológicos da API Open-Meteo, valida os
dados recebidos e os armazena em PostgreSQL através de uma DAG
orquestrada pelo Apache Airflow.

## Arquitetura

``` text
Open-Meteo API
      |
      v
Apache Airflow
      |
      v
   Extract
      |
      v
  Validate
      |
      v
    Load
      |
      v
 PostgreSQL
```
### Diagrama da arquitetura

![Arquitetura do Weather Airflow Pipeline](docs/architecture.png)

## Tecnologias utilizadas

-   Python
-   Apache Airflow 3
-   PostgreSQL
-   Docker
-   Docker Compose
-   Open-Meteo API
-   Requests
-   Psycopg2

## Estrutura do projeto

``` text
weather-airflow-pipeline/
├── dags/
│   └── weather_pipeline.py
├── src/
│   ├── extract.py
│   ├── validate.py
│   └── load.py
├── sql/
│   └── create_tables.sql
├── docker-compose.yml
├── requirements.txt
├── .env.example
└── README.md
```

## Funcionamento do pipeline

A DAG `weather_pipeline` possui três etapas principais:

``` text
extract -> validate -> load
```

### 1. Extract

Consulta a API Open-Meteo e coleta cidade, temperatura, umidade,
velocidade do vento e data/hora da coleta.

### 2. Validate

Antes da carga, o pipeline valida os dados:

-   campos obrigatórios não podem ser nulos;
-   temperatura deve estar em uma faixa plausível;
-   umidade deve estar entre 0 e 100;
-   velocidade do vento não pode ser negativa.

Caso alguma regra seja violada, uma exceção é lançada e a carga não é
executada.

### 3. Load

Os dados validados são inseridos na tabela `weather_data` do PostgreSQL
usando `psycopg2`.

A tabela possui unicidade em `city + collected_at`, e o INSERT utiliza:

``` sql
ON CONFLICT (city, collected_at) DO NOTHING
```

## Banco de dados

``` sql
CREATE TABLE IF NOT EXISTS weather_data (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    temperature NUMERIC,
    humidity NUMERIC,
    wind_speed NUMERIC,
    collected_at TIMESTAMPTZ NOT NULL,
    UNIQUE(city, collected_at)
);
```

  Campo            Descrição
  ---------------- -----------------------
  `id`             Identificador único
  `city`           Cidade
  `temperature`    Temperatura
  `humidity`       Umidade relativa
  `wind_speed`     Velocidade do vento
  `collected_at`   Data e hora da coleta

## Orquestração com Apache Airflow

A DAG executa:

``` text
extract
   |
   v
validate
   |
   v
load
```

Configuração principal:

-   `schedule="@daily"`
-   `catchup=False`
-   2 retries
-   1 minuto entre retries

``` python
default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}
```
### DAG em execução

A DAG é composta pelas tasks `extract`, `validate` e `load`, executadas de forma sequencial pelo Apache Airflow.

![DAG weather_pipeline no Apache Airflow](docs/airflow-dag.png)

## Tratamento de falhas

Foi realizado um teste controlado alterando temporariamente a URL da API
para um endereço inválido.

O Airflow realizou as tentativas configuradas e, após a falha da
extração, as etapas dependentes não foram executadas:

``` text
extract
   |
   |-- falha
   |-- retry
   |-- retry
   `-- FAILED

validate -> não executa
load     -> não executa
```

Após restaurar a URL correta, o pipeline voltou a executar normalmente.

## Como executar o projeto

### 1. Clone o repositório

``` bash
git clone https://github.com/leomtsantos/weather-airflow-pipeline.git
cd weather-airflow-pipeline
```

### 2. Crie e ative o ambiente virtual

``` powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 3. Instale as dependências

``` powershell
pip install -r requirements.txt
```

### 4. Valide e suba o Docker Compose

``` powershell
docker compose config
docker compose up -d
docker ps
```

### 5. Acesse o Airflow

Abra `http://localhost:8080`.

DAG: `weather_pipeline`

## Consultando os dados

``` powershell
docker exec -it weather_postgres psql -U postgres -d weather
```

``` sql
SELECT *
FROM weather_data
ORDER BY collected_at DESC;
```

``` sql
SELECT COUNT(*)
FROM weather_data;
```

Para sair do PostgreSQL:

``` text
\q
```

## Consulta analítica

``` sql
SELECT
    city,
    DATE(collected_at) AS date,
    AVG(temperature) AS avg_temperature,
    AVG(humidity) AS avg_humidity
FROM weather_data
GROUP BY city, DATE(collected_at)
ORDER BY date DESC;
```

A consulta calcula a temperatura e a umidade médias por cidade e por
dia.

### Dados carregados no PostgreSQL

Após a execução da DAG, os registros coletados pela API e validados pelo pipeline ficam disponíveis na tabela `weather_data`.

![Dados meteorológicos armazenados no PostgreSQL](docs/postgres-result.png)

## Persistência dos dados

Os bancos utilizam volumes Docker, permitindo que os dados permaneçam
armazenados quando os containers são interrompidos ou recriados.

``` powershell
docker compose down
docker compose up -d
```

> **Atenção:** `docker compose down -v` remove volumes e pode apagar os
> dados persistidos.

## Troubleshooting

### Execution API - Connection refused

O scheduler inicialmente não conseguia se comunicar com o API Server. A
URL interna foi configurada usando o nome do serviço Docker:

``` yaml
AIRFLOW__CORE__EXECUTION_API_SERVER_URL: http://airflow-api-server:8080/execution/
```

### Execution API - Invalid auth token

Após corrigir a comunicação de rede, a autenticação interna retornava
`Invalid auth token`.

Foi configurado um JWT secret compartilhado entre os componentes
necessários do Airflow. Em produção, secrets devem ser fornecidos por
variáveis de ambiente ou ferramentas de gerenciamento de secrets, e não
armazenados diretamente no repositório.

## Resultado

O pipeline foi validado ponta a ponta:

``` text
Open-Meteo API
      |
      v
   Extract
      |
      v
  Validate
      |
      v
    Load
      |
      v
 PostgreSQL
```

Foram validados:

-   consumo de API externa;
-   validação de qualidade;
-   carga no PostgreSQL;
-   orquestração com Airflow;
-   persistência com Docker volumes;
-   retries automáticos;
-   comportamento em caso de falha da API;
-   bloqueio das tasks downstream após falha;
-   recuperação após correção;
-   consultas SQL;
-   agregação diária de temperatura e umidade.

## Próximos passos

-   suporte a múltiplas cidades;
-   testes automatizados;
-   dashboards;
-   monitoramento e alertas;
-   CI/CD;
-   gerenciamento de secrets;
-   novas métricas meteorológicas;
-   camada adicional de transformação e análise.
