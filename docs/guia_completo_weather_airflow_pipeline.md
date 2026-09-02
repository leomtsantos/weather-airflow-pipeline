# Guia Completo --- Weather Airflow Pipeline

## 1. Visão geral

Este projeto foi desenvolvido como um projeto de portfólio de
**Engenharia de Dados**. O objetivo foi construir, do início ao fim, um
pipeline capaz de coletar dados meteorológicos de uma API externa,
validar a qualidade dos dados, orquestrar as etapas com Apache Airflow,
armazenar os resultados em PostgreSQL e executar toda a infraestrutura
com Docker.

O fluxo final ficou assim:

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

A DAG criada no Airflow possui três tasks:

``` text
extract -> validate -> load
```

Além do caminho principal, o projeto incluiu retries, testes controlados
de falha, persistência com volumes Docker, consultas SQL,
troubleshooting, segurança de configuração, Git/GitHub e documentação
visual.

------------------------------------------------------------------------

## 2. Tecnologias utilizadas

-   **Python** --- implementação das etapas do pipeline.
-   **Apache Airflow 3** --- orquestração, agendamento, dependências e
    retries.
-   **PostgreSQL 16** --- armazenamento dos dados meteorológicos.
-   **Docker** --- execução isolada dos serviços.
-   **Docker Compose** --- definição e inicialização dos containers.
-   **Open-Meteo API** --- fonte dos dados meteorológicos.
-   **Requests** --- chamadas HTTP em Python.
-   **Psycopg2** --- comunicação entre Python e PostgreSQL.
-   **Git e GitHub** --- versionamento e publicação do projeto.

------------------------------------------------------------------------

## 3. Estrutura final do projeto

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
├── docs/
│   ├── architecture.png
│   ├── airflow-dag.png
│   └── postgres-result.png
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

`dags/` contém a definição da DAG. `src/` contém a lógica de extração,
validação e carga. `sql/` contém a criação da tabela. `docs/` guarda as
imagens usadas na documentação.

Separar a lógica Python da DAG foi uma decisão importante: o Airflow
fica responsável pela **orquestração**, enquanto os módulos em `src/`
ficam responsáveis pelo **processamento dos dados**.

------------------------------------------------------------------------

# Parte I --- Preparação

## 4. Ambiente virtual Python

Na pasta do projeto:

``` powershell
python -m venv .venv
```

Ativação no PowerShell:

``` powershell
.\.venv\Scripts\Activate.ps1
```

O ambiente virtual mantém as dependências do projeto separadas das
bibliotecas instaladas globalmente no computador.

------------------------------------------------------------------------

## 5. Dependências

O `requirements.txt` ficou:

``` text
requests>=2.32,<3
psycopg2-binary>=2.9,<3
```

Instalação:

``` powershell
pip install -r requirements.txt
```

O Apache Airflow não precisou ser instalado no Python local, porque foi
executado dentro do Docker.

------------------------------------------------------------------------

# Parte II --- Extração

## 6. API escolhida

Foi utilizada a **Open-Meteo**, sem necessidade de chave de API.

Endpoint:

``` text
https://api.open-meteo.com/v1/forecast
```

Coordenadas usadas para São Paulo:

``` text
latitude  = -23.5505
longitude = -46.6333
```

Campos solicitados:

``` text
temperature_2m
relative_humidity_2m
wind_speed_10m
```

Timezone:

``` text
UTC
```

------------------------------------------------------------------------

## 7. `src/extract.py`

``` python
import logging
from datetime import datetime, timezone
import requests

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

def extract_weather(
    city: str = "Sao Paulo",
    latitude: float = -23.5505,
    longitude: float = -46.6333,
) -> dict:
    logging.info("Iniciando extracao dos dados meteorologicos para %s", city)

    params = {
        "latitude": latitude,
        "longitude": longitude,
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m",
        "timezone": "UTC",
    }

    response = requests.get(OPEN_METEO_URL, params=params, timeout=10)
    response.raise_for_status()

    payload = response.json()
    current = payload["current"]

    data = {
        "city": city,
        "temperature": current["temperature_2m"],
        "humidity": current["relative_humidity_2m"],
        "wind_speed": current["wind_speed_10m"],
        "collected_at": datetime.now(timezone.utc).isoformat(),
    }

    logging.info("Extracao concluida para %s", city)
    return data

if __name__ == "__main__":
    print(extract_weather())
```

### O que acontece aqui?

`requests.get()` envia uma requisição HTTP GET. O `timeout=10` impede
espera indefinida se a API não responder. `response.raise_for_status()`
gera uma exceção em respostas HTTP de erro.

Depois, apenas os campos necessários são retirados do JSON e
transformados em uma estrutura interna padronizada:

``` python
{
    "city": ...,
    "temperature": ...,
    "humidity": ...,
    "wind_speed": ...,
    "collected_at": ...
}
```

Isso desacopla as etapas seguintes da resposta completa da API.

------------------------------------------------------------------------

## 8. Teste manual da extração

Antes de integrar Airflow e PostgreSQL, a extração foi testada
isoladamente:

``` powershell
python src/extract.py
```

Testar cada componente separadamente facilita muito o debugging: se a
função funciona sozinha e falha dentro do Airflow, sabemos que o
problema provavelmente está na integração ou infraestrutura.

------------------------------------------------------------------------

# Parte III --- Validação

## 9. `src/validate.py`

``` python
def validate_weather(data: dict) -> dict:
    required_fields = [
        "city",
        "temperature",
        "humidity",
        "wind_speed",
        "collected_at",
    ]

    for field in required_fields:
        if data.get(field) is None:
            raise ValueError(f"Campo ausente: {field}")

    if not -100 <= float(data["temperature"]) <= 70:
        raise ValueError("Temperatura fora de uma faixa plausivel")

    if not 0 <= float(data["humidity"]) <= 100:
        raise ValueError("Umidade deve estar entre 0 e 100")

    if float(data["wind_speed"]) < 0:
        raise ValueError("Velocidade do vento nao pode ser negativa")

    return data
```

As regras implementadas foram:

-   todos os campos obrigatórios precisam existir;
-   temperatura entre -100 e 70;
-   umidade entre 0 e 100;
-   velocidade do vento não pode ser negativa.

Se uma regra falha, `ValueError` interrompe o processamento e impede a
carga.

------------------------------------------------------------------------

## 10. Teste de dado inválido

Foi realizado um teste proposital com:

``` text
humidity = 500
```

A função retornou:

``` text
ValueError: Umidade deve estar entre 0 e 100
```

Isso confirmou que a camada de qualidade realmente bloqueia dados
inválidos.

------------------------------------------------------------------------

# Parte IV --- PostgreSQL

## 11. Tabela `weather_data`

Arquivo `sql/create_tables.sql`:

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
  ---------------- ---------------------
  `id`             identificador único
  `city`           cidade
  `temperature`    temperatura
  `humidity`       umidade
  `wind_speed`     velocidade do vento
  `collected_at`   instante da coleta

`TIMESTAMPTZ` foi escolhido porque a aplicação produz timestamps com
timezone em UTC.

------------------------------------------------------------------------

# Parte V --- Carga

## 12. `src/load.py`

``` python
import logging
import os
import psycopg2

def load_weather(data: dict) -> None:
    logging.info(
        "Iniciando carga dos dados meteorologicos para %s",
        data["city"],
    )

    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        database=os.getenv("POSTGRES_DB", "weather"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "postgres"),
    )

    cursor = conn.cursor()

    cursor.execute(
        """
        INSERT INTO weather_data (
            city,
            temperature,
            humidity,
            wind_speed,
            collected_at
        )
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (city, collected_at) DO NOTHING
        """,
        (
            data["city"],
            data["temperature"],
            data["humidity"],
            data["wind_speed"],
            data["collected_at"],
        ),
    )

    conn.commit()
    cursor.close()
    conn.close()

    logging.info("Dados carregados com sucesso para %s", data["city"])
```

`psycopg2.connect()` cria a conexão com PostgreSQL. As configurações são
obtidas com variáveis de ambiente. O `INSERT` usa parâmetros `%s` e,
depois da execução, `conn.commit()` confirma a transação.

------------------------------------------------------------------------

## 13. Duplicidade e idempotência

A tabela possui:

``` sql
UNIQUE(city, collected_at)
```

e a carga usa:

``` sql
ON CONFLICT (city, collected_at) DO NOTHING
```

Isso impede a duplicação quando **cidade e timestamp forem exatamente
iguais**.

Durante os testes observamos uma limitação importante: duas execuções
próximas podem coletar o mesmo valor meteorológico, mas gerar timestamps
com microssegundos diferentes. Portanto, essa regra é apenas uma
proteção inicial, não uma deduplicação completa.

Uma evolução seria usar o timestamp meteorológico da fonte ou definir
uma chave de negócio de acordo com a granularidade desejada.

------------------------------------------------------------------------

# Parte VI --- Airflow

## 14. DAG `weather_pipeline`

Arquivo `dags/weather_pipeline.py`:

``` python
import logging
from datetime import timedelta
import pendulum
from airflow.sdk import dag, task

from src.extract import extract_weather
from src.validate import validate_weather
from src.load import load_weather

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

@dag(
    dag_id="weather_pipeline",
    schedule="@daily",
    start_date=pendulum.datetime(
        2026,
        8,
        28,
        tz="UTC",
    ),
    catchup=False,
    default_args=default_args,
    tags=["weather"],
)
def weather_pipeline():

    @task
    def extract():
        logging.info("Task extract iniciada")
        data = extract_weather()
        logging.info("Task extract finalizada")
        return data

    @task
    def validate(data: dict):
        logging.info("Task validate iniciada")
        validated_data = validate_weather(data)
        logging.info("Task validate finalizada")
        return validated_data

    @task
    def load(data: dict):
        logging.info("Task load iniciada")
        load_weather(data)
        logging.info("Task load finalizada")

    data = extract()
    validated_data = validate(data)
    load(validated_data)

weather_pipeline()
```

------------------------------------------------------------------------

## 15. TaskFlow API e dependências

Os decorators:

``` python
@dag
@task
```

fazem parte da abordagem TaskFlow.

A sequência:

``` python
data = extract()
validated_data = validate(data)
load(validated_data)
```

define tanto o fluxo dos dados quanto a ordem das tasks:

``` text
extract -> validate -> load
```

------------------------------------------------------------------------

## 16. XCom

O resultado de `extract()` é enviado para `validate()`, e o resultado
validado é enviado para `load()`.

O Airflow utiliza **XCom** para transportar esses pequenos valores entre
tasks.

Neste projeto isso é adequado porque o payload é apenas um pequeno
dicionário. Para grandes volumes, normalmente armazenaríamos os dados
fora do XCom e passaríamos apenas uma referência.

------------------------------------------------------------------------

## 17. Schedule e `catchup`

``` python
schedule="@daily"
```

configura a DAG para execução diária.

``` python
catchup=False
```

evita que o Airflow tente executar automaticamente todos os intervalos
passados desde o `start_date`.

------------------------------------------------------------------------

## 18. Retries

``` python
default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}
```

Se uma task falhar, ela pode realizar duas novas tentativas, aguardando
um minuto entre elas.

Retries são úteis para problemas temporários, como uma API indisponível
por alguns segundos ou minutos.

------------------------------------------------------------------------

# Parte VII --- Docker

## 19. Por que Docker?

O projeto depende de vários componentes. Executá-los diretamente no
Windows aumentaria a complexidade de instalação e configuração.

Com Docker, cada serviço roda isoladamente e o Docker Compose define
como eles se comunicam.

Os principais containers utilizados foram:

``` text
weather_postgres
airflow_postgres
airflow_api_server
airflow_scheduler
airflow_dag_processor
airflow_init
```

### `weather_postgres`

Banco PostgreSQL 16 onde os dados meteorológicos são armazenados.

### `airflow_postgres`

Banco separado, usado pelos metadados internos do Airflow.

### `airflow_init`

Executa a migração/inicialização do Airflow. Depois de concluir,
`Exited (0)` é um estado esperado.

### `airflow_api_server`

Disponibiliza a interface/API do Airflow na porta 8080.

### `airflow_scheduler`

Decide quando as DAGs e tasks devem ser executadas.

### `airflow_dag_processor`

Processa os arquivos de DAG.

------------------------------------------------------------------------

## 20. Montagens e `PYTHONPATH`

As DAGs e o código-fonte foram disponibilizados dentro dos containers:

``` text
./dags -> /opt/airflow/dags
./src  -> /opt/airflow/src
```

Também configuramos:

``` text
PYTHONPATH=/opt/airflow
```

Isso permite que a DAG importe:

``` python
from src.extract import extract_weather
from src.validate import validate_weather
from src.load import load_weather
```

------------------------------------------------------------------------

## 21. Volumes e persistência

Os bancos utilizam volumes Docker nomeados.

Isso significa que os dados continuam existindo mesmo se os containers
forem interrompidos ou recriados.

Uma rotina comum pode usar:

``` powershell
docker compose down
docker compose up -d
```

### Atenção

Evite:

``` powershell
docker compose down -v
```

O `-v` remove os volumes e pode apagar os bancos persistidos.

------------------------------------------------------------------------

# Parte VIII --- Problemas encontrados e troubleshooting

## 22. Execution API: `Connection refused`

No Airflow 3, o task runner inicialmente não conseguia acessar a
Execution API.

O erro era semelhante a:

``` text
[Errno 111] Connection refused
```

O problema era de rede: dentro de um container, `localhost` aponta para
**aquele próprio container**, e não para o API Server.

A configuração correta passou a usar o nome do serviço Docker:

``` yaml
AIRFLOW__CORE__EXECUTION_API_SERVER_URL: http://airflow-api-server:8080/execution/
```

### Aprendizado

No Docker Compose, os serviços podem se comunicar usando seus nomes como
hostnames.

------------------------------------------------------------------------

## 23. Execution API: `Invalid auth token`

Depois que a rede foi corrigida, surgiu:

``` text
Invalid auth token
```

A comunicação existia, mas a autenticação entre os componentes do
Airflow precisava usar o mesmo JWT secret.

Foi configurado:

``` yaml
AIRFLOW__API_AUTH__JWT_SECRET: ${AIRFLOW_JWT_SECRET}
```

nos componentes necessários.

------------------------------------------------------------------------

## 24. Correção de segurança do JWT

Inicialmente um secret de desenvolvimento havia sido colocado
diretamente no `docker-compose.yml`.

Antes de finalizar o projeto, corrigimos isso.

O valor real passou a ficar apenas no arquivo local:

``` text
.env
```

O `.env` foi ignorado pelo Git.

O `.env.example` ficou:

``` env
POSTGRES_DB=weather
POSTGRES_USER=postgres
POSTGRES_PASSWORD=change_me
AIRFLOW_JWT_SECRET=change_me
```

O JWT local também foi rotacionado depois da alteração.

### Regra

O `.env.example` pode ser versionado porque contém apenas exemplos.

O `.env` real não deve ser enviado ao GitHub.

------------------------------------------------------------------------

# Parte IX --- Teste controlado de falha

## 25. Simulação de indisponibilidade da API

Para confirmar que os retries realmente funcionavam, alteramos
temporariamente a URL para:

``` text
https://api-invalida-teste.com/v1/forecast
```

A task `extract` falhou e o Airflow aplicou as novas tentativas
configuradas.

O comportamento esperado foi:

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

Depois, restauramos:

``` text
https://api.open-meteo.com/v1/forecast
```

e a DAG voltou a funcionar.

Esse teste demonstrou que o pipeline não foi validado apenas no cenário
de sucesso: também verificamos o comportamento diante de falhas
externas.

------------------------------------------------------------------------

# Parte X --- Pipeline ponta a ponta

## 26. Resultado final da execução

Depois das correções, as três tasks ficaram verdes:

``` text
extract   -> success
validate  -> success
load      -> success
```

Os registros foram encontrados no PostgreSQL, confirmando o fluxo
completo:

``` text
Open-Meteo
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

------------------------------------------------------------------------

# Parte XI --- Consultas SQL

## 27. Acessar PostgreSQL

``` powershell
docker exec -it weather_postgres psql -U postgres -d weather
```

Consultar os registros:

``` sql
SELECT *
FROM weather_data
ORDER BY collected_at DESC;
```

Contar registros:

``` sql
SELECT COUNT(*)
FROM weather_data;
```

Sair:

``` text
\q
```

------------------------------------------------------------------------

## 28. Consulta analítica

Também construímos:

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

Essa consulta calcula temperatura e umidade médias por cidade e por dia.

Ela também mostra por que armazenar os dados historicamente é útil:
depois da ingestão, podemos construir análises, relatórios e dashboards
sobre o histórico.

------------------------------------------------------------------------

# Parte XII --- Rotina depois de reiniciar o computador

## 29. Inicialização segura

``` powershell
cd C:\Users\leona\weather-airflow-pipeline

.\.venv\Scripts\Activate.ps1

docker ps -a
docker compose config
docker compose up -d
docker ps
```

Depois:

``` text
http://localhost:8080
```

Graças aos volumes, não é necessário recriar os bancos a cada
reinicialização.

------------------------------------------------------------------------

# Parte XIII --- Git e GitHub

## 30. `.gitignore`

O projeto recebeu regras como:

``` gitignore
.venv/
venv/

__pycache__/
*.py[cod]
*$py.class

.env
.env.local

logs/
*.log

airflow.db
airflow.cfg
standalone_admin_password.txt

.vscode/
.idea/

.DS_Store
Thumbs.db

*.tmp
*.temp
```

Isso evita versionar ambiente virtual, caches, logs, configurações
locais e secrets.

------------------------------------------------------------------------

## 31. Commits principais

O histórico construído foi:

``` text
f6e6754 feat: add weather Airflow pipeline
7dd4502 fix: move Airflow JWT secret to environment variable
db684f5 docs: improve README with project screenshots
```

O primeiro commit adicionou o pipeline.

O segundo corrigiu a forma de fornecer o JWT.

O terceiro adicionou a documentação visual e melhorou o README.

------------------------------------------------------------------------

## 32. Repositório

``` text
github.com/leomtsantos/weather-airflow-pipeline
```

Clone:

``` bash
git clone https://github.com/leomtsantos/weather-airflow-pipeline.git
cd weather-airflow-pipeline
```

------------------------------------------------------------------------

# Parte XIV --- Documentação visual

## 33. Pasta `docs`

Adicionamos:

``` text
docs/
├── architecture.png
├── airflow-dag.png
└── postgres-result.png
```

`architecture.png` apresenta a arquitetura.

`airflow-dag.png` mostra as três tasks executadas no Airflow.

`postgres-result.png` mostra os dados carregados no banco.

As imagens foram referenciadas no README para que uma pessoa avaliando o
portfólio consiga entender o projeto e visualizar evidências da
execução.

------------------------------------------------------------------------

# Parte XV --- README

## 34. Conteúdo documentado

O README final apresenta:

-   objetivo;
-   arquitetura;
-   stack;
-   estrutura do projeto;
-   funcionamento do ETL;
-   schema do banco;
-   configuração da DAG;
-   retries;
-   tratamento de falhas;
-   execução;
-   consultas SQL;
-   persistência;
-   troubleshooting;
-   resultados;
-   próximos passos;
-   screenshots.

Isso transforma o repositório em um projeto que outra pessoa consegue
conhecer sem precisar começar lendo cada arquivo de código.

------------------------------------------------------------------------

# Parte XVI --- Conceitos de Engenharia de Dados praticados

## 35. ETL

### Extract

Consulta a fonte externa e obtém os dados.

### Transform / Validate

Padroniza e aplica regras de qualidade.

### Load

Insere o resultado validado no PostgreSQL.

------------------------------------------------------------------------

## 36. Orquestração

O Airflow não substitui o Python.

O Python contém a lógica.

O Airflow coordena:

-   quando executar;
-   em qual ordem;
-   o que depende de quê;
-   o que fazer quando ocorre uma falha;
-   quantas vezes tentar novamente;
-   logs e estado das execuções.

------------------------------------------------------------------------

## 37. Observabilidade

Foram utilizados `logging.info()` nas etapas para registrar início,
término e cidade processada.

Combinados aos logs do Airflow, esses registros ajudam a investigar
falhas.

------------------------------------------------------------------------

## 38. Separação de responsabilidades

A arquitetura:

``` text
src/extract.py
src/validate.py
src/load.py
```

separa a lógica da DAG:

``` text
dags/weather_pipeline.py
```

Isso facilita manutenção, testes e reutilização.

------------------------------------------------------------------------

## 39. Configuração e secrets

O projeto também mostrou a diferença entre:

``` text
código/configuração pública
```

e:

``` text
credenciais/secrets locais
```

O Compose pode referenciar uma variável:

``` yaml
${AIRFLOW_JWT_SECRET}
```

sem precisar armazenar o valor real no repositório.

------------------------------------------------------------------------

# Parte XVII --- Utilidade do pipeline

## 40. Para que ele serve?

A utilidade é automatizar a coleta, validação e armazenamento de dados
meteorológicos.

Sem automação, seria necessário consultar a fonte e armazenar os
resultados manualmente.

Com o pipeline, o processo pode ser executado de forma agendada e
monitorada.

Com o histórico no banco, os dados podem alimentar:

-   dashboards;
-   relatórios;
-   análises históricas;
-   aplicações;
-   outros pipelines;
-   estudos de temperatura, umidade e vento.

O volume deste projeto é pequeno, mas sua arquitetura demonstra
conceitos presentes em sistemas reais de Engenharia de Dados.

------------------------------------------------------------------------

# Parte XVIII --- O que os erros ensinaram

## 41. Processo de diagnóstico

O desenvolvimento também envolveu troubleshooting real.

Primeiro:

``` text
scheduler não acessa a Execution API
        |
        v
Connection refused
        |
        v
entender rede Docker
        |
        v
trocar localhost pelo hostname do serviço
```

Depois:

``` text
rede funcionando
        |
        v
Invalid auth token
        |
        v
investigar autenticação do Airflow 3
        |
        v
configurar JWT compartilhado
```

Depois:

``` text
JWT funcionando
        |
        v
secret não deve ficar no Git
        |
        v
mover para .env
        |
        v
ignorar .env
        |
        v
manter .env.example
```

Essa parte é especialmente importante: construir pipelines envolve tanto
implementação quanto diagnóstico de infraestrutura e integração.

------------------------------------------------------------------------

# Parte XIX --- Melhorias futuras

## 42. Evoluções possíveis

### Múltiplas cidades

Executar a coleta para várias localidades.

### Testes automatizados

Criar testes unitários e de integração para `extract`, `validate` e
`load`.

### CI/CD

Executar testes automaticamente com GitHub Actions.

### Dashboard

Conectar PostgreSQL a Power BI, Metabase, Grafana ou outra ferramenta.

### Deduplicação melhor

Usar uma chave de negócio mais adequada à granularidade meteorológica.

### Secrets

Também parametrizar as credenciais simples de desenvolvimento do
PostgreSQL.

### Alertas

Implementar uma estratégia real de notificações em caso de falha.

> Alertas são uma melhoria futura; eles não fazem parte da implementação
> atual.

### Transformações analíticas

Criar novas métricas e uma camada separada para consumo analítico.

------------------------------------------------------------------------

# Parte XX --- Checklist final

## 43. O que foi concluído

-   consumo de API externa;
-   extração em Python;
-   timeout HTTP;
-   tratamento de status HTTP;
-   padronização dos dados;
-   validação de campos obrigatórios;
-   validação de temperatura;
-   validação de umidade;
-   validação de velocidade do vento;
-   PostgreSQL;
-   tabela `weather_data`;
-   carga com Psycopg2;
-   DAG com três tasks;
-   TaskFlow API;
-   XCom;
-   schedule diário;
-   retries;
-   retry delay;
-   Docker Compose;
-   volumes persistentes;
-   banco separado de metadados do Airflow;
-   Airflow API Server;
-   scheduler;
-   DAG Processor;
-   correção da Execution API;
-   correção de autenticação JWT;
-   `.env`;
-   `.env.example`;
-   teste controlado de falha;
-   bloqueio das tasks downstream;
-   recuperação depois da correção;
-   consultas SQL;
-   consulta analítica;
-   Git;
-   GitHub;
-   README;
-   documentação visual;
-   screenshots da execução.

------------------------------------------------------------------------

# Parte XXI --- Comandos de referência

## 44. Ambiente Python

``` powershell
cd C:\Users\leona\weather-airflow-pipeline
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## 45. Testar extração

``` powershell
python src/extract.py
```

## 46. Docker

``` powershell
docker compose config
docker compose up -d
docker ps
docker ps -a
```

## 47. Logs

``` powershell
docker compose logs airflow-scheduler
docker compose logs airflow-api-server
docker compose logs airflow-dag-processor
```

Acompanhar continuamente:

``` powershell
docker compose logs -f airflow-scheduler
```

## 48. PostgreSQL

``` powershell
docker exec -it weather_postgres psql -U postgres -d weather
```

``` sql
SELECT *
FROM weather_data
ORDER BY collected_at DESC;
```

## 49. Git

``` powershell
git status
git diff
git log --oneline
git add .
git commit -m "mensagem do commit"
git push
```

------------------------------------------------------------------------

# Parte XXII --- Como explicar o projeto em uma entrevista

## 50. Resposta curta

> Desenvolvi um pipeline de dados meteorológicos usando Python, Apache
> Airflow, PostgreSQL e Docker. O pipeline consulta a API Open-Meteo,
> transforma a resposta em uma estrutura padronizada, aplica validações
> de qualidade e carrega os registros no PostgreSQL. O Airflow orquestra
> as três etapas, controla as dependências e realiza retries em caso de
> falhas. Toda a infraestrutura roda em containers Docker e os bancos
> usam volumes para persistência. Durante o desenvolvimento também
> resolvi problemas de comunicação e autenticação entre componentes do
> Airflow 3 e testei o comportamento do pipeline simulando uma falha da
> API.

Resumo técnico:

``` text
Open-Meteo API
      |
      v
Python / Extract
      |
      v
Validate
      |
      v
Airflow
      |
      v
Load
      |
      v
PostgreSQL

+ Docker
+ retries
+ logs
+ persistência
+ tratamento de falhas
```

------------------------------------------------------------------------

# Conclusão

O projeto começou como um pipeline de clima, mas permitiu praticar
várias áreas de Engenharia de Dados:

``` text
API
+
Python
+
qualidade de dados
+
SQL
+
PostgreSQL
+
Airflow
+
Docker
+
debugging
+
configuração e secrets
+
Git/GitHub
+
documentação
```

A principal evolução em relação a um script isolado é que o resultado
final é um **processo de dados orquestrado**, com etapas independentes,
regras de qualidade, armazenamento persistente, logs, retries e
comportamento previsível diante de falhas.

Além de implementar o caminho de sucesso, o projeto também foi testado
em situações de erro, documentado e publicado como portfólio. Isso
demonstra não apenas código, mas entendimento do ciclo completo de
construção e operação de um pipeline de dados.
