# Perguntas e Respostas --- Weather Airflow Pipeline

## Material de revisão para entrevistas

Este material reúne **30 perguntas importantes que podem aparecer em uma
entrevista** sobre o projeto **Weather Airflow Pipeline** e sobre as
tecnologias utilizadas nele.

A ideia não é decorar as respostas palavra por palavra. O ideal é
entender os conceitos e conseguir explicá-los com suas próprias
palavras, relacionando sempre a resposta ao que foi realmente
implementado no projeto.

------------------------------------------------------------------------

# 1. Como você explicaria esse projeto em uma entrevista?

**Resposta:**

Eu desenvolvi um pipeline de dados meteorológicos utilizando **Python,
Apache Airflow, PostgreSQL e Docker**.

O pipeline consulta a API Open-Meteo, extrai informações como
temperatura, umidade e velocidade do vento, aplica regras de validação e
depois armazena os dados no PostgreSQL.

O Apache Airflow é responsável por orquestrar o processo por meio de
três tasks:

``` text
extract -> validate -> load
```

Também configurei retries para falhas temporárias, persistência dos
bancos com volumes Docker e realizei um teste controlado de
indisponibilidade da API para verificar o comportamento do pipeline em
caso de erro.

------------------------------------------------------------------------

# 2. Qual problema esse pipeline resolve?

**Resposta:**

Ele automatiza a coleta, validação e armazenamento de dados
meteorológicos.

Sem o pipeline, seria necessário consultar a API e salvar os dados
manualmente.

Com o Airflow, esse processo pode ser executado automaticamente de forma
agendada.

Além disso, como os dados ficam armazenados historicamente no
PostgreSQL, eles podem posteriormente alimentar dashboards, relatórios,
análises ou outros sistemas.

------------------------------------------------------------------------

# 3. Qual é a arquitetura do projeto?

**Resposta:**

A arquitetura principal é:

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

O Python implementa a lógica das etapas e o Apache Airflow controla a
ordem e a execução das tasks.

Toda a infraestrutura é executada com Docker.

------------------------------------------------------------------------

# 4. Esse projeto é ETL ou ELT?

**Resposta:**

Ele pode ser classificado como um pipeline **ETL**.

ETL significa:

``` text
Extract
Transform
Load
```

No projeto:

-   **Extract:** coleta os dados da Open-Meteo;
-   **Transform:** padroniza e valida os dados;
-   **Load:** insere os dados validados no PostgreSQL.

A transformação neste projeto é relativamente simples e focada
principalmente em qualidade e validação.

------------------------------------------------------------------------

# 5. Por que você separou `extract.py`, `validate.py` e `load.py`?

**Resposta:**

Para aplicar separação de responsabilidades.

Cada arquivo possui uma responsabilidade específica:

``` text
extract.py  -> comunicação com a API
validate.py -> regras de qualidade
load.py     -> comunicação com PostgreSQL
```

A DAG fica responsável apenas pela orquestração dessas funções.

Essa organização melhora legibilidade, manutenção, reutilização e
facilita a criação de testes automatizados no futuro.

------------------------------------------------------------------------

# 6. Como funciona a etapa de extração?

**Resposta:**

A função `extract_weather()` utiliza a biblioteca `requests` para
realizar uma requisição HTTP GET para a Open-Meteo.

A API retorna um JSON e eu seleciono apenas os campos necessários:

``` text
city
temperature
humidity
wind_speed
collected_at
```

Depois esses valores são transformados em um dicionário Python
padronizado que será utilizado pelas próximas etapas.

------------------------------------------------------------------------

# 7. Por que você utilizou `timeout` na chamada da API?

**Resposta:**

Para impedir que a aplicação fique esperando indefinidamente por uma
resposta.

No projeto utilizei:

``` python
requests.get(..., timeout=10)
```

Se a API não responder dentro do tempo configurado, a requisição gera
uma exceção.

Isso é importante em pipelines porque uma dependência externa
indisponível não deve deixar uma task travada indefinidamente.

------------------------------------------------------------------------

# 8. Para que serve `response.raise_for_status()`?

**Resposta:**

Ele verifica o status HTTP retornado pela API.

Se a resposta representar um erro HTTP, como 4xx ou 5xx, uma exceção é
gerada.

Isso impede que o pipeline trate uma resposta de erro como se fosse uma
resposta válida.

No projeto, essa exceção também permite que o Airflow identifique a
falha da task e aplique a política de retries.

------------------------------------------------------------------------

# 9. Quais validações de qualidade foram implementadas?

**Resposta:**

Foram implementadas quatro validações principais.

Primeiro, verifico se os campos obrigatórios estão presentes.

Depois:

``` text
-100 <= temperatura <= 70
0 <= umidade <= 100
velocidade do vento >= 0
```

Se uma regra não for atendida, a função lança um `ValueError`.

Assim, dados inválidos não chegam à etapa de carga.

------------------------------------------------------------------------

# 10. O que acontece se a validação falhar?

**Resposta:**

A função lança uma exceção.

Como a task `load` depende da conclusão da task `validate`, a carga não
é executada quando a validação falha.

O fluxo é:

``` text
extract -> success
validate -> failed
load -> não executa
```

Isso ajuda a impedir que dados que não passaram pelas regras de
qualidade sejam armazenados no banco.

------------------------------------------------------------------------

# 11. Como você testou se a validação realmente funcionava?

**Resposta:**

Fiz um teste proposital passando um valor inválido de umidade:

``` text
humidity = 500
```

Como a regra aceita apenas valores entre 0 e 100, a função retornou:

``` text
ValueError: Umidade deve estar entre 0 e 100
```

Esse teste confirmou que a regra realmente bloqueava o registro.

------------------------------------------------------------------------

# 12. Por que você utilizou PostgreSQL?

**Resposta:**

Porque é um banco relacional robusto e muito utilizado em aplicações e
projetos de dados.

Ele também é adequado para este projeto porque os dados possuem uma
estrutura bem definida e podem ser facilmente consultados com SQL.

Além da persistência, o PostgreSQL permite posteriormente criar
consultas analíticas, agregações e conectar ferramentas de visualização.

------------------------------------------------------------------------

# 13. Como o Python se conecta ao PostgreSQL?

**Resposta:**

Utilizei a biblioteca `psycopg2`.

A conexão é criada com:

``` python
psycopg2.connect(...)
```

As informações de host, porta, banco, usuário e senha são obtidas por
variáveis de ambiente.

Depois crio um cursor, executo o `INSERT`, realizo:

``` python
conn.commit()
```

e fecho o cursor e a conexão.

------------------------------------------------------------------------

# 14. Por que usar variáveis de ambiente?

**Resposta:**

Para evitar acoplar configurações diretamente ao código.

Por exemplo, o código pode buscar:

``` python
os.getenv("POSTGRES_HOST")
```

Assim, a mesma aplicação pode receber configurações diferentes
dependendo do ambiente.

Isso também é importante para informações sensíveis, que não devem ser
colocadas diretamente no código versionado.

------------------------------------------------------------------------

# 15. Como você tratou secrets no projeto?

**Resposta:**

O JWT utilizado pelos componentes do Airflow passou a ser fornecido por
uma variável de ambiente:

``` yaml
AIRFLOW__API_AUTH__JWT_SECRET: ${AIRFLOW_JWT_SECRET}
```

O valor real fica no arquivo local `.env`, que está no `.gitignore`.

No repositório existe apenas o `.env.example`, com valores de exemplo.

Também rotacionei o JWT local depois de retirar o valor que havia sido
colocado diretamente no Compose durante o desenvolvimento.

------------------------------------------------------------------------

# 16. O que é Apache Airflow e qual foi o papel dele no projeto?

**Resposta:**

Apache Airflow é uma plataforma de orquestração de workflows.

No projeto, ele não realiza diretamente a lógica de negócio. Essa lógica
continua nas funções Python.

O Airflow controla:

-   ordem das tasks;
-   dependências;
-   agendamento;
-   retries;
-   logs;
-   estado das execuções.

A DAG principal é:

``` text
extract -> validate -> load
```

------------------------------------------------------------------------

# 17. O que é uma DAG?

**Resposta:**

DAG significa **Directed Acyclic Graph**.

No Airflow, ela representa um workflow composto por tasks e suas
dependências.

"Directed" significa que existe uma direção entre as etapas.

"Acyclic" significa que o fluxo não pode formar um ciclo.

Neste projeto:

``` text
extract -> validate -> load
```

A execução segue essa direção e não retorna para uma task anterior
formando um loop.

------------------------------------------------------------------------

# 18. O que é uma task no Airflow?

**Resposta:**

Uma task representa uma unidade de trabalho dentro de uma DAG.

No projeto existem três:

``` text
extract
validate
load
```

Cada uma possui uma responsabilidade específica.

A task `extract` coleta os dados, `validate` verifica a qualidade e
`load` grava o resultado no PostgreSQL.

------------------------------------------------------------------------

# 19. O que é a TaskFlow API?

**Resposta:**

É uma forma de construir workflows no Airflow usando funções Python e
decorators.

No projeto utilizamos:

``` python
@dag
```

e:

``` python
@task
```

Depois as funções são conectadas naturalmente:

``` python
data = extract()
validated_data = validate(data)
load(validated_data)
```

Além de tornar o código mais legível, isso permite ao Airflow inferir as
dependências entre as tasks.

------------------------------------------------------------------------

# 20. O que é XCom e como ele foi usado?

**Resposta:**

XCom é o mecanismo do Airflow para troca de pequenos valores entre
tasks.

No projeto, `extract` retorna um dicionário com os dados meteorológicos.

Esse resultado é utilizado por `validate`, que retorna os dados
validados para `load`.

Conceitualmente:

``` text
extract
   |
   | dados
   v
validate
   |
   | dados validados
   v
load
```

Como o payload é pequeno, XCom funciona bem.

Para grandes volumes de dados, eu evitaria transportar o dataset inteiro
pelo XCom. Armazenaria os dados em um sistema externo e passaria apenas
uma referência.

------------------------------------------------------------------------

# 21. Como funciona o agendamento da DAG?

**Resposta:**

A DAG utiliza:

``` python
schedule="@daily"
```

portanto está configurada para execução diária.

Também configurei:

``` python
catchup=False
```

para evitar que o Airflow tente executar automaticamente todos os
intervalos históricos desde o `start_date`.

------------------------------------------------------------------------

# 22. Como os retries funcionam no projeto?

**Resposta:**

Configurei:

``` python
default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}
```

Isso permite duas novas tentativas quando uma task falha, com intervalo
de um minuto entre elas.

Esse comportamento é útil principalmente para erros temporários, como
indisponibilidade momentânea da API.

------------------------------------------------------------------------

# 23. Como você testou o tratamento de falhas?

**Resposta:**

Realizei um teste controlado alterando temporariamente o endpoint da API
para um endereço inválido.

Com isso, a task `extract` falhou.

Observei o Airflow executar os retries configurados e, após a falha
definitiva da extração, as tasks dependentes não foram executadas.

Depois restaurei a URL correta e executei novamente a DAG, que voltou a
funcionar.

Isso permitiu validar tanto o cenário de falha quanto a recuperação do
pipeline.

------------------------------------------------------------------------

# 24. Por que utilizar Docker nesse projeto?

**Resposta:**

Porque o projeto depende de vários serviços e configurações.

Com Docker, consigo executar Airflow, PostgreSQL e os demais componentes
em ambientes isolados e reproduzíveis.

Isso reduz a necessidade de instalar cada serviço diretamente no sistema
operacional.

O Docker Compose também centraliza a definição de como os serviços são
iniciados e conectados.

------------------------------------------------------------------------

# 25. Quais containers fazem parte da arquitetura?

**Resposta:**

Os principais são:

``` text
weather_postgres
airflow_postgres
airflow_api_server
airflow_scheduler
airflow_dag_processor
airflow_init
```

`weather_postgres` armazena os dados do pipeline.

`airflow_postgres` armazena os metadados internos do Airflow.

`airflow_api_server` fornece a interface/API.

`airflow_scheduler` controla o agendamento.

`airflow_dag_processor` processa as DAGs.

`airflow_init` executa a inicialização/migração necessária e depois pode
terminar com `Exited (0)`.

------------------------------------------------------------------------

# 26. Por que existem dois bancos PostgreSQL?

**Resposta:**

Eles possuem responsabilidades diferentes.

``` text
airflow_postgres
```

é utilizado pelo próprio Airflow para armazenar metadados sobre DAGs,
tasks e execuções.

Já:

``` text
weather_postgres
```

é o banco da aplicação, onde fica a tabela:

``` text
weather_data
```

Separar os bancos evita misturar dados de negócio com dados internos da
ferramenta de orquestração.

------------------------------------------------------------------------

# 27. Qual foi um dos principais problemas técnicos encontrados?

**Resposta:**

Um problema importante foi a comunicação entre o scheduler e a Execution
API do Airflow.

Inicialmente ocorreu:

``` text
Connection refused
```

O problema era que a configuração utilizava `localhost`.

Dentro de Docker, `localhost` representa o próprio container, não outro
container.

A solução foi utilizar o hostname do serviço Docker:

``` yaml
AIRFLOW__CORE__EXECUTION_API_SERVER_URL: http://airflow-api-server:8080/execution/
```

Depois disso apareceu um problema de autenticação, `Invalid auth token`,
que foi resolvido configurando um JWT compartilhado entre os componentes
necessários.

Esse troubleshooting me ajudou a entender melhor rede entre containers e
a arquitetura do Airflow 3.

------------------------------------------------------------------------

# 28. Como funciona a persistência dos dados no Docker?

**Resposta:**

Os bancos utilizam volumes Docker.

Um container pode ser removido ou recriado sem necessariamente apagar os
dados, porque os arquivos persistentes ficam no volume.

Por isso posso executar:

``` powershell
docker compose down
docker compose up -d
```

e manter os dados.

Por outro lado, preciso ter cuidado com:

``` powershell
docker compose down -v
```

porque `-v` remove os volumes e pode apagar os bancos persistidos.

------------------------------------------------------------------------

# 29. Como você tratou duplicidade na tabela?

**Resposta:**

A tabela possui:

``` sql
UNIQUE(city, collected_at)
```

e o INSERT utiliza:

``` sql
ON CONFLICT (city, collected_at) DO NOTHING
```

Isso impede a inserção de dois registros quando cidade e timestamp forem
exatamente iguais.

Porém, identifiquei uma limitação: como `collected_at` é criado no
momento da execução e possui alta precisão, duas execuções próximas
podem receber os mesmos dados meteorológicos, mas ter timestamps
diferentes.

Então eu considero essa uma proteção inicial. Uma evolução seria usar o
timestamp do próprio dado meteorológico ou definir uma chave de negócio
adequada à granularidade da coleta.

------------------------------------------------------------------------

# 30. Se você tivesse mais tempo, o que melhoraria no projeto?

**Resposta:**

Eu priorizaria algumas evoluções.

Primeiro, adicionaria suporte a múltiplas cidades e melhoraria a
estratégia de deduplicação.

Depois criaria testes automatizados para as funções de extração,
validação e carga e adicionaria CI com GitHub Actions.

Também poderia criar uma camada analítica e conectar o PostgreSQL a uma
ferramenta de dashboard.

Na parte operacional, melhoraria o gerenciamento das demais credenciais
de desenvolvimento e implementaria alertas reais para falhas.

Essas melhorias levariam o projeto de um pipeline de portfólio funcional
para uma arquitetura mais próxima de um ambiente de produção.

------------------------------------------------------------------------

# Revisão rápida --- conceitos que você precisa dominar

Antes de uma entrevista sobre este projeto, tenha segurança para
explicar com suas próprias palavras:

``` text
ETL
API REST / HTTP
JSON
GET
timeout
status HTTP
validação de dados
PostgreSQL
SQL
PRIMARY KEY
UNIQUE
ON CONFLICT
TIMESTAMPTZ
transação / commit
variáveis de ambiente
secrets
Apache Airflow
DAG
task
TaskFlow API
XCom
schedule
catchup
retry
Docker
container
Docker Compose
volume
rede entre containers
localhost dentro de Docker
Git
GitHub
```

------------------------------------------------------------------------

# Perguntas extras que podem surgir a partir das respostas

Durante uma entrevista, uma resposta costuma gerar outra pergunta.

Por exemplo:

``` text
"Usei Airflow."
        ↓
"O que é uma DAG?"
        ↓
"Como as tasks trocam dados?"
        ↓
"O que é XCom?"
        ↓
"Você usaria XCom para milhões de registros?"
```

Ou:

``` text
"Usei Docker."
        ↓
"Por que Docker?"
        ↓
"Como os containers se comunicam?"
        ↓
"Por que localhost não funcionou?"
        ↓
"O que são volumes?"
```

Por isso, mais importante do que decorar uma resposta é conseguir
explicar **a relação entre os componentes**.

------------------------------------------------------------------------

# Resposta de 30 segundos sobre o projeto

Se o entrevistador disser apenas:

> "Me fale sobre esse projeto."

Uma resposta possível é:

> Desenvolvi um pipeline de dados meteorológicos usando Python, Apache
> Airflow, PostgreSQL e Docker. Ele consulta a API Open-Meteo, extrai
> temperatura, umidade e velocidade do vento, valida esses dados e
> depois carrega os registros no PostgreSQL. O Airflow orquestra as
> etapas de extract, validate e load, com execução diária e retries em
> caso de falha. Também testei o comportamento do pipeline simulando uma
> indisponibilidade da API e resolvi problemas reais de comunicação e
> autenticação entre os containers do Airflow. O projeto inteiro foi
> containerizado e documentado no GitHub.

------------------------------------------------------------------------

# Dica final para entrevista

Não tente passar a impressão de que o projeto é maior do que realmente
é.

É melhor dizer:

> "Neste projeto implementei uma primeira proteção contra duplicidade,
> mas identifiquei que ela ainda pode ser melhorada."

do que afirmar que o pipeline possui uma deduplicação completa.

Da mesma forma, se perguntarem sobre algo que está nos próximos passos,
como alertas ou CI/CD, explique que **você ainda não implementou**, mas
diga como pensaria em implementar.

Reconhecer limitações e propor melhorias demonstra entendimento técnico.

O objetivo da entrevista não é provar que o projeto é perfeito. É
mostrar que você entende **o que construiu, por que tomou cada decisão,
quais problemas encontrou e como evoluiria a solução**.
