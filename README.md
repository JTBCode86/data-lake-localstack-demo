# Data Lake Lab

[![CI](https://github.com/JTBCode86/data-lake-localstack-demo/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/JTBCode86/data-lake-localstack-demo/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/JTBCode86/data-lake-localstack-demo?label=release)](https://github.com/JTBCode86/data-lake-localstack-demo/releases)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![LocalStack 3.8.1](https://img.shields.io/badge/LocalStack-3.8.1-5433FF)
![Parquet](https://img.shields.io/badge/formato-Parquet-50ABF1)
[![GHCR](https://img.shields.io/badge/package-GHCR-2496ED?logo=docker&logoColor=white)](https://github.com/users/JTBCode86/packages/container/package/data-lake-localstack-demo)

## Descrição

Um laboratório local e didático para acompanhar a ingestão de dados orientada
a eventos. A interface permite enviar um CSV, acompanhar seu processamento e
consultar uma prévia do resultado. O LocalStack simula os serviços AWS; o
projeto não cria recursos em uma conta AWS.

O fluxo preserva o arquivo original enquanto o ambiente está em execução, valida
suas linhas e gera uma versão em Parquet. A aplicação também mostra estados de
ingestão, erros e contagens aproximadas das filas.

## Arquitetura

![Animação ilustrativa: painel e API enviam o CSV ao S3 raw; SQS aciona a Lambda, que grava Parquet no S3 processed. Falhas podem ir à DLQ e linhas inválidas à quarentena.](docs/images/arquitetura.gif)

O fluxo acima é **ilustrativo**: a animação não representa o estado de uma
ingestão específica. Os estados reais aparecem no painel.

```mermaid
flowchart LR
    U[Painel web] --> API[FastAPI]
    API -->|CSV| RAW[(S3 raw)]
    API -->|Estado e prévia| OUT[(S3 processed)]
    RAW -->|ObjectCreated| Q[SQS]
    Q -->|Evento| L[Lambda]
    Q -->|Após tentativas| DLQ[Fila de falhas]
    L -->|Dados válidos em Parquet| OUT
    L -->|Linhas inválidas| QUAR[Quarentena no S3]
```

1. A API registra uma ingestão e salva o CSV original em `lake-raw`.
2. O S3 envia um evento à SQS; a fila aciona a Lambda de forma assíncrona.
3. A Lambda valida o conteúdo, grava as linhas válidas em Parquet e registra
   eventuais linhas inválidas na quarentena.
4. A API consulta os estados e disponibiliza uma prévia para o painel.

Uploads diretos em `lake-raw` fora do painel continuam gerando metadados do
evento em `lake-processed/events/`, mas não iniciam a transformação vinculada
a uma ingestão do painel.

## Trade-offs de arquitetura

| Escolha | Benefício | Contrapartida |
| --- | --- | --- |
| LocalStack em vez de AWS | Executa localmente, sem conta AWS. | Não reproduz todas as características ou garantias dos serviços reais; nesta configuração, os dados são temporários. |
| S3 → SQS → Lambda | Desacopla a chegada do arquivo do processamento. | Exige tratar reentregas, falhas e acompanhamento assíncrono; não garante processamento exatamente uma vez. |
| CSV com esquema fixo | Facilita demonstrar validação e quarentena. | Aceita apenas o esquema de clientes descrito abaixo. |
| DuckDB e Parquet | Produz um formato colunar adequado a consultas analíticas. | Acrescenta uma dependência e não substitui um catálogo ou mecanismo de consulta distribuído. |
| Estados em objetos S3 | Mantém a demonstração simples, sem banco adicional. | Listar e consultar um objeto por ingestão não é adequado a grandes volumes. |

## GIFs - Demo

![Demonstração real: navegação pela aba Sobre, visualização do fluxo e consulta à prévia de uma ingestão concluída.](docs/images/demo.gif)

A demonstração mostra a navegação e a prévia de uma ingestão já executada com
dados de exemplo. O fluxo animado no painel é conceitual.

## Como executar

### Pré-requisitos

- Docker Desktop em execução.
- Docker Compose v2 (`docker compose`).

### Iniciar o ambiente

Na raiz do projeto:

```powershell
docker compose up --build -d
docker compose logs -f localstack
```

Na primeira execução, aguarde o download das imagens e a mensagem
`Data lake local inicializado`. Acesse <http://localhost:8000>: **Sobre**
apresenta o projeto e **Painel** mostra as ingestões. A documentação da API está
em <http://localhost:8000/docs>.

### Enviar dados

No painel, selecione [clientes.csv](examples/clientes.csv) e clique em
**Enviar arquivo**. O arquivo deve:

- estar em UTF-8 e ter entre 1 byte e 10 MiB;
- conter exatamente as colunas `id,nome,cidade`, nessa ordem;
- ter `id` inteiro positivo de até 64 bits, além de nome e cidade preenchidos.

Os dados válidos ficam em `lake-processed/processed/clientes/` em Parquet. As
linhas inválidas ficam em `lake-processed/quarantine/`; o painel exibe até 20
erros e uma prévia de até 20 linhas válidas. Cabeçalho ou codificação inválidos
marcam a ingestão como falha.

### Testar e investigar

Para executar os testes Python no Windows:

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements-test.txt
.\.venv\Scripts\python -m pytest -q
```

A CI também inicia o Compose e testa ingestões válidas e inválidas. Para
consultar logs e filas:

```powershell
docker compose logs localstack
docker compose logs backend
docker compose exec localstack awslocal sqs list-queues
```

Para encerrar:

```powershell
docker compose down
```

### Release e imagem

A [release v0.1.0](https://github.com/JTBCode86/data-lake-localstack-demo/releases/tag/v0.1.0)
publica a imagem `ghcr.io/jtbcode86/data-lake-localstack-demo:v0.1.0`. Ela
contém apenas o backend e a interface; o ambiente completo também precisa do
LocalStack e do pacote da Lambda, configurados no Compose.

O workflow de release é acionado por tags `v*` em commits alcançáveis pela
`main`: ele executa as validações, publica a imagem e cria a GitHub Release.

## Próximos passos

- Avaliar persistência e recuperação dos dados locais.
- Adicionar reprocessamento supervisionado de mensagens da DLQ.
- Fortalecer a idempotência para execuções simultâneas e reentregas.
- Evoluir os contratos de dados, o catálogo e uma camada `curated`.
- Ampliar métricas, rastreabilidade e consultas analíticas.

## Limitações

- A configuração gratuita usada do LocalStack não preservou o estado após
  reiniciar: não use arquivos que precisem ser mantidos.
- O projeto é educacional, sem autenticação, autorização, backup ou controles
  completos de produção. As portas são vinculadas a `127.0.0.1`; não exponha o
  painel na rede nem utilize dados pessoais reais.
- O LocalStack acessa o socket Docker para executar Lambdas, o que concede
  acesso privilegiado ao host.
- Erros de infraestrutura são reenviados pela SQS e, após três recebimentos,
  encaminhados para a DLQ. O estado pode permanecer `tentando_novamente` após
  o envio à DLQ; investigue a fila e os logs.
- Antes de migrar para AWS, revise IAM, criptografia, observabilidade, custos,
  acesso, retenção e recuperação.

## Utilização de IA

Um assistente de IA foi utilizado como apoio na análise, implementação,
documentação e elaboração de testes deste projeto, a partir das orientações
fornecidas durante o desenvolvimento. As sugestões e alterações devem ser
revisadas e validadas por pessoas responsáveis antes de uso em produção.
