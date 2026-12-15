# Data Lake Lab

[![CI](https://github.com/JTBCode86/data-lake-localstack-demo/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/JTBCode86/data-lake-localstack-demo/actions/workflows/ci.yml)
[![Cobertura Python mínima de 95%](https://img.shields.io/badge/cobertura_Python-m%C3%ADnimo%2095%25-2ea44f)](https://github.com/JTBCode86/data-lake-localstack-demo/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/JTBCode86/data-lake-localstack-demo?label=release)](https://github.com/JTBCode86/data-lake-localstack-demo/releases)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![LocalStack 3.8.1](https://img.shields.io/badge/LocalStack-3.8.1-5433FF)
![Parquet](https://img.shields.io/badge/formato-Parquet-50ABF1)
![SQLite](https://img.shields.io/badge/estado-SQLite-003B57?logo=sqlite)
![FastAPI](https://img.shields.io/badge/API-FastAPI-009688?logo=fastapi&logoColor=white)
[![GHCR](https://img.shields.io/badge/package-GHCR-2496ED?logo=docker&logoColor=white)](https://github.com/users/JTBCode86/packages/container/package/data-lake-localstack-demo)

## 📌 Descrição

Um laboratório local e didático para acompanhar a ingestão de dados orientada
a eventos. A interface recebe CSVs fictícios de clientes e pedidos, acompanha
ingestões e apresenta indicadores de vendas. O LocalStack simula os serviços
AWS; o projeto não cria recursos em uma conta AWS.

O pipeline valida os arquivos, gera Parquet e relaciona os pedidos aos clientes
na camada `curated`. O SQLite preserva originais, resultados e histórico em um
volume local; o DuckDB consulta os dados para alimentar o painel.

## 🏗️ Arquitetura

![Animação ilustrativa: registro no SQLite, processamento bem-sucedido, mensagem na DLQ após tentativas malsucedidas e linhas inválidas ou pedidos conflitantes na quarentena.](docs/images/arquitetura-v3.gif)

O fluxo acima é **ilustrativo**: os caminhos de DLQ e quarentena são
alternativos e a animação não representa o estado de uma ingestão específica.
Os estados reais aparecem no painel.

```mermaid
flowchart LR
    U[Painel web] --> API[FastAPI]
    API -->|Originais, estado e resultados| DB[(SQLite em volume)]
    API -->|Espelha CSV| RAW[(S3 raw)]
    RAW -->|ObjectCreated| Q[SQS]
    Q -->|Evento| L[Lambda]
    Q -->|Após tentativas| DLQ[Fila de falhas]
    L -->|Verifica arquivo e encaminha| API
    API -->|Processed e curated em Parquet| OUT[(S3 processed)]
    API -->|Linhas inválidas| QUAR[Quarentena no S3]
    DB -->|Curated| DUCK[Consultas DuckDB]
    DUCK -->|Indicadores| U
```

1. A API registra a ingestão e o CSV no SQLite e espelha o original em `lake-raw`.
2. O S3 envia um evento à SQS; a fila aciona a Lambda de forma assíncrona.
3. A Lambda lê o objeto e envia ao backend sua localização e seu SHA-256. O
   backend confere o original persistido, valida o CSV e aplica os dados em
   transação no SQLite. Reentregas de uma ingestão já aplicada não a reaplicam.
4. O backend gera Parquet por ingestão e uma visão `curated` de pedidos com
   clientes. Ele espelha resultados, quarentena e estados em `lake-processed`.
   O painel consulta o Parquet `curated` com DuckDB para exibir os indicadores.

Quando o LocalStack perde seu estado, a próxima consulta de saúde ou filas, ou
um novo envio, restaura os arquivos do SQLite para o S3 simulado. Ingestões em
andamento passam a `interrompido` e podem ser reenviadas manualmente pelo
histórico. Ao reiniciar o backend, ingestões abertas também são interrompidas e
o espelho é reconciliado na próxima verificação. As filas SQS em si **não** são
persistidas.

Uploads diretos em `lake-raw` fora do painel continuam gerando metadados do
evento em `lake-processed/events/`, mas não iniciam a transformação vinculada
a uma ingestão do painel.

## ⚖️ Trade-offs de arquitetura

| Escolha | Benefício | Contrapartida |
| --- | --- | --- |
| LocalStack em vez de AWS | Executa localmente, sem conta AWS. | Não reproduz todas as características dos serviços reais; as filas são efêmeras. |
| S3 → SQS → Lambda → backend | Demonstra eventos e desacoplamento. | A transformação ocorre no backend, não na Lambda; reentregas exigem idempotência. |
| SQLite como fonte durável | Transações protegem a aplicação dos dados e o histórico sobrevive a reinícios. | Projetado para uma única instância local; o volume não é um backup. |
| CSV com esquemas fixos | Facilita demonstrar validação e quarentena. | Aceita apenas os contratos de clientes e pedidos abaixo. |
| DuckDB e Parquet | Permite consultas analíticas locais em formato colunar. | A camada `curated` é regenerada a cada ingestão e não é distribuída. |
| Contratos versionados | Identifica as regras aplicadas a cada novo envio. | Novas versões exigem manter o validador anterior para reprocessar históricos. |

## 🎬 GIFs - Demo

![Demonstração real: contratos, indicadores de qualidade e linha do tempo de uma ingestão.](docs/images/demo.gif)

A demonstração usa dados fictícios realmente processados no ambiente local.
O fluxo animado no painel é conceitual.

## 🚀 Como executar

### 📋 Pré-requisitos

- Docker Desktop em execução.
- Docker Compose v2 (`docker compose`).

### ▶️ Iniciar o ambiente

Na raiz do projeto:

```powershell
docker compose up --build -d
docker compose logs -f localstack
```

Na primeira execução, aguarde o download das imagens e a mensagem
`Data lake local inicializado`. Na configuração padrão, acesse
<http://localhost:8000> e clique em **Painel** no canto superior direito.
Os cartões **Vendas em perspectiva** e **Saúde das ingestões** aparecem abaixo
do formulário; envie clientes e pedidos para preencher os indicadores. A
documentação da API está em <http://localhost:8000/docs>.

Confira os contêineres com `docker compose ps -a`. Na configuração padrão, com
o projeto Compose chamado `datalake`, os nomes e estados esperados são:

| Contêiner | Estado esperado |
| --- | --- |
| `datalake-backend-1` | Em execução; disponibiliza o painel na porta 8000. |
| `datalake-localstack-1` | Em execução, com estado `healthy`. |
| `datalake-lambda-package-1` | Finalizado com código `0` após gerar o pacote da Lambda. |

O prefixo dos nomes depende do nome do projeto Compose, normalmente o nome da
pasta, e pode ser alterado com `-p` ou `COMPOSE_PROJECT_NAME`.

### 📤 Enviar dados

No painel, escolha o tipo de dados, selecione
[clientes.csv](examples/clientes.csv) ou [pedidos.csv](examples/pedidos.csv) e
clique em **Enviar arquivo**. Ambos devem estar em UTF-8 e ter entre 1 byte e
10 MiB. As colunas devem estar exatamente na ordem indicada:

| Tipo | Colunas | Regras |
| --- | --- | --- |
| Clientes v1.0.0 | `id,nome,cidade` | `id` inteiro positivo de até 64 bits; nome e cidade não vazios. Um cliente com o mesmo ID atualiza seus dados. |
| Pedidos v1.0.0 | `id,cliente_id,data,valor` | IDs inteiros positivos de até 64 bits; data `AAAA-MM-DD`; valor positivo com ponto decimal e até duas casas, limitado a `9999999999999999.99`. |

O exemplo de pedidos inclui o cliente `3`, ainda não presente no exemplo de
clientes: seu pedido fica pendente e entra na `curated` quando esse cliente for
enviado. Pedidos com o mesmo ID e conteúdo idêntico são ignorados; dados
divergentes para o mesmo ID são registrados na quarentena. A contagem de linhas
válidas não inclui duplicados ignorados.

Os resultados ficam em `lake-processed/processed/clientes/` e
`lake-processed/processed/pedidos/`; a visão relacionada fica em
`lake-processed/curated/pedidos.parquet`. A quarentena registra número da linha
e motivo em `lake-processed/quarantine/`. O painel mostra até 20 erros e até
20 linhas na prévia. Cabeçalho ou codificação inválidos marcam a ingestão como
falha; o original permanece no SQLite para investigação.

O endpoint `/api/contracts` apresenta as versões e regras atuais. Novas
ingestões registram a versão aplicada; ingestões anteriores à introdução desse
campo continuam usando as regras compatíveis da versão 1.0.0. Uma versão não
reconhecida falha explicitamente.

### 📊 Qualidade e observabilidade

O painel apresenta linhas válidas e inválidas, duplicados, taxa de validade,
tempo médio de processamento e ingestões atualmente com falha ou interrompidas.
A última contagem inclui os estados `falhou`, `na_dlq` e `interrompido`.
A taxa é `válidas / (válidas + inválidas)` e não inclui duplicados; arquivos
com cabeçalho ou codificação inválidos não têm contagem de linhas. O tempo
médio considera apenas ingestões com término registrado: vai do início do
processamento até o término, incluindo interrupções posteriores ao início,
mas não o tempo inicial na fila.

Em **Ver detalhes**, a linha do tempo reúne transições de estado e falhas
registradas. Ingestões anteriores a esta funcionalidade não têm eventos
retroativos nem tempo calculado; indicadores sem dados são exibidos como `—`.

### 🧪 Testar e investigar

Para executar os testes Python no Windows:

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements-test.txt
.\.venv\Scripts\python -m pytest -q --cov
```

O relatório mede cobertura de linhas do código Python do backend, pipeline e
Lambda. A CI exige **mínimo de 95% agregado**; o JavaScript do frontend não
integra esse percentual. O selo indica a meta exigida, não uma medição ao vivo;
o valor apurado aparece nos logs de `Tests`. A CI também inicia o Compose e
testa ingestões, duplicados, backup e recuperação após reinícios. Os testes de
interface usam Chromium com respostas controladas para validar envio,
indicadores e reprocessamento; os testes de integração exercitam o backend e o
LocalStack reais. Com o ambiente em execução, para rodar os testes de interface:

```powershell
.\.venv\Scripts\python -m pip install -r requirements-browser.txt
.\.venv\Scripts\python -m playwright install chromium
.\.venv\Scripts\python -m pytest -q tests\browser\dashboard.py
```

Para consultar logs e filas:

```powershell
docker compose logs localstack
docker compose logs backend
docker compose exec localstack awslocal sqs list-queues
```

Investigue a causa antes de reenviar. **Reprocessar uma falha** move uma
mensagem disponível da DLQ para a fila principal. Após perda da fila ou
interrupção, use **Reprocessar** na ingestão correspondente do histórico; o
original persistido é reenviado. As tentativas e interrupções ficam nos detalhes
da ingestão. Se o envio funcionar, mas a exclusão da mensagem na DLQ falhar,
ela poderá ser entregue novamente. A aplicação evita reaplicar os dados.

Para encerrar:

```powershell
docker compose down
```

O volume `lake-data` permanece após `down`. **`docker compose down -v` remove
o volume e todos os dados persistidos.** Faça backup antes de removê-lo.

### 💾 Backup e restauração manuais

O backup contém os dados originais e históricos em texto claro. Guarde-o em
local seguro e faça uma cópia fora do disco da aplicação. Os comandos abaixo
usam PowerShell na raiz do projeto; escolha um nome de arquivo que ainda não
exista. O backup usa a API de backup do SQLite e pode ser feito com o backend
em execução:

```powershell
New-Item -ItemType Directory -Force .\backups
docker compose run --rm --no-deps --volume "${PWD}\backups:/backup" --entrypoint python backend -m backend.backup backup /backup/lake-backup.sqlite
```

Para restaurar, **pare o backend e o LocalStack antes de substituir o banco**.
A restauração sobrescreve o estado atual pelo conteúdo do backup; faça antes
outro backup se precisar preservá-lo. Reiniciar o LocalStack gratuito pode
descartar mensagens em filas e uploads externos:

```powershell
docker compose stop backend localstack
docker compose run --rm --no-deps --volume "${PWD}\backups:/backup" --entrypoint python backend -m backend.backup restore /backup/lake-backup.sqlite --backend-stopped
docker compose start localstack backend
```

Se a restauração falhar, investigue antes de iniciar os serviços. O comando
valida o backup e troca o banco somente após prepará-lo; recusa arquivos
auxiliares SQLite pendentes. Ao iniciar, a geração do espelho muda e os dados
persistidos são reconciliados com o S3. O espelho não remove objetos avulsos
que já existam no S3; o procedimento não recupera mensagens arbitrárias da fila.

### ☁️ Caminho para AWS

Este é um plano, não uma implantação pronta: o projeto usa endpoints locais,
SQLite e acesso interno ao backend, que precisam ser adaptados antes da migração.
Uma arquitetura possível:

| No laboratório | Possível evolução na AWS |
| --- | --- |
| LocalStack S3 | Buckets S3 separados para raw, processed, curated e quarentena, com versionamento, retenção e criptografia. |
| SQS e Lambda locais | SQS com DLQ e Lambda com permissões mínimas, limites e alarmes. |
| Backend e SQLite local | Backend em ECS/Fargate e banco transacional gerenciado, como Aurora PostgreSQL, redesenhando transações e idempotência. |
| DuckDB local | Glue Data Catalog e Athena para consultas sobre Parquet no S3, avaliando particionamento e custo. |
| Histórico e logs locais | CloudWatch para logs, métricas e alarmes, com correlação por ID de ingestão. |

Antes de executar, defina autenticação e autorização, IAM de menor privilégio,
isolamento de rede, TLS, criptografia com KMS, retenção, backups e recuperação.
Estime custos de armazenamento, requisições, processamento, banco, logs e rede
na região escolhida com a calculadora da AWS; configure orçamentos e alertas.
Valide as escolhas e limites em uma conta de teste antes de qualquer produção.
Nenhum recurso AWS é criado por este repositório.

### 📦 Release e imagem

As [releases](https://github.com/JTBCode86/data-lake-localstack-demo/releases)
publicam imagens `ghcr.io/jtbcode86/data-lake-localstack-demo` no GHCR. A imagem
contém o backend, a interface e o processamento; o ambiente completo também
precisa do LocalStack, da Lambda e do volume SQLite configurados no Compose.

O workflow de release é acionado por tags `v*` em commits alcançáveis pela
`main`: ele executa as validações, publica a imagem e cria a GitHub Release.

## 🧭 Próximos passos

- Avaliar processamento incremental da camada `curated`.
- Avaliar métricas externas, alertas e monitoramento distribuído.

## ⚠️ Limitações

- O volume SQLite é a fonte durável local; sua exclusão ou corrupção implica
  perda de dados desde o último backup. Não há backup automático nem replicação.
- A edição gratuita do LocalStack usada não preserva as filas após reinício.
  O SQLite permite recuperar ingestões do painel, não mensagens arbitrárias nem
  uploads externos. A restauração do S3 detecta perda da instância, não a
  exclusão isolada de objetos.
- A implementação é para uma instância do backend. O SQLite e a regeneração
  integral da `curated` não foram projetados para grandes volumes ou escala
  distribuída. O espelhamento em S3 é assíncrono em relação à transação SQLite:
  uma falha pode deixar resultados aplicados no banco aguardando reprocessamento
  do espelho.
- O projeto é educacional, sem autenticação, autorização ou controles
  completos de produção. As portas são vinculadas a `127.0.0.1`; não exponha o
  painel na rede nem utilize dados pessoais reais.
- O LocalStack acessa o socket Docker para executar Lambdas, o que concede
  acesso privilegiado ao host.
- Erros de infraestrutura são reenviados pela SQS e podem chegar à DLQ após
  três recebimentos. O estado terminal depende de o backend conseguir registrar
  a tentativa; se ele estiver indisponível, a retomada marca o trabalho aberto
  como interrompido. Consulte também os logs.
- Antes de migrar para AWS, revise IAM, criptografia, observabilidade, custos,
  acesso, retenção e recuperação.

## 🤖 Utilização de IA

Um assistente de IA foi utilizado como apoio na análise, implementação,
documentação e elaboração de testes deste projeto, a partir das orientações
fornecidas durante o desenvolvimento. As sugestões e alterações devem ser
revisadas e validadas por pessoas responsáveis antes de uso em produção.
