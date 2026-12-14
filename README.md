# Data Lake local com LocalStack

Demonstração didática de ingestão de arquivos, processamento assíncrono e
armazenamento de dados em camadas. Tudo é executado localmente; não cria recursos
em uma conta AWS.

```text
Navegador → FastAPI → S3 raw → SQS → Lambda → S3 processed (Parquet)
                                          └→ quarentena (linhas inválidas)
                             └→ DLQ (falhas após tentativas)
```

O painel envia um CSV, acompanha a ingestão, mostra uma prévia e consulta a
quantidade aproximada de mensagens nas filas. Os dados originais, o resultado,
os metadados e o estado de cada ingestão ficam no S3 simulado. O processamento
usa Python e DuckDB; os serviços AWS são simulados pelo LocalStack.

## Iniciar

Pré-requisitos: Docker Desktop em execução e Docker Compose v2.

```powershell
docker compose up --build -d
docker compose logs -f localstack
```

Na primeira execução, aguarde o download das imagens e a mensagem
`Data lake local inicializado`. Acesse <http://localhost:8000>: a aba **Sobre**
apresenta o projeto e a aba **Painel** mostra o fluxo animado e as ingestões.
A API também possui documentação interativa em <http://localhost:8000/docs>.

Envie [clientes.csv](examples/clientes.csv) no painel. O arquivo deve ser UTF-8,
ter no máximo 10 MiB e possuir exatamente as colunas `id,nome,cidade`, nessa
ordem. O ID deve ser um inteiro positivo de até 64 bits; nome e cidade devem
estar preenchidos.

- Linhas válidas são gravadas em Parquet no prefixo `processed/clientes/` do
  bucket `lake-processed`.
- Linhas inválidas são registradas em `quarantine/`; o painel exibe até 20
  erros e a prévia de até 20 linhas válidas.
- Arquivos com cabeçalho ou codificação inválidos são marcados como falhos.
- Erros de infraestrutura são reenviados pela SQS e, após três recebimentos,
  encaminhados para a DLQ. O estado pode permanecer `tentando_novamente` após
  o envio à DLQ; consulte o contador da DLQ e os logs para investigação.
- Reentregas de uma ingestão já concluída não geram uma nova saída. Cada upload
  recebe um identificador próprio.

Uploads diretos em `lake-raw`, fora do painel, continuam produzindo os
metadados de evento originais em `events/`, mas não iniciam a transformação
associada a uma ingestão do painel.

```powershell
docker compose exec localstack awslocal s3 cp /opt/examples/clientes.csv s3://lake-raw/clientes.csv
docker compose exec localstack awslocal s3 cp s3://lake-processed/events/lake-raw/clientes.csv.json -
```

Para encerrar:

```powershell
docker compose down
```

Nesta configuração gratuita do LocalStack, o estado é temporário: buckets,
ingestões e arquivos são recriados ou perdidos ao reiniciar o serviço. Não use
dados que precisem ser preservados.

## Testes

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements-test.txt
.\.venv\Scripts\python -m pytest -q
```

A CI também inicia o Compose e testa o envio, processamento e consulta da
prévia. Para investigar falhas locais:

```powershell
docker compose logs localstack
docker compose logs backend
docker compose exec localstack awslocal sqs list-queues
```

## CI, release e package

O workflow de CI executa testes e integração nos pull requests para `main`. O
workflow de release é acionado por uma tag `v*` que aponte para um commit
alcançável pela `main`; ele repete as validações, publica a imagem do backend no
GHCR e cria a GitHub Release. A imagem contém apenas o backend e a interface;
o ambiente completo ainda requer o Compose, o LocalStack e o pacote da Lambda.

Após merge e CI aprovada, uma pessoa autorizada pode publicar, por exemplo:

```powershell
git tag v0.1.0
git push origin v0.1.0
```

O package pode precisar ter sua visibilidade alterada para pública nas
configurações do GitHub Packages após a primeira publicação. A proteção da
`main` deve exigir pull request e os checks `Tests` e `Integration`; workflows
no repositório, por si só, não configuram proteção de branch.

## Limites de segurança e operação

Este é um projeto local e educacional: não possui autenticação, autorização,
retenção, catálogo, monitoramento completo ou garantias de produção. As portas
são vinculadas a `127.0.0.1`; não exponha o painel na rede. O LocalStack acessa
o socket Docker para executar Lambdas, o que concede acesso privilegiado ao
host. Não utilize dados pessoais reais na demonstração. Antes de migrar para
AWS, revise IAM, criptografia, observabilidade, custos, acesso e recuperação.
