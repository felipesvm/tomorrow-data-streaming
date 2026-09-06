# 🌦️ Weather Data Pipeline — AWS (Real-Time + Batch)

Pipeline de engenharia de dados na AWS que ingere dados de clima da **[Tomorrow.io API](https://docs.tomorrow.io/reference/welcome)** em tempo real (Kinesis + alertas SNS) e também em lote, deixando-os disponíveis para consulta analítica no **Amazon Athena**.

## 📌 Visão Geral

O projeto tem dois fluxos principais, ambos alimentados pelo mesmo producer:

1. **Real-time**: um Lambda busca o clima atual na Tomorrow.io e publica no Kinesis. Um segundo Lambda lê o stream e, se algum limiar (chuva, vento, rajada) for ultrapassado, dispara um alerta via SNS (SMS/Email).
2. **Batch**: um terceiro Lambda grava cada evento do stream no S3 (camada *raw*). Um Glue Crawler cataloga os dados, um Glue Job os achata e converte para Parquet particionado (camada *gold*), e um segundo Crawler cataloga o resultado para consulta no Athena.

## 🏗️ Arquitetura

![Arquitetura do Pipeline](docs/architecture.png)

```
Tomorrow.io API → Lambda (producer) → Kinesis Data Streams
                                            │
                    ┌───────────────────────┼────────────────────────┐
                    ▼                                                ▼
        Lambda (consumer_realtime)                       Lambda (consumer_batch)
                    │                                                │
                    ▼                                                ▼
            Amazon SNS → SMS / Email                        S3 (raw, particionado)
                                                                       │
                                                                       ▼
                                                              Glue Crawler (raw_crawler)
                                                                       │
                                                                       ▼
                                                              Glue Data Catalog
                                                                       │
                                                                       ▼
                                                        Glue Job (weather_job) → S3 (gold, Parquet)
                                                                       │
                                                                       ▼
                                                              Glue Crawler (gold_crawler)
                                                                       │
                                                                       ▼
                                                        Glue Data Catalog → Amazon Athena
```

O Lambda `producer` é acionado periodicamente (ex.: EventBridge Schedule) e monitorado via CloudWatch.

## 🧰 Tecnologias

| Categoria | Serviço/Ferramenta |
|---|---|
| Fonte de dados | [Tomorrow.io Weather API](https://docs.tomorrow.io/reference/welcome) |
| Ingestão | AWS Lambda (Python 3.x) |
| Streaming | Amazon Kinesis Data Streams |
| Armazenamento | Amazon S3 (raw / gold) |
| Catalogação | AWS Glue Data Catalog + Crawlers |
| Transformação | AWS Glue Job (PySpark) |
| Consulta | Amazon Athena |
| Notificação | Amazon SNS (SMS / Email) |
| Monitoramento | Amazon CloudWatch |
| Segurança/Acesso | AWS IAM Roles |

## 📁 Estrutura do Repositório

```
.
├── README.md
├── .env.example              # variáveis de ambiente necessárias (sem valores reais)
├── .gitignore
├── docs/
│   └── architecture.png
├── infra/
│   └── build_producer_zip.sh # empacota o Lambda producer (só as deps externas)
└── src/
    ├── producer/
    │   ├── lambda_function.py
    │   └── requirements.txt
    ├── consumer_realtime/
    │   └── lambda_function.py
    ├── consumer_batch/
    │   └── lambda_function.py
    └── glue/
        └── weather_job.py
```

## ⚙️ Configuração

Copie `.env.example` para `.env` e preencha com seus valores. Nenhuma credencial ou ARN real deve ser commitada no repositório.

### Producer (`src/producer`)
| Variável | Obrigatória | Descrição |
|---|---|---|
| `TOMORROW_API_KEY` | ✅ | Chave da API da Tomorrow.io |
| `LATITUDE` / `LONGITUDE` | não (default configurado) | Coordenadas do ponto monitorado |
| `STREAM_NAME` | não (default `broker`) | Nome do Kinesis Data Stream |

### Consumer Realtime (`src/consumer_realtime`)
| Variável | Obrigatória | Descrição |
|---|---|---|
| `SNS_TOPIC_ARN` | ✅ | ARN do tópico SNS de alerta |
| `PRECIPITATION_PROBABILITY`, `WIND_SPEED`, `WIND_GUST`, `RAIN_INTENSITY` | não (default `10`) | Limiares que disparam o alerta |

### Consumer Batch (`src/consumer_batch`)
| Variável | Obrigatória | Descrição |
|---|---|---|
| `BUCKET_NAME` | ✅ | Bucket S3 da camada raw |

### Glue Job `weather_job` (`src/glue/weather_job.py`)
Parâmetros passados via `--arg` na definição do job (não são variáveis de ambiente):
- `--INPUT_DATABASE`: banco de dados no Glue Catalog (camada raw)
- `--OUTPUT_PATH`: caminho S3 de destino, ex. `s3://meu-bucket/gold/`

## 🚀 Deploy

### Lambda `producer`
O Lambda usa a lib externa `requests` (não incluída no runtime do AWS Lambda). Para gerar o `.zip` de deploy corretamente — **sem** empacotar boto3/botocore, que já vêm no runtime:

```bash
./infra/build_producer_zip.sh
# gera dist/lambda_function_producer.zip
aws lambda update-function-code \
  --function-name producer \
  --zip-file fileb://dist/lambda_function_producer.zip
```

### Lambdas `consumer_realtime` e `consumer_batch`
Usam apenas `boto3` (já disponível no runtime), então podem ser publicados direto:

```bash
cd src/consumer_realtime && zip -r ../../dist/consumer_realtime.zip lambda_function.py && cd -
aws lambda update-function-code --function-name consumer --zip-file fileb://dist/consumer_realtime.zip
```

(mesmo padrão para `consumer_batch`)

### Glue Job
Faça upload de `src/glue/weather_job.py` para o bucket de scripts do Glue e aponte o Job para esse caminho, configurando os parâmetros `--INPUT_DATABASE` e `--OUTPUT_PATH`.

## 🔐 IAM Roles

| Role | Usada por | Permissões principais |
|---|---|---|
| `producer_iam` | Lambda `producer` | `kinesis:PutRecord`, CloudWatch Logs |
| `consumer_iam` | Lambda `consumer_realtime` | `kinesis:GetRecords`, `sns:Publish` |
| `consumer_batch_iam` | Lambda `consumer_batch` | `kinesis:GetRecords`, `s3:PutObject` |
| `etl_role` | Glue Job `weather_job` | `glue:GetTables`, leitura/escrita no S3, Glue Catalog |

## 📊 Exemplo de Query no Athena

```sql
SELECT *
FROM gold_weather_table
WHERE year = 2026 AND month = 9
LIMIT 10;
```

## 🛣️ Roadmap / Melhorias Futuras

- [ ] Migrar infraestrutura para código (Terraform ou AWS SAM/CDK)
- [ ] Adicionar testes unitários (mockando eventos do Kinesis e chamadas à API)
- [ ] CI/CD (GitHub Actions) para lint, testes e deploy automático das Lambdas/Glue Job
- [ ] Adicionar retry/backoff nas chamadas à API da Tomorrow.io
- [ ] Documentar o schema completo das tabelas raw e gold
- [ ] Dashboard (QuickSight) sobre os dados do Athena

## 📄 Licença

A definir.
