# Configuração do vms-convert

Este documento descreve as variáveis de ambiente do `vms-convert` com base no loader real em `internal/config/config.go` e no bootstrap atual do worker.

## Docker Compose

Configure o MySQL e o RabbitMQ em `.env` a partir do [arquivo de exemplo](.env.example). O [Compose](compose.yaml) inicia o worker e usa o contexto de build da versão pública do Database. As opções adicionais do worker podem ser passadas por `.env.runtime`. O Compose publica as portas em loopback.

## Regras rápidas

- Informe `RABBITMQ_URL` para inicializar o worker. Ajuste `DATABASE_GRPC_ADDR` se o Database estiver fora da rede Compose.
- Quando `MEDIA_STORAGE_DRIVER=s3`, o worker usa `MEDIA_WORKDIR` para staging local antes do upload.
- Quando `OTEL_ENABLED=true`, a SDK Go também passa a respeitar `OTEL_EXPORTER_OTLP_*`.

## Core Runtime

| Variável | Status | Default | Descrição |
| --- | --- | --- | --- |
| `PORT` | Opcional | `8090` | Porta HTTP de `healthz`, `readyz` e `metrics`. |
| `LOG_LEVEL` | Opcional | `info` | Nível de log do worker. |
| `OTEL_ENABLED` | Opcional | `false` | Liga tracing OpenTelemetry. |
| `DATABASE_GRPC_ADDR` | Obrigatória lógica | `vms-database:50051` | Endereço gRPC do `vms-database`. |
| `DATABASE_GRPC_DIAL_TIMEOUT` | Opcional | `5s` | Timeout de conexão com o banco via gRPC. |
| `RABBITMQ_URL` | Obrigatória | vazio | Broker de onde o worker consome `vms.convert`. |
| `RABBITMQ_RECONNECT_DELAY` | Opcional | `2s` | Backoff entre tentativas de reconectar ao RabbitMQ. |
| `RABBITMQ_PREFETCH` | Opcional | `1` | Prefetch do consumer RabbitMQ. |

## Media Storage

| Variável | Status | Default | Descrição |
| --- | --- | --- | --- |
| `MEDIA_STORAGE_DRIVER` | Opcional | `local` | Backend de mídia: `local` ou `s3`. |
| `MEDIA_BASE_PATH` | Obrigatória lógica | `/data/media` | Raiz local de mídia quando o backend é `local`. |
| `MEDIA_BUCKET` | Condicional | vazio | Bucket remoto usado quando `MEDIA_STORAGE_DRIVER=s3`. |
| `MEDIA_PREFIX` | Opcional | vazio | Prefixo lógico dentro do bucket remoto. |
| `MEDIA_WORKDIR` | Opcional | `/tmp/vms-convert` | Diretório de staging local para o fluxo `s3`. |
| `AWS_REGION` | Opcional | vazio | Região usada pelo cliente AWS/object storage. |
| `AWS_DEFAULT_REGION` | Opcional | vazio | Região fallback para libs/ferramentas AWS. |
| `AWS_S3_ENDPOINT` | Opcional | vazio | Endpoint de S3 compatível. |
| `AWS_S3_FORCE_PATH_STYLE` | Opcional | `false` | Força path-style para S3 compatível/MinIO. |
| `AWS_ACCESS_KEY_ID` | Opcional | vazio | Access key do storage remoto. |
| `AWS_SECRET_ACCESS_KEY` | Opcional | vazio | Secret key do storage remoto. |
| `AWS_SESSION_TOKEN` | Opcional | vazio | Token temporário de sessão para S3. |

## Conversion Tooling And Lifecycle

| Variável | Status | Default | Descrição |
| --- | --- | --- | --- |
| `FFMPEG_BIN` | Opcional | `ffmpeg` | Binário usado para remux `.dav -> .mp4`. |
| `FFPROBE_BIN` | Opcional | `ffprobe` | Binário usado para inspeção de mídia. |
| `CONVERT_TIMEOUT` | Opcional | `2m` | Timeout por job de conversão. |
| `CONVERT_RETRY_MAX` | Opcional | `3` | Máximo de tentativas locais antes de falha terminal. |
| `CONVERT_RETRY_DELAY` | Opcional | `250ms` | Delay entre tentativas locais da mesma mensagem. |
| `DEPS_TIMEOUT` | Opcional | `250ms` | Timeout das checagens de dependência usadas no `readyz`. |
| `SHUTDOWN_TIMEOUT` | Opcional | `10s` | Janela de shutdown gracioso do worker. |

## Notas operacionais

- Configure o mesmo armazenamento nos processos que produzem as gravações e nos que consomem os arquivos convertidos. O Compose monta um volume local em `/data/media`.
- Em ambientes sem `ffmpeg`/`ffprobe` no `PATH`, aponte `FFMPEG_BIN` e `FFPROBE_BIN` para o caminho absoluto do binário.
