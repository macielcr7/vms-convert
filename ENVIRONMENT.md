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
| `DATABASE_GRPC_RPC_TIMEOUT` | Opcional | `5s` | Limite por chamada ao Database dentro do prazo da entrega. |
| `RABBITMQ_URL` | Obrigatória | vazio | Broker de onde o worker consome `vms.convert`. |
| `RABBITMQ_RECONNECT_DELAY` | Opcional | `2s` | Backoff entre tentativas de reconectar ao RabbitMQ. |
| `RABBITMQ_DIAL_TIMEOUT` | Opcional | `5s` | Limite de TCP, handshake e preparação da sessão. |
| `RABBITMQ_RETRY_MAX` | Opcional | `5` | Máximo de republicações diferidas da entrega. |
| `RABBITMQ_RETRY_DELAY` | Opcional | `15s` | Tempo de espera na fila de retentativa. |
| `RABBITMQ_PREFETCH` | Opcional | `1` | Entregas que o broker pode reservar por consumidor, de 1 a 64. Cada worker processa uma entrega por vez. |

## Media Storage

| Variável | Status | Default | Descrição |
| --- | --- | --- | --- |
| `MEDIA_STORAGE_DRIVER` | Opcional | `local` | Backend de mídia: `local` ou `s3`. |
| `MEDIA_BASE_PATH` | Obrigatória lógica | `/data/media` | Raiz local de mídia quando o backend é `local`. |
| `MEDIA_BUCKET` | Condicional | vazio | Bucket remoto usado quando `MEDIA_STORAGE_DRIVER=s3`. |
| `MEDIA_PREFIX` | Opcional | vazio | Prefixo lógico dentro do bucket remoto. |
| `MEDIA_WORKDIR` | Opcional | `/tmp/vms-convert` | Diretório de staging local para o fluxo `s3`. |
| `MEDIA_MAX_INPUT_BYTES` | Opcional | `2147483648` | Teto do bruto por mídia. |
| `MEDIA_MAX_OUTPUT_BYTES` | Opcional | `2147483648` | Teto do MP4 e de cópias usadas pela conversão. |
| `MEDIA_MAX_JOB_BYTES` | Opcional | `4294967296` | Orçamento por trabalho em staging. |
| `MEDIA_MAX_POD_BYTES` | Opcional | `8589934592` | Orçamento reservado de staging por volume do worker. |
| `MEDIA_OPERATION_TIMEOUT` | Opcional | `2m` | Limite por operação S3 dentro do prazo da entrega. |
| `MEDIA_S3_MULTIPART_PART_SIZE_BYTES` | Opcional | `5242880` | Tamanho inicial das partes S3 em bytes, de 5 a 64 MiB. |
| `MEDIA_S3_MULTIPART_CONCURRENCY` | Opcional | `2` | Partes em paralelo por transferência S3, de 1 a 8. |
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
| `CONVERT_TIMEOUT` | Opcional | `2m` | Prazo de FFmpeg e inspeção dentro da entrega. |
| `CONVERT_JOB_TIMEOUT` | Opcional | `5m` | Prazo total, limitado a 14 minutos para preservar o lease de 15 minutos no Database. |
| `CONVERT_FINALIZATION_TIMEOUT` | Opcional | `5s` | Janela reservada dentro do prazo total para resolver o estado persistido. |
| `CONVERT_RETRY_MAX` | Opcional | `3` | Máximo de tentativas locais antes de falha terminal. |
| `CONVERT_RETRY_DELAY` | Opcional | `250ms` | Delay entre tentativas locais da mesma mensagem. |
| `DEPS_TIMEOUT` | Opcional | `250ms` | Timeout das checagens de dependência usadas no `readyz`. |
| `SHUTDOWN_TIMEOUT` | Opcional | `10s` | Janela de shutdown gracioso do worker. |

## Notas operacionais

- Configure o mesmo armazenamento nos processos que produzem as gravações e nos que consomem os arquivos convertidos. O Compose monta um volume local em `/data/media`.
- No modo local, o staging da saída fica no volume de mídia para publicar por rename. No modo S3, dimensione o volume de staging, o orçamento do worker e o limite de armazenamento efêmero em conjunto.
- A cópia S3 feita pelo worker usa partes de até 16 MiB com até duas partes em paralelo. Os limites de mídia e o prazo da operação também se aplicam à cópia.
- Em ambientes sem `ffmpeg`/`ffprobe` no `PATH`, aponte `FFMPEG_BIN` e `FFPROBE_BIN` para o caminho absoluto do binário.
