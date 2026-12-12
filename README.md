# vms-convert

Worker em Go que consome tarefas no RabbitMQ e reempacota gravações e replays em MP4 com FFmpeg. O worker consulta o Database via gRPC, verifica se a captura terminou e registra o caminho e os metadados do arquivo convertido. Os contratos vêm de [vms-proto-go v0.2.0](https://github.com/macielcr7/vms-proto-go/tree/v0.2.0).

## Execução local

Requer Docker com Compose. O ambiente local inclui RabbitMQ, MySQL e o [vms-database v0.2.0](https://github.com/macielcr7/vms-database/tree/v0.2.0) com suas migrations. Aplique as migrations do Database antes de iniciar o worker atualizado.

1. Copie o [arquivo de exemplo](.env.example) para `.env`.
2. Defina as senhas do MySQL e do RabbitMQ e preencha `MYSQL_DSN`, `MIGRATION_DATABASE_URL` e `RABBITMQ_URL` com as credenciais correspondentes.
3. Inicie a stack e consulte a prontidão do worker.

```sh
docker compose up --build -d
curl --fail http://127.0.0.1:8090/readyz
```

O Compose de demonstração publica as portas em loopback e monta o volume local em `/data/media`. Para outras implantações, consulte [as variáveis de ambiente](ENVIRONMENT.md) para configurar conexões, FFmpeg e armazenamento local ou S3.

## Integração

O worker declara o exchange e a fila `vms.convert` e consome as chaves `convert.recording` e `convert.replay`. Cada mensagem contém `job_id`, `media_type`, `media_id`, `source_file_path`, `target_file_path` e `requested_at` em RFC3339. `source_frame_rate` é opcional.

Cada tentativa grava em um caminho por geração. O worker valida o contêiner MP4, a duração e os pacotes de vídeo no staging antes de publicar a saída e registrar seu caminho no Database. Se o MP4 registrado estiver ausente ou inválido na retomada da limpeza, preserva o original e registra um alerta para reparo.

O worker usa entregas diferidas e limitadas no RabbitMQ, com prefetch padrão de 1. As métricas em `/metrics` incluem idade das entregas, duração das etapas, bytes reservados em staging e, quando disponíveis, CPU e memória do cgroup.

## Validação

Os testes Go usam Go 1.25 ou superior em Linux ou WSL. O smoke usa Bash, Docker Compose, Git, curl e jq.

```sh
go test ./...
go test -race ./...
go vet ./...
bash scripts/smoke-convert.sh
```

O smoke cria uma stack descartável, envia uma tarefa pelo RabbitMQ, inspeciona o MP4 gerado pelo FFmpeg e confere os metadados no MySQL. Também exercita uma mensagem recebida durante a captura, a remoção do original e a entrega repetida da tarefa. Use `VMS_DATABASE_BUILD_CONTEXT` para testar um checkout do Database antes da publicação.
