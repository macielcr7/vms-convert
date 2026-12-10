package config

import "testing"

func TestLoadDefaults(t *testing.T) {
	const broker = "amqp://broker.example.test:5672/"
	t.Setenv("RABBITMQ_URL", "  "+broker+"  ")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() err=%v", err)
	}
	if cfg.DatabaseGRPCAddr == "" {
		t.Fatalf("expected default DatabaseGRPCAddr")
	}
	if cfg.LogLevel == "" {
		t.Fatalf("expected default LogLevel")
	}
	if cfg.RabbitMQURL != broker {
		t.Fatal("expected configured RabbitMQ URL with surrounding spaces removed")
	}
	if cfg.DatabaseGRPCDialTimeout <= 0 {
		t.Fatalf("expected positive DatabaseGRPCDialTimeout")
	}
	if cfg.RabbitMQPrefetch <= 0 {
		t.Fatalf("expected positive RabbitMQPrefetch")
	}
	if cfg.FFmpegBin == "" || cfg.FFprobeBin == "" {
		t.Fatalf("expected ffmpeg binaries defaults")
	}
	if cfg.ConvertTimeout <= 0 {
		t.Fatalf("expected positive ConvertTimeout")
	}
	if cfg.ShutdownTimeout <= 0 {
		t.Fatalf("expected positive ShutdownTimeout")
	}
	if cfg.RabbitMQReconnectDelay <= 0 {
		t.Fatalf("expected positive RabbitMQReconnectDelay")
	}
	if cfg.ConvertRetryDelay <= 0 {
		t.Fatalf("expected positive ConvertRetryDelay")
	}
}

func TestLoadRequiresRabbitMQURL(t *testing.T) {
	t.Setenv("RABBITMQ_URL", " ")
	if _, err := Load(); err == nil {
		t.Fatal("expected a configuration error for a blank RabbitMQ URL")
	}
}
