package rabbitmq

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	usecaseconversion "github.com/macielcr7/vms-convert/internal/application/usecase/media/conversion"
	amqp "github.com/rabbitmq/amqp091-go"
)

const sessionTestWait = 3 * time.Second

func TestRun_CancelsStalledAMQPAndTLSHandshakes(t *testing.T) {
	for _, scheme := range []string{"amqp", "amqps"} {
		t.Run(scheme, func(t *testing.T) {
			listener := listenForHandshake(t)
			worker := NewWorker(Config{
				URL:         scheme + "://" + listener.Addr().String(),
				DialTimeout: 30 * time.Second,
			}, nil)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			done := make(chan error, 1)
			go func() { done <- worker.Run(ctx) }()

			peer := acceptHandshake(t, listener)
			cancel()
			if err := await(t, done); err != nil {
				t.Fatalf("Run() err=%v", err)
			}
			assertPeerClosed(t, peer)
		})
	}
}

func TestRunSession_StalledHandshakeTimesOutAndClosesTransport(t *testing.T) {
	listener := listenForHandshake(t)
	worker := NewWorker(Config{
		URL:         "amqp://" + listener.Addr().String(),
		DialTimeout: 200 * time.Millisecond,
	}, nil)
	done := make(chan error, 1)
	go func() { done <- worker.runSession(context.Background()) }()

	peer := acceptHandshake(t, listener)
	if err := await(t, done); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("runSession() err=%v, want deadline exceeded", err)
	}
	assertPeerClosed(t, peer)
}

func TestConsumeSession_CancelsAndWaitsForInFlightDelivery(t *testing.T) {
	for _, reason := range []string{"shutdown", "connection", "channel", "consumer"} {
		t.Run(reason, func(t *testing.T) {
			processor := newBlockingProcessor(t)
			worker := NewWorker(Config{Processor: processor, Prefetch: 2}, nil)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			connClose := make(chan *amqp.Error, 1)
			channelClose := make(chan *amqp.Error, 1)
			consumerCancel := make(chan string, 1)
			transportClosed := make(chan struct{})
			ack := &fakeAcknowledger{}
			deliveries := make(chan amqp.Delivery, 2)
			deliveries <- amqp.Delivery{Acknowledger: ack, Body: sessionTestJobBody}
			deliveries <- amqp.Delivery{Acknowledger: ack, Body: sessionTestJobBody}
			done := make(chan error, 1)
			go func() {
				done <- worker.consumeSession(ctx, consumerSession{
					deliveries:       deliveries,
					connectionClosed: connClose,
					channelClosed:    channelClose,
					consumerCanceled: consumerCancel,
					closeTransport:   sync.OnceFunc(func() { close(transportClosed) }),
				})
			}()

			await(t, processor.started)
			switch reason {
			case "shutdown":
				cancel()
			case "connection":
				close(connClose)
			case "channel":
				close(channelClose)
			case "consumer":
				consumerCancel <- defaultConsumerTag
			}
			await(t, processor.canceled)
			await(t, transportClosed)
			select {
			case err := <-done:
				t.Fatalf("session returned before processor finished: %v", err)
			default:
			}
			close(processor.release)
			if err := await(t, done); err == nil {
				t.Fatal("expected session termination")
			}
			if ack.acked || ack.nacked || ack.rejected || processor.finalized || len(deliveries) != 1 {
				t.Fatalf("canceled session must leave both deliveries unsettled, got ack=%+v, finalized=%v, remaining=%d", ack, processor.finalized, len(deliveries))
			}
		})
	}
}

func TestConsumeSession_ReturnsFatalErrorAfterDrainDeadline(t *testing.T) {
	processor := newBlockingProcessor(t)
	worker := NewWorker(Config{
		Processor:    processor,
		DrainTimeout: 30 * time.Millisecond,
	}, nil)
	deliveries := make(chan amqp.Delivery, 1)
	deliveries <- amqp.Delivery{Body: sessionTestJobBody}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		done <- worker.consumeSession(ctx, consumerSession{
			deliveries:     deliveries,
			closeTransport: func() {},
		})
	}()

	await(t, processor.started)
	cancel()
	if err := await(t, done); !errors.Is(err, errSessionDrainTimeout) {
		t.Fatalf("consumeSession() err=%v, want drain timeout", err)
	}
}

var sessionTestJobBody = []byte(`{
	"job_id":"job-1",
	"media_type":"recording",
	"media_id":15,
	"source_file_path":"recordings/2026/03/07/recording_15.dav",
	"target_file_path":"recordings/2026/03/07/recording_15.mp4",
	"requested_at":"2026-03-07T12:00:00Z"
}`)

type blockingProcessor struct {
	started   chan struct{}
	canceled  chan struct{}
	release   chan struct{}
	finalized bool
}

func newBlockingProcessor(t *testing.T) *blockingProcessor {
	t.Helper()
	processor := &blockingProcessor{
		started:  make(chan struct{}),
		canceled: make(chan struct{}),
		release:  make(chan struct{}),
	}
	t.Cleanup(func() {
		select {
		case <-processor.release:
		default:
			close(processor.release)
		}
	})
	return processor
}

func (p *blockingProcessor) Execute(ctx context.Context, _ usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error) {
	close(p.started)
	<-ctx.Done()
	close(p.canceled)
	<-p.release
	generation := uint64(1)
	return usecaseconversion.ProcessJobOutput{}, leaseError{err: ctx.Err(), leaseGeneration: &generation}
}

func (p *blockingProcessor) HandleFailure(context.Context, usecaseconversion.ProcessJobInput, error) (usecaseconversion.ProcessJobOutput, error) {
	p.finalized = true
	return usecaseconversion.ProcessJobOutput{Outcome: usecaseconversion.ProcessOutcomeFailed}, nil
}

func listenForHandshake(t *testing.T) *net.TCPListener {
	t.Helper()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	if err := listener.SetDeadline(time.Now().Add(sessionTestWait)); err != nil {
		t.Fatal(err)
	}
	return listener
}

func acceptHandshake(t *testing.T, listener *net.TCPListener) net.Conn {
	t.Helper()
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	if err := peer.SetReadDeadline(time.Now().Add(sessionTestWait)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(peer, make([]byte, 1)); err != nil {
		t.Fatalf("read handshake: %v", err)
	}
	return peer
}

func assertPeerClosed(t *testing.T, peer net.Conn) {
	t.Helper()
	if _, err := io.Copy(io.Discard, peer); err != nil {
		t.Fatalf("waiting for peer EOF: %v", err)
	}
}

func await[T any](t *testing.T, event <-chan T) T {
	t.Helper()
	select {
	case result := <-event:
		return result
	case <-time.After(sessionTestWait):
		t.Fatal("timed out waiting for session")
		var zero T
		return zero
	}
}
