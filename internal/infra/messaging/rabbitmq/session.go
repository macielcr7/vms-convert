package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

var errSessionDrainTimeout = errors.New("rabbitmq consumer drain timed out")

type consumerSession struct {
	deliveries       <-chan amqp.Delivery
	connectionClosed <-chan *amqp.Error
	channelClosed    <-chan *amqp.Error
	consumerCanceled <-chan string
	closeTransport   func()
	publish          confirmedPublisher
}

func (w *Worker) runSession(ctx context.Context) error {
	setupCtx, cancelSetup := context.WithTimeout(ctx, w.dialTimeout)
	defer cancelSetup()

	var transport net.Conn
	var stopClosingOnSetupDone func() bool
	closeTransport := sync.OnceFunc(func() {
		if transport != nil {
			_ = transport.Close()
		}
	})
	defer func() {
		if stopClosingOnSetupDone != nil {
			stopClosingOnSetupDone()
		}
		closeTransport()
	}()

	dialer := &net.Dialer{}
	conn, err := amqp.DialConfig(w.url, amqp.Config{
		Locale: "en_US",
		Dial: func(network, address string) (net.Conn, error) {
			socket, err := dialer.DialContext(setupCtx, network, address)
			if err != nil {
				return nil, err
			}

			transport = socket
			// Closing the socket also interrupts a stalled TLS/AMQP handshake or
			// topology RPC. These calls do not accept a context.
			stopClosingOnSetupDone = context.AfterFunc(setupCtx, closeTransport)
			return socket, nil
		},
	})
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return fmt.Errorf("dial RabbitMQ: %w", setupError(setupCtx, err))
	}

	channel, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open RabbitMQ channel: %w", setupError(setupCtx, err))
	}
	if err := w.setupTopology(channel); err != nil {
		return fmt.Errorf("set up RabbitMQ topology: %w", setupError(setupCtx, err))
	}
	publish, err := newConfirmedPublisher(channel)
	if err != nil {
		return fmt.Errorf("enable RabbitMQ publisher confirms: %w", setupError(setupCtx, err))
	}

	session := consumerSession{
		connectionClosed: conn.NotifyClose(make(chan *amqp.Error, 1)),
		channelClosed:    channel.NotifyClose(make(chan *amqp.Error, 1)),
		consumerCanceled: channel.NotifyCancel(make(chan string, 1)),
		closeTransport:   closeTransport,
		publish:          publish,
	}
	session.deliveries, err = channel.Consume(defaultQueue, defaultConsumerTag, false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("start RabbitMQ consumer: %w", setupError(setupCtx, err))
	}
	if !stopClosingOnSetupDone() || setupCtx.Err() != nil {
		return setupCtx.Err()
	}
	cancelSetup()

	w.setConnected(conn)
	w.logger.Info("rabbitmq consumer connected", "queue", defaultQueue, "prefetch", w.prefetch)
	return w.consumeSession(ctx, session)
}

func setupError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func (w *Worker) consumeSession(ctx context.Context, session consumerSession) error {
	sessionCtx, cancelSession := context.WithCancel(ctx)
	defer cancelSession()

	consumeDone := make(chan error, 1)
	go func() {
		consumeDone <- w.consume(sessionCtx, session)
	}()

	var err error
	select {
	case <-sessionCtx.Done():
		err = sessionCtx.Err()
	case err := <-consumeDone:
		return err
	case amqpErr := <-session.connectionClosed:
		err = brokerCloseError("connection", amqpErr)
	case amqpErr := <-session.channelClosed:
		err = brokerCloseError("channel", amqpErr)
	case <-session.consumerCanceled:
		err = errors.New("rabbitmq consumer canceled by broker")
	}

	cancelSession()
	w.setDisconnected(err)
	// Release the consumer and return unsettled deliveries to the broker. A
	// protocol-level Cancel/Close could block waiting for a dead peer.
	session.closeTransport()

	timer := time.NewTimer(w.drainTimeout)
	defer timer.Stop()
	select {
	case <-consumeDone:
		return err
	case <-timer.C:
		// The caller must stop instead of running another conversion session
		// while work is still active.
		return fmt.Errorf("%w after %s", errSessionDrainTimeout, w.drainTimeout)
	}
}

func brokerCloseError(component string, err *amqp.Error) error {
	if err != nil {
		return err
	}
	return fmt.Errorf("rabbitmq %s closed", component)
}
