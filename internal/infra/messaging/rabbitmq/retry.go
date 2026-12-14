package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
)

const (
	retryExchange   = "vms.convert.retry"
	retryQueue      = "vms.convert.retry"
	deadLetterQueue = "vms.convert.dlq"

	retryCountHeader         = "vms-convert-retry-count"
	failureReasonHeader      = "vms-convert-failure-reason"
	failureClassHeader       = "vms-convert-failure-class"
	originalRoutingKeyHeader = "vms-convert-original-routing-key"
)

type publication struct {
	exchange   string
	routingKey string
	message    amqp.Publishing
}

type confirmedPublisher func(context.Context, publication) error

func setupRetryTopology(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(retryExchange, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	// RabbitMQ keeps the expired retry until the work queue confirms receipt.
	// The existing exchange and its routing keys stay in use.
	if _, err := ch.QueueDeclare(retryQueue, true, false, false, false, amqp.Table{
		"x-queue-type":           "quorum",
		"x-dead-letter-exchange": defaultExchange,
		"x-dead-letter-strategy": "at-least-once",
		"x-overflow":             "reject-publish",
	}); err != nil {
		return err
	}
	for _, key := range defaultRoutingKeys {
		if err := ch.QueueBind(retryQueue, key, retryExchange, false, nil); err != nil {
			return err
		}
	}
	_, err := ch.QueueDeclare(deadLetterQueue, true, false, false, false, amqp.Table{"x-queue-type": "quorum"})
	return err
}

func newConfirmedPublisher(ch *amqp.Channel) (confirmedPublisher, error) {
	if err := ch.Confirm(false); err != nil {
		return nil, err
	}
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))
	return func(ctx context.Context, msg publication) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		confirmation, err := ch.PublishWithDeferredConfirm(msg.exchange, msg.routingKey, true, false, msg.message)
		if err != nil {
			return err
		}
		if confirmation == nil {
			return errors.New("RabbitMQ published without a confirmation")
		}
		acked, err := confirmation.WaitContext(ctx)
		if err != nil {
			return err
		}
		// The consumer publishes one replacement at a time. RabbitMQ sends a
		// mandatory return before its confirm when routing fails.
		select {
		case returned, ok := <-returns:
			if !ok {
				return errors.New("RabbitMQ publisher channel closed")
			}
			return fmt.Errorf("RabbitMQ returned message: %d %s", returned.ReplyCode, returned.ReplyText)
		default:
		}
		if !acked {
			return errors.New("RabbitMQ negatively acknowledged the publication")
		}
		return nil
	}, nil
}

func (w *Worker) settlementBudget() time.Duration {
	return min(time.Second, w.finalizationTimeout/2)
}

func (w *Worker) settleDelivery(ctx context.Context, session consumerSession, delivery amqp.Delivery, replacement *publication) error {
	settleCtx, cancel := context.WithTimeout(ctx, w.settlementBudget())
	defer cancel()
	if err := settleCtx.Err(); err != nil {
		return err
	}
	// A context on the confirmation wait cannot interrupt a blocked socket
	// write from Publish or Ack in this AMQP client.
	stopClosingOnTimeout := context.AfterFunc(settleCtx, session.closeTransport)
	defer stopClosingOnTimeout()

	if replacement != nil {
		if err := session.publish(settleCtx, *replacement); err != nil {
			// Let session close requeue the original. Its replacement was not
			// confirmed and an immediate NACK would spin on a broker failure.
			return fmt.Errorf("publish to %q with routing key %q: %w", replacement.exchange, replacement.routingKey, err)
		}
	}
	if err := settleCtx.Err(); err != nil {
		return err
	}
	if err := delivery.Ack(false); err != nil {
		return err
	}
	return settleCtx.Err()
}

func (w *Worker) deadLetter(ctx context.Context, session consumerSession, delivery amqp.Delivery, job conversionjob.Job, retries int64, reason string, cause error, start time.Time) error {
	class := failureClass(reason, cause)
	msg := replacementMessage(delivery, retries)
	msg.Headers[failureReasonHeader] = reason
	msg.Headers[failureClassHeader] = class
	msg.Headers[originalRoutingKeyHeader] = delivery.RoutingKey
	if err := w.settleDelivery(ctx, session, delivery, &publication{routingKey: deadLetterQueue, message: msg}); err != nil {
		return err
	}
	logger := w.logger
	mediaType := job.MediaType
	if mediaType == "" {
		mediaType = "unknown"
	} else {
		logger = logger.With("job_id", job.JobID, "media_id", job.MediaID)
	}
	w.recordJob(mediaType, "dead_lettered", time.Since(start))
	logger.Warn("conversion job sent to dead-letter queue",
		"routing_key", delivery.RoutingKey, "media_type", mediaType, "reason", reason, "broker_retries", retries, "failure_class", class)
	return nil
}

func retryPublication(delivery amqp.Delivery, mediaType conversionjob.MediaType, retries int64, delay time.Duration) publication {
	message := replacementMessage(delivery, retries)
	message.Expiration = strconv.FormatInt(max(1, delay.Milliseconds()), 10)
	return publication{exchange: retryExchange, routingKey: "convert." + string(mediaType), message: message}
}

func replacementMessage(delivery amqp.Delivery, retries int64) amqp.Publishing {
	headers := make(amqp.Table, len(delivery.Headers)+1)
	for key, value := range delivery.Headers {
		switch {
		case key == "x-death", strings.HasPrefix(key, "x-first-death-"), strings.HasPrefix(key, "x-last-death-"):
		case key == "CC", key == "BCC":
		default:
			headers[key] = value
		}
	}
	headers[retryCountHeader] = retries
	return amqp.Publishing{
		Headers:         headers,
		ContentType:     delivery.ContentType,
		ContentEncoding: delivery.ContentEncoding,
		DeliveryMode:    amqp.Persistent,
		Priority:        delivery.Priority,
		CorrelationId:   delivery.CorrelationId,
		ReplyTo:         delivery.ReplyTo,
		MessageId:       delivery.MessageId,
		Timestamp:       delivery.Timestamp,
		Type:            delivery.Type,
		AppId:           delivery.AppId,
		Body:            delivery.Body,
	}
}

func deliveryRetryCount(headers amqp.Table) (int64, error) {
	value, ok := headers[retryCountHeader]
	if !ok {
		return 0, nil
	}
	var count int64
	switch value := value.(type) {
	case int64:
		count = value
	case int32:
		count = int64(value)
	default:
		return 0, fmt.Errorf("invalid RabbitMQ retry count type %T", value)
	}
	if count < 0 {
		return 0, errors.New("negative RabbitMQ retry count")
	}
	return count, nil
}
