package connector

import (
	"github.com/IBM/sarama"
	"github.com/myrteametrics/myrtea-sdk/v5/connector/consumermetrics"
	"go.uber.org/zap"
	"os"
	"time"
)

const DefaultMaxPermittedPanics = 10

// Deprecated: the sarama-based consumers in this package are superseded by the
// franz-go implementation in github.com/myrteametrics/myrtea-sdk/v5/kafka
// (kafka.ConsumerProcessor, kafka.DefaultMultiConsumer, kafka.Handler). They are
// kept for backward compatibility; new code should use the kafka package.
type ConsumerProcessor interface {
	Process(message *sarama.ConsumerMessage)
}

type ConsumerParams struct {
	MaxPermittedPanics int
	Done               *chan os.Signal
}

func NewDefaultConsumerParams(done chan os.Signal) ConsumerParams {
	return ConsumerParams{
		MaxPermittedPanics: DefaultMaxPermittedPanics,
		Done:               &done,
	}
}

// DefaultConsumer represents a Sarama consumer group consumer
//
// Deprecated: use github.com/myrteametrics/myrtea-sdk/v5/kafka instead
// (franz-go). Kept for backward compatibility.
type DefaultConsumer struct {
	Ready      chan bool
	processor  ConsumerProcessor
	panicCount int
	ConsumerParams
}

func NewDefaultConsumer(processor ConsumerProcessor, params ConsumerParams) DefaultConsumer {
	if params.MaxPermittedPanics < 0 {
		params.MaxPermittedPanics = DefaultMaxPermittedPanics
	}

	return DefaultConsumer{
		Ready:          make(chan bool),
		processor:      processor,
		panicCount:     0,
		ConsumerParams: params,
	}
}

// Setup is run at the beginning of a new session, before ConsumeClaim
func (consumer *DefaultConsumer) Setup(sarama.ConsumerGroupSession) error {
	// Mark the consumer as Ready
	close(consumer.Ready)
	return nil
}

// Cleanup is run at the end of a session, once all ConsumeClaim goroutines have exited
func (consumer *DefaultConsumer) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

// ConsumeClaim must start a consumer loop of ConsumerGroupClaim's Messages().
func (consumer *DefaultConsumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	defer func() {
		if r := recover(); r != nil {
			handlePanic(r, consumer.ConsumerParams, &consumer.panicCount)
		}
	}()

	// NOTE:
	// Do not move the code below to a goroutine.
	// The `ConsumeClaim` itself is called within a goroutine, see:
	// https://github.com/IBM/sarama/blob/main/consumer_group.go#L27-L29
	// While idle the loop wakes up regularly so that "no message" and "loop blocked" can be told apart.
	heartbeat := time.NewTicker(consumermetrics.HeartbeatInterval)
	defer heartbeat.Stop()
	consumermetrics.Poll()
	consumermetrics.Claim(claim.Topic(), claim.Partition())
	defer consumermetrics.Release(claim.Topic(), claim.Partition())
	for {
		select {
		case <-heartbeat.C:
			consumermetrics.Poll()
		case message, ok := <-claim.Messages():
			consumermetrics.Poll()
			if !ok {
				zap.L().Warn("Message channel was closed")
				return nil
			}
			start := time.Now()
			consumermetrics.Start(message.Topic, message.Partition)
			consumer.processor.Process(message)
			consumermetrics.Processed(message.Topic, message.Partition, time.Since(start))
			session.MarkMessage(message, "")

		// Should return when `session.Context()` is done.
		// If not, will raise `ErrRebalanceInProgress` or `read tcp <ip>:<port>: i/o timeout` when kafka rebalance. see:
		// https://github.com/IBM/sarama/issues/1192
		case <-session.Context().Done():
			return nil
		}
	}
}

// DefaultMultiConsumer represents a Sarama consumer group consumer
//
// Deprecated: use kafka.DefaultMultiConsumer from
// github.com/myrteametrics/myrtea-sdk/v5/kafka instead (franz-go). Kept for
// backward compatibility.
type DefaultMultiConsumer struct {
	Ready      chan bool
	processors map[string]ConsumerProcessor
	panicCount int
	ConsumerParams
}

func NewDefaultMultiConsumer(processors map[string]ConsumerProcessor, params ConsumerParams) DefaultMultiConsumer {
	if params.MaxPermittedPanics < 0 {
		params.MaxPermittedPanics = DefaultMaxPermittedPanics
	}

	return DefaultMultiConsumer{
		Ready:          make(chan bool),
		processors:     processors,
		panicCount:     0,
		ConsumerParams: params,
	}
}

// Setup is run at the beginning of a new session, before ConsumeClaim
func (consumer *DefaultMultiConsumer) Setup(sarama.ConsumerGroupSession) error {
	// Mark the consumer as Ready
	close(consumer.Ready)
	return nil
}

// Cleanup is run at the end of a session, once all ConsumeClaim goroutines have exited
func (consumer *DefaultMultiConsumer) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

// ConsumeClaim must start a consumer loop of ConsumerGroupClaim's Messages().
func (consumer *DefaultMultiConsumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	defer func() {
		if r := recover(); r != nil {
			handlePanic(r, consumer.ConsumerParams, &consumer.panicCount)
		}
	}()

	// NOTE:
	// Do not move the code below to a goroutine.
	// The `ConsumeClaim` itself is called within a goroutine, see:
	// https://github.com/IBM/sarama/blob/main/consumer_group.go#L27-L29

	heartbeat := time.NewTicker(consumermetrics.HeartbeatInterval)
	defer heartbeat.Stop()
	consumermetrics.Poll()
	consumermetrics.Claim(claim.Topic(), claim.Partition())
	defer consumermetrics.Release(claim.Topic(), claim.Partition())
	for {
		select {
		case <-heartbeat.C:
			consumermetrics.Poll()
		case message, ok := <-claim.Messages():
			consumermetrics.Poll()
			if !ok {
				zap.L().Warn("Message channel was closed")
				return nil
			}
			if processor, found := consumer.processors[message.Topic]; found {
				start := time.Now()
				consumermetrics.Start(message.Topic, message.Partition)
				processor.Process(message)
				consumermetrics.Processed(message.Topic, message.Partition, time.Since(start))
				session.MarkMessage(message, "")
			} else {
				zap.L().Warn("Processor not found for topic", zap.String("topic", message.Topic))
			}

		// Should return when `session.Context()` is done.
		// If not, will raise `ErrRebalanceInProgress` or `read tcp <ip>:<port>: i/o timeout` when kafka rebalance. see:
		// https://github.com/IBM/sarama/issues/1192
		case <-session.Context().Done():
			return nil
		}
	}
}

func handlePanic(reason any, params ConsumerParams, panicCount *int) {
	if *panicCount >= params.MaxPermittedPanics {
		// Send done signal if given
		if params.Done != nil {
			zap.L().Error("Kafka consumer panic (maxPermittedPanics reached)",
				zap.Int("maxPermittedPanics", params.MaxPermittedPanics), zap.Any("reason", reason))

			*params.Done <- os.Interrupt
		} else {
			zap.L().Fatal("Kafka consumer panic (maxPermittedPanics reached)",
				zap.Int("maxPermittedPanics", params.MaxPermittedPanics), zap.Any("reason", reason))
		}
		return
	}

	*panicCount++
	zap.L().Warn("Kafka consumer recovered from panic", zap.Any("reason", reason))
}
