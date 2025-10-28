package server

import (
	"review-job/internal/conf"
	"time"

	es "github.com/elastic/go-elasticsearch/v9"
	"github.com/google/wire"
	"github.com/segmentio/kafka-go"
)

// ProviderSet is server providers.
var ProviderSet = wire.NewSet(NewGRPCServer, NewHTTPServer, NewJobServer, NewKafkaReader, NewEsClient)

func NewKafkaReader(config *conf.Kafka) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        config.Brokers,
		Topic:          config.Topic,
		GroupID:        config.GroupId,
		CommitInterval: 1 * time.Second,
	})
}

func NewEsClient(config *conf.Elasticsearch) *EsClient {
	cfg := es.Config{
		Addresses: config.Addresses,
	}
	client, err := es.NewTypedClient(cfg)
	if err != nil {
		panic(err)
	}
	return &EsClient{
		client: client,
		index:  config.Index,
	}
}
