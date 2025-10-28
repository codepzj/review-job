package server

import (
	"context"
	"encoding/json"
	"errors"

	es "github.com/elastic/go-elasticsearch/v9"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/segmentio/kafka-go"
)

type JobServer struct {
	kafkaReader *kafka.Reader
	esClient    *EsClient
	log         *log.Helper
}

type EsClient struct {
	client *es.TypedClient
	index  string
}

type Msg struct {
	Data     []map[string]any `json:"data"`
	Database string           `json:"database"`
	Table    string           `json:"table"`
	Type     string           `json:"type"`
}

func NewJobServer(kafkaReader *kafka.Reader, esClient *EsClient, logger log.Logger) *JobServer {
	return &JobServer{
		kafkaReader: kafkaReader,
		esClient:    esClient,
		log:         log.NewHelper(logger),
	}
}

func (s *JobServer) Start(ctx context.Context) error {
	s.log.WithContext(ctx).Info("JobServer started...")
	// 1. 读取kafka
	for {
		m, err := s.kafkaReader.ReadMessage(ctx)
		// 如果上下文被取消，则退出
		if errors.Is(err, context.Canceled) {
			return err
		}
		if err != nil {
			break
		}
		// 2. 解析到Msg
		var msg Msg
		err = json.Unmarshal(m.Value, &msg)
		if err != nil {
			s.log.WithContext(ctx).Errorf("解析消息失败: %v", err)
			continue
		}
		s.log.WithContext(ctx).Infof("msg: %v", msg)

		// 3. 根据Type处理
		// 实际场景下，需要联合多张表，进行数据清洗，这里简化处理
		switch msg.Type {
		case "INSERT":
			for idx := range msg.Data {
				s.IndexDocument(ctx, msg.Data[idx])
			}
		case "UPDATE":
			for idx := range msg.Data {
				s.UpdateDocument(ctx, msg.Data[idx])
			}
		}

		// 4. 提交offset，保证消息不丢失
		if err := s.kafkaReader.CommitMessages(ctx, m); err != nil {
			s.log.WithContext(ctx).Errorf("提交offset失败: %v", err)
			continue
		}
	}

	return nil
}

func (s *JobServer) Stop(ctx context.Context) error {
	s.log.WithContext(ctx).Info("JobServer stopped...")
	s.kafkaReader.Close() // 关闭kafka Reader
	return nil
}

// IndexDocument 创建文档
func (s *JobServer) IndexDocument(ctx context.Context, data map[string]any) error {
	review_id := data["review_id"].(string)
	_, err := s.esClient.client.Index(s.esClient.index).Document(data).
		Id(review_id).
		Header("Content-Type", "application/json").
		Header("Accept", "application/json").
		Do(ctx)
	if err != nil {
		s.log.WithContext(ctx).Errorf("创建文档失败: %v", err)
		return err
	}
	return nil
}

// UpdateDocument 更新文档
func (s *JobServer) UpdateDocument(ctx context.Context, data map[string]any) error {
	review_id := data["review_id"].(string)
	_, err := s.esClient.client.Update(s.esClient.index, review_id).Doc(data).
		Header("Content-Type", "application/json").
		Header("Accept", "application/json").
		Do(ctx)
	if err != nil {
		s.log.WithContext(ctx).Errorf("更新文档失败: %v", err)
		return err
	}
	return nil
}
