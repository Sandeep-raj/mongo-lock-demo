package queue

import (
	"encoding/json"
	"time"

	"github.com/hibiken/asynq"
)

const TaskTypeFlowProcess = "flow:process"

type FlowTaskPayload struct {
	RequestID string `json:"request_id"`
	FlowType  string `json:"flow_type"`
	State     string `json:"current_state"`
}

type Client struct {
	c *asynq.Client
}

func NewClient(redisAddr string) *Client {
	return &Client{c: asynq.NewClient(asynq.RedisClientOpt{Addr: redisAddr})}
}

func (c *Client) Enqueue(payload FlowTaskPayload, opts ...asynq.Option) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = c.c.Enqueue(asynq.NewTask(TaskTypeFlowProcess, data), opts...)
	return err
}

// EnqueueDelayed re-queues a blocked task to the end of the queue after a short delay,
// giving the currently executing flow time to advance before this task is retried.
func (c *Client) EnqueueDelayed(payload FlowTaskPayload, delay time.Duration) error {
	return c.Enqueue(payload, asynq.ProcessIn(delay))
}

func (c *Client) Close() {
	c.c.Close()
}
