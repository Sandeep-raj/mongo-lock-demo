package models

import (
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

type FlowType string

const (
	Flow1 FlowType = "flow1"
	Flow2 FlowType = "flow2"
	Flow3 FlowType = "flow3"
)

// FlowStages defines the ordered states for each flow type.
// Every request starts at index 0 (state0) and advances one stage per task execution.
var FlowStages = map[FlowType][]string{
	Flow1: {"state0", "state1", "state2", "state3"},
	Flow2: {"state0", "state1", "state2", "state3", "state4", "state5"},
	Flow3: {"state0", "state1", "state2"},
}

type Request struct {
	ID           primitive.ObjectID `bson:"_id,omitempty" json:"id"`
	FlowType     FlowType           `bson:"flow_type"     json:"flow_type"`
	Input        string             `bson:"input"         json:"input"`
	CurrentState string             `bson:"current_state" json:"current_state"`
	Status       string             `bson:"status"        json:"status"` // pending | processing | completed
	CreatedAt    time.Time          `bson:"created_at"    json:"created_at"`
	UpdatedAt    time.Time          `bson:"updated_at"    json:"updated_at"`
}

// Lock is a singleton document in the "locks" collection that acts as a distributed mutex.
// Inserting fails with duplicate-key if another worker already holds the lock.
type Lock struct {
	ID       string    `bson:"_id"       json:"id"`
	LockedAt time.Time `bson:"locked_at" json:"locked_at"`
}

// FlowEvent is a singleton document in the "flows" collection.
// It tracks which event is currently being actively processed.
// When no document exists, any incoming event may claim the slot.
type FlowEvent struct {
	ID        string             `bson:"_id"           json:"id"`
	RequestID primitive.ObjectID `bson:"request_id"    json:"request_id"`
	FlowType  FlowType           `bson:"flow_type"     json:"flow_type"`
	State     string             `bson:"current_state" json:"current_state"`
	UpdatedAt time.Time          `bson:"updated_at"    json:"updated_at"`
}
