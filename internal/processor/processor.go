package processor

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"time"

	"github.com/hibiken/asynq"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"

	"mongo-lock-demo/internal/db"
	"mongo-lock-demo/internal/models"
	"mongo-lock-demo/internal/queue"
)

const (
	globalLockID = "global_lock"
	activeFlowID = "active_flow"
	lockStaleTTL = 90 * time.Second
	requeueDelay = 800 * time.Millisecond
)

type Processor struct {
	db          *mongo.Database
	queueClient *queue.Client
}

func New(database *mongo.Database, queueClient *queue.Client) *Processor {
	return &Processor{db: database, queueClient: queueClient}
}

func (p *Processor) ProcessFlowTask(ctx context.Context, t *asynq.Task) error {
	var payload queue.FlowTaskPayload
	if err := json.Unmarshal(t.Payload(), &payload); err != nil {
		return fmt.Errorf("unmarshal payload: %w", err)
	}

	wid := workerID()
	log.Printf("[%s] picked up  requestID=%s  flow=%s  state=%s",
		wid, payload.RequestID, payload.FlowType, payload.State)

	// --- Phase 1: coordination under lock (short critical section) ---

	acquired, err := p.acquireLock(ctx)
	if err != nil {
		return fmt.Errorf("acquire lock: %w", err)
	}
	if !acquired {
		log.Printf("[%s] lock not available — re-enqueue after %v  requestID=%s", wid, requeueDelay, payload.RequestID)
		return p.queueClient.EnqueueDelayed(payload, requeueDelay)
	}

	canProcess, err := p.claimOrRequeue(ctx, wid, payload)
	p.releaseLock(ctx) // always release immediately after coordination
	if err != nil {
		return err
	}
	if !canProcess {
		return nil
	}

	// --- Phase 2: process outside the lock ---

	stages, ok := models.FlowStages[models.FlowType(payload.FlowType)]
	if !ok {
		return fmt.Errorf("unknown flow type: %s", payload.FlowType)
	}

	idx := indexOf(stages, payload.State)
	if idx == -1 {
		log.Printf("[%s] unknown state %s in flow %s — discarding", wid, payload.State, payload.FlowType)
		return nil
	}

	work := time.Duration(200+rand.Intn(600)) * time.Millisecond
	log.Printf("[%s] executing  requestID=%s  stage=%s  (simulated work: %v)", wid, payload.RequestID, payload.State, work)
	time.Sleep(work)

	if idx == len(stages)-1 {
		if err := p.removeActiveFlow(ctx); err != nil {
			return fmt.Errorf("remove active flow: %w", err)
		}
		if err := p.setRequestStatus(ctx, payload.RequestID, stages[idx], "completed"); err != nil {
			return err
		}
		log.Printf("[%s] COMPLETED  requestID=%s  flow=%s  final_state=%s",
			wid, payload.RequestID, payload.FlowType, stages[idx])
		return nil
	}

	nextState := stages[idx+1]
	if err := p.updateActiveFlowState(ctx, nextState); err != nil {
		return fmt.Errorf("update active flow state: %w", err)
	}
	if err := p.setRequestStatus(ctx, payload.RequestID, nextState, "processing"); err != nil {
		return err
	}
	if err := p.queueClient.Enqueue(queue.FlowTaskPayload{
		RequestID: payload.RequestID,
		FlowType:  payload.FlowType,
		State:     nextState,
	}); err != nil {
		return fmt.Errorf("enqueue next stage: %w", err)
	}

	log.Printf("[%s] advanced  requestID=%s  %s → %s", wid, payload.RequestID, payload.State, nextState)
	return nil
}

// claimOrRequeue is called while holding the lock. It checks the flows collection
// and either claims the active slot for this event or requeues it for later.
// Returns true if this event should proceed to processing.
func (p *Processor) claimOrRequeue(ctx context.Context, wid string, payload queue.FlowTaskPayload) (bool, error) {
	activeFlow, err := p.getActiveFlow(ctx)
	if err != nil {
		return false, fmt.Errorf("get active flow: %w", err)
	}

	if activeFlow == nil {
		// No active event — claim this slot.
		reqID, err := primitive.ObjectIDFromHex(payload.RequestID)
		if err != nil {
			return false, fmt.Errorf("bad requestID: %w", err)
		}
		if err := p.setActiveFlow(ctx, reqID, models.FlowType(payload.FlowType), payload.State); err != nil {
			return false, fmt.Errorf("set active flow: %w", err)
		}
		log.Printf("[%s] no active flow — claimed  requestID=%s  state=%s", wid, payload.RequestID, payload.State)
		return true, nil
	}

	reqID, _ := primitive.ObjectIDFromHex(payload.RequestID)
	if activeFlow.RequestID == reqID && activeFlow.State == payload.State {
		// This event is already the active one — resume.
		log.Printf("[%s] resuming active flow  requestID=%s  state=%s", wid, payload.RequestID, payload.State)
		return true, nil
	}

	// A different event holds the active slot — requeue to the end.
	log.Printf("[%s] event mismatch (active: reqID=%s state=%s) — re-enqueue requestID=%s state=%s",
		wid, activeFlow.RequestID.Hex(), activeFlow.State, payload.RequestID, payload.State)
	return false, p.queueClient.EnqueueDelayed(payload, requeueDelay)
}

// acquireLock inserts the singleton lock document into the locks collection.
// Returns true if acquired, false if held by another worker.
func (p *Processor) acquireLock(ctx context.Context) (bool, error) {
	coll := p.db.Collection(db.LocksCollection)

	var existing models.Lock
	err := coll.FindOne(ctx, bson.M{"_id": globalLockID}).Decode(&existing)

	if err == mongo.ErrNoDocuments {
		_, insertErr := coll.InsertOne(ctx, models.Lock{
			ID:       globalLockID,
			LockedAt: time.Now(),
		})
		if insertErr != nil {
			return false, nil // concurrent insert collision
		}
		log.Printf("[lock] acquired")
		return true, nil
	}
	if err != nil {
		return false, err
	}

	// Stale lock: steal if held longer than TTL.
	if time.Since(existing.LockedAt) > lockStaleTTL {
		log.Printf("[lock] stale lock detected (age=%v) — stealing",
			time.Since(existing.LockedAt).Round(time.Second))
		res, delErr := coll.DeleteOne(ctx, bson.M{"_id": globalLockID, "locked_at": existing.LockedAt})
		if delErr == nil && res.DeletedCount == 1 {
			_, insertErr := coll.InsertOne(ctx, models.Lock{
				ID:       globalLockID,
				LockedAt: time.Now(),
			})
			if insertErr == nil {
				log.Printf("[lock] stolen")
				return true, nil
			}
		}
	}

	return false, nil
}

// releaseLock deletes the singleton lock document.
func (p *Processor) releaseLock(ctx context.Context) {
	coll := p.db.Collection(db.LocksCollection)
	res, err := coll.DeleteOne(ctx, bson.M{"_id": globalLockID})
	if err != nil {
		log.Printf("[lock] release error: %v", err)
		return
	}
	if res.DeletedCount > 0 {
		log.Printf("[lock] released")
	}
}

// getActiveFlow returns the current active flow event, or nil if none exists.
func (p *Processor) getActiveFlow(ctx context.Context) (*models.FlowEvent, error) {
	coll := p.db.Collection(db.FlowsCollection)
	var flow models.FlowEvent
	err := coll.FindOne(ctx, bson.M{"_id": activeFlowID}).Decode(&flow)
	if err == mongo.ErrNoDocuments {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &flow, nil
}

// setActiveFlow inserts the given event as the active flow being processed.
func (p *Processor) setActiveFlow(ctx context.Context, reqID primitive.ObjectID, flowType models.FlowType, state string) error {
	coll := p.db.Collection(db.FlowsCollection)
	_, err := coll.InsertOne(ctx, models.FlowEvent{
		ID:        activeFlowID,
		RequestID: reqID,
		FlowType:  flowType,
		State:     state,
		UpdatedAt: time.Now(),
	})
	return err
}

// updateActiveFlowState advances the state field in the active flow entry.
func (p *Processor) updateActiveFlowState(ctx context.Context, newState string) error {
	coll := p.db.Collection(db.FlowsCollection)
	_, err := coll.UpdateOne(ctx,
		bson.M{"_id": activeFlowID},
		bson.M{"$set": bson.M{"current_state": newState, "updated_at": time.Now()}},
	)
	return err
}

// removeActiveFlow deletes the active flow entry once a request is fully processed.
func (p *Processor) removeActiveFlow(ctx context.Context) error {
	coll := p.db.Collection(db.FlowsCollection)
	_, err := coll.DeleteOne(ctx, bson.M{"_id": activeFlowID})
	return err
}

func (p *Processor) setRequestStatus(ctx context.Context, requestID, state, status string) error {
	id, err := primitive.ObjectIDFromHex(requestID)
	if err != nil {
		return fmt.Errorf("bad requestID: %w", err)
	}
	_, err = p.db.Collection(db.RequestsCollection).UpdateOne(ctx,
		bson.M{"_id": id},
		bson.M{"$set": bson.M{
			"current_state": state,
			"status":        status,
			"updated_at":    time.Now(),
		}},
	)
	return err
}

func indexOf(stages []string, state string) int {
	for i, s := range stages {
		if s == state {
			return i
		}
	}
	return -1
}

func workerID() string {
	h, _ := os.Hostname()
	if len(h) > 12 {
		return h[:12]
	}
	return h
}
