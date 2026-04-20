package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"

	"mongo-lock-demo/internal/db"
	"mongo-lock-demo/internal/models"
	"mongo-lock-demo/internal/queue"
)

type Handler struct {
	database    *mongo.Database
	queueClient *queue.Client
}

func New(database *mongo.Database, queueClient *queue.Client) *Handler {
	return &Handler{database: database, queueClient: queueClient}
}

type triggerReq struct {
	FlowType string `json:"flow_type" binding:"required"`
	Input    string `json:"input"     binding:"required"`
}

func (h *Handler) TriggerFlow(c *gin.Context) {
	var req triggerReq
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	flowType := models.FlowType(req.FlowType)
	stages, ok := models.FlowStages[flowType]
	if !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid flow_type; must be flow1 | flow2 | flow3"})
		return
	}

	doc := models.Request{
		FlowType:     flowType,
		Input:        req.Input,
		CurrentState: stages[0],
		Status:       "pending",
		CreatedAt:    time.Now(),
		UpdatedAt:    time.Now(),
	}

	result, err := h.database.Collection(db.RequestsCollection).InsertOne(c.Request.Context(), doc)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "db insert failed"})
		return
	}

	requestID := result.InsertedID.(primitive.ObjectID).Hex()

	payload := queue.FlowTaskPayload{
		RequestID: requestID,
		FlowType:  req.FlowType,
		State:     stages[0],
	}
	if err := h.queueClient.Enqueue(payload); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "enqueue failed"})
		return
	}

	c.JSON(http.StatusAccepted, gin.H{
		"request_id":    requestID,
		"flow_type":     req.FlowType,
		"current_state": stages[0],
		"status":        "pending",
	})
}

func (h *Handler) GetRequest(c *gin.Context) {
	id, err := primitive.ObjectIDFromHex(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return
	}

	var req models.Request
	err = h.database.Collection(db.RequestsCollection).
		FindOne(context.Background(), bson.M{"_id": id}).
		Decode(&req)
	if err == mongo.ErrNoDocuments {
		c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, req)
}

func (h *Handler) GetLock(c *gin.Context) {
	ctx := context.Background()

	var lock models.Lock
	lockErr := h.database.Collection(db.LocksCollection).
		FindOne(ctx, bson.M{"_id": "global_lock"}).
		Decode(&lock)
	if lockErr != nil && lockErr != mongo.ErrNoDocuments {
		c.JSON(http.StatusInternalServerError, gin.H{"error": lockErr.Error()})
		return
	}

	var flow models.FlowEvent
	flowErr := h.database.Collection(db.FlowsCollection).
		FindOne(ctx, bson.M{"_id": "active_flow"}).
		Decode(&flow)
	if flowErr != nil && flowErr != mongo.ErrNoDocuments {
		c.JSON(http.StatusInternalServerError, gin.H{"error": flowErr.Error()})
		return
	}

	locked := lockErr != mongo.ErrNoDocuments
	var lockVal, flowVal interface{}
	if locked {
		lockVal = lock
	}
	if flowErr != mongo.ErrNoDocuments {
		flowVal = flow
	}

	status := "idle"
	if locked {
		status = "locked"
	}
	c.JSON(http.StatusOK, gin.H{"status": status, "lock": lockVal, "active_flow": flowVal})
}
