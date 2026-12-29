package api

import (
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
	"time"
)

const (
	HeaderTraceID        = "X-Trace-Id"
	HeaderIdempotencyKey = "Idempotency-Key"

	ServiceConfig    = "config-server"
	ServiceDiscovery = "discovery-server"
	ServiceGateway   = "api-gateway"
	ServiceOrder     = "order-service"
	ServiceInventory = "inventory-service"

	PortConfig    = 8888
	PortDiscovery = 8761
	PortGateway   = 8080
	PortOrder     = 8081
	PortInventory = 8082
)

const (
	CodeOK                    = "OK"
	CodeInsufficientStock     = "INSUFFICIENT_STOCK"
	CodeSKUNotFound           = "SKU_NOT_FOUND"
	CodeInvalidRequest        = "INVALID_REQUEST"
	CodeUpstreamUnavailable   = "UPSTREAM_UNAVAILABLE"
	CodeChaosInjected         = "CHAOS_INJECTED"
	CodeIdempotencyConflict   = "IDEMPOTENCY_CONFLICT"
	CodeIdempotencyInProgress = "IDEMPOTENCY_IN_PROGRESS"
	CodeSagaCompensated       = "SAGA_COMPENSATED"
	CodeSagaCompensating      = "SAGA_COMPENSATING"
	CodeOutcomeUnknown        = "OUTCOME_UNKNOWN"
	CodeDeductionNotFound     = "DEDUCTION_NOT_FOUND"
	CodeAlreadyRestored       = "ALREADY_RESTORED"
	CodeOrderNotFound         = "ORDER_NOT_FOUND"
	CodeInternalError         = "INTERNAL_ERROR"
	CodeNotReady              = "NOT_READY"
)

const (
	StatusPending      = "PENDING"
	StatusCreated      = "CREATED"
	StatusRejected     = "REJECTED"
	StatusDegraded     = "DEGRADED"
	StatusCompensating = "COMPENSATING"
	StatusCompensated  = "COMPENSATED"
)

var idempotencyKeyPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{8,128}$`)

// Response is the uniform envelope used by every service.
type Response[T any] struct {
	OK      bool   `json:"ok"`
	Code    string `json:"code"`
	Message string `json:"message"`
	Data    T      `json:"data"`
}

func OK[T any](data T) Response[T] {
	return Response[T]{OK: true, Code: CodeOK, Message: "success", Data: data}
}

func Fail[T any](code, message string) Response[T] {
	var zero T
	return Response[T]{OK: false, Code: code, Message: message, Data: zero}
}

func WriteJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func DecodeJSON(r *http.Request, dst any) error {
	return json.NewDecoder(r.Body).Decode(dst)
}

type InventoryView struct {
	SKU       string `json:"sku"`
	Available int    `json:"available"`
	Reserved  int    `json:"reserved"`
	LowStock  bool   `json:"lowStock"`
}

type DeductCommand struct {
	SKU         string `json:"sku"`
	Quantity    int    `json:"quantity"`
	DeductionID string `json:"deductionId,omitempty"`
}

type DeductResult struct {
	SKU         string `json:"sku"`
	Requested   int    `json:"requested"`
	Remaining   int    `json:"remaining"`
	Success     bool   `json:"success"`
	Reason      string `json:"reason"`
	DeductionID string `json:"deductionId"`
}

type RestoreCommand struct {
	DeductionID string `json:"deductionId"`
}

type RestoreResult struct {
	DeductionID string `json:"deductionId"`
	SKU         string `json:"sku,omitempty"`
	Quantity    int    `json:"quantity"`
	Remaining   int    `json:"remaining"`
	Restored    bool   `json:"restored"`
	AlreadyDone bool   `json:"alreadyDone"`
	Found       bool   `json:"found"`
	Reason      string `json:"reason"`
}

type DeductionView struct {
	DeductionID string `json:"deductionId"`
	Found       bool   `json:"found"`
	Success     bool   `json:"success"`
	Restored    bool   `json:"restored"`
	SKU         string `json:"sku,omitempty"`
	Quantity    int    `json:"quantity"`
	Remaining   int    `json:"remaining"`
	Reason      string `json:"reason"`
}

type PlaceOrderRequest struct {
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
}

type OrderResult struct {
	OrderNo   string    `json:"orderNo"`
	SKU       string    `json:"sku"`
	Quantity  int       `json:"quantity"`
	Status    string    `json:"status"`
	Reason    string    `json:"reason"`
	ErrorType string    `json:"errorType,omitempty"`
	Remaining int       `json:"remaining"`
	CreatedAt time.Time `json:"createdAt"`
}

type Instance struct {
	Service    string    `json:"service"`
	InstanceID string    `json:"instanceId"`
	Host       string    `json:"host"`
	Port       int       `json:"port"`
	TTLSeconds int       `json:"ttlSeconds"`
	LastSeen   time.Time `json:"lastSeen"`
}

func (i Instance) BaseURL() string {
	return "http://" + i.Host + ":" + itoa(i.Port)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [12]byte
	i := len(b)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

func NormalizeIdempotencyKey(raw string) (string, error) {
	key := strings.TrimSpace(raw)
	if key == "" {
		return "", nil
	}
	if !idempotencyKeyPattern.MatchString(key) {
		return "", errInvalidIdempotencyKey
	}
	return key, nil
}

type constError string

func (e constError) Error() string { return string(e) }

const errInvalidIdempotencyKey constError = "Idempotency-Key must be 8-128 chars of [A-Za-z0-9._:-]"

func Fingerprint(sku string, quantity int) string {
	return sku + ":" + itoa(quantity)
}

func MissingDeduction(id string) DeductionView {
	return DeductionView{
		DeductionID: id,
		Found:       false,
		Remaining:   -1,
		Reason:      CodeDeductionNotFound,
	}
}
