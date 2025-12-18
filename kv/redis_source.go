package redis

import (
    "context"
    "log/slog"
    "math"
    "sync"
    "time"

    goredis "github.com/redis/go-redis/v9"
)

// EventHandler is a simple callback type for events.
type EventHandler func(data any)

// EventEmitter is a minimal Go analogue to Node's EventEmitter
// with just the features needed for this translation.
type EventEmitter struct {
    mu        sync.RWMutex
    listeners map[string][]EventHandler
}

func NewEventEmitter() *EventEmitter {
    return &EventEmitter{
        listeners: make(map[string][]EventHandler),
    }
}

func (e *EventEmitter) On(event string, h EventHandler) {
    e.mu.Lock()
    defer e.mu.Unlock()
    e.listeners[event] = append(e.listeners[event], h)
}

func (e *EventEmitter) Emit(event string, data any) {
    e.mu.RLock()
    handlers := append([]EventHandler(nil), e.listeners[event]...)
    e.mu.RUnlock()

    for _, h := range handlers {
        h(data)
    }
}

// RedisTransition mirrors the TS RedisTransition union type.
type RedisTransition string

const (
    TransitionConnect    RedisTransition = "connect"
    TransitionDisconnect RedisTransition = "disconnect"
    TransitionFail       RedisTransition = "fail"
)

// RedisCreateInput mirrors the TS RedisCreateInput enough for this example.
type RedisCreateInput struct {
    ID            string
    RedisURL      string
    RetryMinDelay time.Duration
    RetryMaxDelay time.Duration
}

// RedisState represents the connection state flags.
type RedisState struct {
    Connected    bool
    Disconnected bool
    Errored      bool
}

// ErrorProperties is an analogue of createErrorProperties(error).
type ErrorProperties struct {
    Message string
    Err     error
}

// Redis is the central stateful object analogous to the TS Redis type.
type Redis struct {
    ID         string
    RedisURL   string
    Publisher  *goredis.Client
    Subscriber *goredis.Client

    States RedisState

    Events *EventEmitter

    LastError *struct {
        ErrorProperties
        Timestamp time.Time
    }

    RetryCount   int
    RetryMin     time.Duration
    RetryMax     time.Duration
    retryTimer   *time.Timer
    retryTimerMu sync.Mutex
}

var logger = slog.Default()

// createErrorProperties roughly matches the TS helper.
func createErrorProperties(err error) ErrorProperties {
    if err == nil {
        return ErrorProperties{Message: "", Err: nil}
    }
    return ErrorProperties{Message: err.Error(), Err: err}
}

// createErrorString roughly matches the TS helper.
func createErrorString(err error) string {
    if err == nil {
        return ""
    }
    return err.Error()
}

// _internals equivalent: factory for the underlying redis client.
func createClient(url string) *goredis.Client {
    return goredis.NewClient(&goredis.Options{Addr: url})
}

// CreateRedisClient is the exported equivalent of createRedisClient(url: string).
func CreateRedisClient(url string) *goredis.Client {
    return createClient(url)
}

// CreateRedisSource is analogous to createRedisSource in TS.
func CreateRedisSource(cfg RedisCreateInput, initialState RedisTransition) (*Redis, error) {
    publisher := CreateRedisClient(cfg.RedisURL)
    subscriber := CreateRedisClient(cfg.RedisURL)

    r := &Redis{
        ID:         cfg.ID,
        RedisURL:   cfg.RedisURL,
        Publisher:  publisher,
        Subscriber: subscriber,
        States: RedisState{
            Connected:    false,
            Disconnected: true,
            Errored:      false,
        },
        Events:     NewEventEmitter(),
        LastError:  nil,
        RetryCount: 0,
        RetryMin:   cfg.RetryMinDelay,
        RetryMax:   cfg.RetryMaxDelay,
    }

    if r.RetryMin == 0 {
        r.RetryMin = time.Second
    }
    if r.RetryMax == 0 {
        r.RetryMax = time.Minute
    }

    if initialState == "connect" || initialState == TransitionConnect {
        if err := redisTransitionsConnect(context.Background(), r); err != nil {
            // mirror TS semantics: return the redis object even on failure
            return r, err
        }
    }

    return r, nil
}

// GetRedisStateString is analogous to getRedisStateString.
func GetRedisStateString(r *Redis) string {
    if r.States.Errored {
        return "errored"
    } else if r.States.Disconnected {
        return "disconnected"
    } else if r.States.Connected {
        return "connected"
    }
    return "unknown state"
}

// setRedisState resets all flags and applies the given partial state.
func setRedisState(state RedisState, r *Redis) *Redis {
    r.States = RedisState{
        Connected:    false,
        Disconnected: false,
        Errored:      false,
    }
    if state.Connected {
        r.States.Connected = true
    }
    if state.Disconnected {
        r.States.Disconnected = true
    }
    if state.Errored {
        r.States.Errored = true
    }
    return r
}

func setRedisStateConnected(r *Redis) *Redis {
    r.RetryCount = 0
    return setRedisState(RedisState{Connected: true}, r)
}

func setRedisStateDisconnected(r *Redis) *Redis {
    return setRedisState(RedisState{Disconnected: true}, r)
}

func setRedisStateErrored(r *Redis) *Redis {
    return setRedisState(RedisState{Errored: true}, r)
}

// onErrored schedules exponential backoff reconnection attempts.
func onErrored(r *Redis) *Redis {
    setRedisStateErrored(r)

    r.retryTimerMu.Lock()
    if r.retryTimer != nil {
        r.retryTimer.Stop()
    }
    r.retryTimerMu.Unlock()

    currentRetry := r.RetryCount + 1
    delay := time.Duration(float64(r.RetryMin) * math.Pow(2, float64(r.RetryCount)))
    if delay > r.RetryMax {
        delay = r.RetryMax
    }

    r.retryTimerMu.Lock()
    r.retryTimer = time.AfterFunc(delay, func() {
        r.RetryCount = currentRetry
        logger.Info("Attempting reconnection", "attempt", currentRetry, "delay", delay)
        if err := redisTransitionsConnect(context.Background(), r); err != nil {
            logger.Warn("Reconnection attempt failed", "error", createErrorString(err))
            FailRedis(r, createErrorProperties(err))
        }
    })
    r.retryTimerMu.Unlock()

    return r
}

// changeRedisState is analogous to the TS helper.
func changeRedisState(
    inRequiredState func(*Redis) bool,
    notInRequiredStateLogText string,
    transition RedisTransition,
    r *Redis,
) *Redis {
    if !inRequiredState(r) {
        logger.Warn(notInRequiredStateLogText, "current_state", GetRedisStateString(r))
    } else {
        logger.Info("Making transition", "id", r.ID, "transition", string(transition), "from", GetRedisStateString(r))
        switch transition {
        case TransitionConnect:
            if err := redisTransitionsConnect(context.Background(), r); err != nil {
                logger.Warn("connect transition failed", "error", err)
            }
        case TransitionDisconnect:
            if err := redisTransitionsDisconnect(context.Background(), r); err != nil {
                logger.Warn("disconnect transition failed", "error", err)
            }
        case TransitionFail:
            redisTransitionsFail(r)
        }
    }
    return r
}

// redisTransitionsConnect mirrors redisTransitions.connect.
func redisTransitionsConnect(ctx context.Context, r *Redis) error {
    if err := r.Publisher.Ping(ctx).Err(); err != nil {
        props := createErrorProperties(err)
        logger.Warn("Error connecting publisher", "message", props.Message)
        FailRedis(r, props)
        return err
    }
    if err := r.Subscriber.Ping(ctx).Err(); err != nil {
        props := createErrorProperties(err)
        logger.Warn("Error connecting subscriber", "message", props.Message)
        FailRedis(r, props)
        return err
    }
    setRedisStateConnected(r)
    if r.Events != nil {
        r.Events.Emit("connect", nil)
    }
    return nil
}

// redisTransitionsDisconnect mirrors redisTransitions.disconnect.
func redisTransitionsDisconnect(ctx context.Context, r *Redis) error {
    if err := r.Publisher.Close(); err != nil {
        logger.Warn("Error disconnecting publisher", "error", err)
    }
    if err := r.Subscriber.Close(); err != nil {
        logger.Warn("Error disconnecting subscriber", "error", err)
    }
    setRedisStateDisconnected(r)
    if r.Events != nil {
        r.Events.Emit("disconnect", nil)
    }
    return nil
}

// redisTransitionsFail mirrors redisTransitions.fail.
func redisTransitionsFail(r *Redis) *Redis {
    setRedisStateErrored(r)
    onErrored(r)
    return r
}

// FailRedis mirrors failRedis in TS.
func FailRedis(r *Redis, errProps ErrorProperties) *Redis {
    r.LastError = &struct {
        ErrorProperties
        Timestamp time.Time
    }{
        ErrorProperties: errProps,
        Timestamp:       time.Now(),
    }
    if r.Events != nil {
        r.Events.Emit("fail", errProps)
    }
    return changeRedisState(
        func(*Redis) bool { return true },
        "Redis can fail from any state",
        TransitionFail,
        r,
    )
}

// Convenience helpers equivalent to connectRedis / disconnectRedis in TS.

func ConnectRedis(r *Redis) *Redis {
    return changeRedisState(
        func(r *Redis) bool { return r.States.Disconnected || r.States.Errored },
        "Redis needs to be disconnected or errored to be connected",
        TransitionConnect,
        r,
    )
}

func DisconnectRedis(r *Redis) *Redis {
    return changeRedisState(
        func(r *Redis) bool { return r.States.Connected },
        "Redis needs to be connected to be disconnected",
        TransitionDisconnect,
        r,
    )
}
