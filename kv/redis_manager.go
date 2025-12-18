package redis

import (
    "context"
    "log/slog"
    "math"
    "sync"
    "time"

    goredis "github.com/redis/go-redis/v9"
)

type ManagerConfig struct {
    ID            string
    RedisURL      string
    RetryMinDelay time.Duration
    RetryMaxDelay time.Duration
}

type ManagerState struct {
    Connected    bool
    Disconnected bool
    Errored      bool
}

type Manager struct {
    mu sync.Mutex

    id       string
    url      string
    pub      *goredis.Client
    sub      *goredis.Client
    state    ManagerState
    lastErr  error
    retryCnt int

    retryMin time.Duration
    retryMax time.Duration
    retryT   *time.Timer

    OnConnect    func(*Manager)
    OnDisconnect func(*Manager)
    OnFail       func(*Manager, error)
}

var mgrLogger = slog.Default()

func NewManager(cfg ManagerConfig) *Manager {
    m := &Manager{
        id:  cfg.ID,
        url: cfg.RedisURL,
        pub: goredis.NewClient(&goredis.Options{Addr: cfg.RedisURL}),
        sub: goredis.NewClient(&goredis.Options{Addr: cfg.RedisURL}),
        state: ManagerState{
            Disconnected: true,
        },
        retryMin: cfg.RetryMinDelay,
        retryMax: cfg.RetryMaxDelay,
    }

    if m.retryMin == 0 {
        m.retryMin = time.Second
    }
    if m.retryMax == 0 {
        m.retryMax = time.Minute
    }

    return m
}

func (m *Manager) StateString() string {
    m.mu.Lock()
    s := m.state
    m.mu.Unlock()

    switch {
    case s.Errored:
        return "errored"
    case s.Disconnected:
        return "disconnected"
    case s.Connected:
        return "connected"
    default:
        return "unknown"
    }
}

func (m *Manager) Connect(ctx context.Context) error {
    m.mu.Lock()
    if m.state.Connected {
        mgrLogger.Warn("redis connect called while already connected", "id", m.id)
        m.mu.Unlock()
        return nil
    }
    currentID := m.id
    m.mu.Unlock()

    if err := m.pub.Ping(ctx).Err(); err != nil {
        m.fail(err)
        return err
    }
    if err := m.sub.Ping(ctx).Err(); err != nil {
        m.fail(err)
        return err
    }

    m.mu.Lock()
    m.state = ManagerState{Connected: true}
    m.retryCnt = 0
    if m.retryT != nil {
        m.retryT.Stop()
        m.retryT = nil
    }
    onConnect := m.OnConnect
    m.mu.Unlock()

    mgrLogger.Info("redis connected", "id", currentID)
    if onConnect != nil {
        onConnect(m)
    }

    return nil
}

func (m *Manager) Disconnect(ctx context.Context) error {
    m.mu.Lock()
    if m.state.Disconnected {
        mgrLogger.Warn("redis disconnect called while already disconnected", "id", m.id)
        m.mu.Unlock()
        return nil
    }
    currentID := m.id
    m.mu.Unlock()

    if err := m.pub.Close(); err != nil {
        mgrLogger.Warn("error disconnecting publisher", "id", currentID, "err", err)
    }
    if err := m.sub.Close(); err != nil {
        mgrLogger.Warn("error disconnecting subscriber", "id", currentID, "err", err)
    }

    m.mu.Lock()
    m.state = ManagerState{Disconnected: true}
    if m.retryT != nil {
        m.retryT.Stop()
        m.retryT = nil
    }
    onDisconnect := m.OnDisconnect
    m.mu.Unlock()

    mgrLogger.Info("redis disconnected", "id", currentID)
    if onDisconnect != nil {
        onDisconnect(m)
    }

    return nil
}

func (m *Manager) Fail(err error) {
    if err == nil {
        return
    }
    m.fail(err)
}

func (m *Manager) fail(err error) {
    m.mu.Lock()
    m.state = ManagerState{Errored: true}
    m.lastErr = err
    delay := m.nextRetryDelayLocked()
    m.scheduleRetryLocked(delay)
    currentID := m.id
    onFail := m.OnFail
    m.mu.Unlock()

    mgrLogger.Warn("redis failed", "id", currentID, "err", err, "retry_in", delay)
    if onFail != nil {
        onFail(m, err)
    }
}

func (m *Manager) nextRetryDelayLocked() time.Duration {
    d := time.Duration(float64(m.retryMin) * math.Pow(2, float64(m.retryCnt)))
    if d > m.retryMax {
        d = m.retryMax
    }
    m.retryCnt++
    return d
}

func (m *Manager) scheduleRetryLocked(delay time.Duration) {
    if m.retryT != nil {
        m.retryT.Stop()
    }
    m.retryT = time.AfterFunc(delay, func() {
        _ = m.Connect(context.Background())
    })
}
