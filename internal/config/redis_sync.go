package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/charmbracelet/log"
	"github.com/redis/go-redis/v9"
)

const (
	redisConfigKey     = "maglane:config:settings"
	redisConfigChannel = "maglane:config:updates"
	redisOpTimeout     = 5 * time.Second

	// configCommitAttempts bounds the retries after another instance changed
	// the shared configuration between a read and its commit.
	configCommitAttempts = 5
)

var errConfigConflict = errors.New("config: shared configuration changed during the update")

type redisSyncState struct {
	mu     sync.RWMutex
	client *redis.Client
	ctx    context.Context
	cancel context.CancelFunc
}

var globalRedisSync redisSyncState

// EnableRedisSynchronization adopts the shared configuration, or seeds it when
// Redis has none, and then follows updates from other instances. After an error
// nothing was enabled and the local settings stay active; callers retry.
func EnableRedisSynchronization(ctx context.Context, client *redis.Client) error {
	if client == nil {
		return errors.New("config: redis client is nil")
	}

	if ctx == nil {
		ctx = context.Background()
	}

	// No save may land between adopting the shared configuration and
	// registering the client, because it would miss Redis.
	configMu.Lock()
	defer configMu.Unlock()

	if RedisSynchronizationEnabled() {
		return nil
	}
	if err := adoptSharedConfig(ctx, client); err != nil {
		return err
	}

	syncCtx, cancel := context.WithCancel(ctx)

	globalRedisSync.mu.Lock()
	globalRedisSync.client = client
	globalRedisSync.ctx = syncCtx
	globalRedisSync.cancel = cancel
	globalRedisSync.mu.Unlock()

	go subscribeToConfigUpdates(syncCtx, client)
	return nil
}

// RedisSynchronizationEnabled reports whether this instance has adopted the
// shared configuration.
func RedisSynchronizationEnabled() bool {
	globalRedisSync.mu.RLock()
	defer globalRedisSync.mu.RUnlock()
	return globalRedisSync.client != nil
}

// adoptSharedConfig requires configMu. It writes to Redis only when the read
// succeeded and found no configuration, and only if that is still true when
// the seed arrives, so a failed read or a concurrent start replaces nothing.
func adoptSharedConfig(ctx context.Context, client *redis.Client) error {
	for range configCommitAttempts {
		raw, err := readSharedConfig(ctx, client)
		if err != nil {
			return err
		}

		if raw == "" {
			payload, err := json.Marshal(GetConfig())
			if err != nil {
				return fmt.Errorf("config: serialize configuration for redis: %w", err)
			}
			if err := commitSharedConfig(ctx, client, raw, payload); !errors.Is(err, errConfigConflict) {
				return err
			}
			continue
		}

		cfg, err := decodeConfig([]byte(raw))
		if err == nil {
			err = applyConfigUpdateLocked(cfg, configUpdateOptions{persistToFile: true, committed: true, source: "redis"})
		}
		if err != nil {
			// Reading it again cannot help. An admin save replaces it.
			log.Error("Config sync: shared configuration is unusable, keeping the local settings", "error", err)
		}
		return nil
	}
	return errConfigConflict
}

// readSharedConfig returns an empty string when Redis has no configuration.
func readSharedConfig(ctx context.Context, client *redis.Client) (string, error) {
	opCtx, cancel := context.WithTimeout(ctx, redisOpTimeout)
	defer cancel()

	raw, err := client.Get(opCtx, redisConfigKey).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return "", fmt.Errorf("config: read shared configuration: %w", err)
	}
	return raw, nil
}

func subscribeToConfigUpdates(ctx context.Context, client *redis.Client) {
	pubsub := client.Subscribe(ctx, redisConfigChannel)
	defer pubsub.Close()

	for {
		msg, err := pubsub.ReceiveMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, redis.ErrClosed) || ctx.Err() != nil {
				return
			}
			log.Error("Config sync: subscription error", "error", err)
			time.Sleep(time.Second)
			continue
		}

		cfg, err := decodeConfig([]byte(msg.Payload))
		if err != nil {
			log.Error("Config sync: invalid payload", "error", err)
			continue
		}

		if err := applyConfigUpdate(cfg, configUpdateOptions{persistToFile: true, committed: true, source: "redis"}); err != nil {
			log.Error("Config sync: failed to apply remote update", "error", err)
		}
	}
}

// sharedConfigClient returns a nil client while synchronization is disabled.
func sharedConfigClient() (context.Context, *redis.Client) {
	globalRedisSync.mu.RLock()
	client := globalRedisSync.client
	ctx := globalRedisSync.ctx
	globalRedisSync.mu.RUnlock()

	if ctx == nil || ctx.Err() != nil {
		ctx = context.Background()
	}
	return ctx, client
}

// broadcastConfigUpdate commits payload to Redis if Redis still holds base. It
// reports false without an error while synchronization is disabled.
func broadcastConfigUpdate(base string, payload []byte) (bool, error) {
	ctx, client := sharedConfigClient()
	if client == nil {
		return false, nil
	}
	if err := commitSharedConfig(ctx, client, base, payload); err != nil {
		return false, err
	}
	return true, nil
}

// commitConfigScript replaces the shared configuration if it still equals
// ARGV[1], which is empty when the key must not exist, and announces it. SET is
// the commit, so a refused PUBLISH is returned as text instead of raised.
var commitConfigScript = redis.NewScript(`
if (redis.call('GET', KEYS[1]) or '') ~= ARGV[1] then
	return 'conflict'
end
redis.call('SET', KEYS[1], ARGV[2])
local announced = redis.pcall('PUBLISH', ARGV[3], ARGV[2])
if type(announced) == 'table' and announced.err then
	return announced.err
end
return 'committed'
`)

func commitSharedConfig(ctx context.Context, client *redis.Client, base string, payload []byte) error {
	opCtx, cancel := context.WithTimeout(ctx, redisOpTimeout)
	defer cancel()

	result, err := commitConfigScript.Run(opCtx, client, []string{redisConfigKey}, base, payload, redisConfigChannel).Text()
	if err != nil {
		// Redis may have committed before the reply was lost.
		stored, readErr := readSharedConfig(ctx, client)
		if readErr != nil {
			return fmt.Errorf("config: commit shared configuration, outcome unknown: %w", errors.Join(err, readErr))
		}
		if stored != string(payload) {
			return fmt.Errorf("config: commit shared configuration: %w", err)
		}
		return nil
	}

	switch result {
	case "committed":
	case "conflict":
		return errConfigConflict
	default:
		log.Error("Config sync: configuration saved but not announced; other instances load it with their next update or restart", "error", result)
	}
	return nil
}
