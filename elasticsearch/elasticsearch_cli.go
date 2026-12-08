package elasticsearch

import (
	"context"
	"sync"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"go.uber.org/zap"
)

// DefaultVersionCheckTimeout bounds the version check done by ReplaceGlobals and CheckVersion
const DefaultVersionCheckTimeout = 10 * time.Second

var (
	_globalMu     sync.RWMutex
	_globalC      *elasticsearch.TypedClient
	_globalConfig elasticsearch.Config

	versionCheckTimeout = DefaultVersionCheckTimeout
)

// Credentials is used to store the elasticsearch credentials
type Credentials struct {
	URLs []string
}

// C returns the elasticsearch client singleton
func C() *elasticsearch.TypedClient {
	_globalMu.RLock()
	client := _globalC
	_globalMu.RUnlock()
	return client
}

// ReplaceGlobals affect new elasticsearch credentials and connection to the global repository singleton.
// The version of the server is then logged. This check is bounded by DefaultVersionCheckTimeout and runs outside
// the global lock, so that a server which accepts the connection but never answers does not block C().
// Its failure is only logged: the client is replaced anyway.
func ReplaceGlobals(config elasticsearch.Config) error {
	client, err := elasticsearch.NewTypedClient(config)
	if err != nil {
		return err
	}
	_globalMu.Lock()
	_globalConfig = config
	_globalC = client
	_globalMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), versionCheckTimeout)
	defer cancel()
	_ = checkVersion(ctx, client)
	return nil
}

// CheckVersion logs the version of the client and of the server, with DefaultVersionCheckTimeout as timeout
func CheckVersion() error {
	ctx, cancel := context.WithTimeout(context.Background(), versionCheckTimeout)
	defer cancel()
	return CheckVersionContext(ctx)
}

// CheckVersionContext logs the version of the client and of the server. The request is bounded by ctx.
func CheckVersionContext(ctx context.Context) error {
	return checkVersion(ctx, C())
}

func checkVersion(ctx context.Context, client *elasticsearch.TypedClient) error {
	response, err := client.Info().Do(ctx)
	if err != nil {
		zap.L().Error("Cannot get elasticsearch infos", zap.Error(err))
		return err
	}
	zap.L().Info("Elasticsearch Client", zap.String("version", elasticsearch.Version))
	zap.L().Info("Elasticsearch Server", zap.String("version", response.Version.Int))
	return nil
}
