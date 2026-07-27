package engine

import (
	"context"
	"fmt"

	"github.com/deziss/movexa/pkg/connector"
)

// discoverAll streams sess's full recursive tree into a key->Object map.
//
// Phase 1 simplification: this holds the full listing in memory rather than
// the DB-side staging + SQL-diff approach docs/ENGINE.md describes for
// internet-scale (100M+ object) trees. For the tree sizes Phase 1 actually
// exercises (local directories, single S3 prefixes, one SSH host) an in-
// memory map is simpler and correct; see docs/DEFERRED.md for the
// follow-up once a workload actually needs true streaming-scale diffing.
// Directory entries are kept in the map (their content never differs, but
// Plan uses their presence to decide whether Mkdir is needed at the
// destination).
func discoverAll(ctx context.Context, sess connector.Session) (map[string]connector.Object, error) {
	objs := make(map[string]connector.Object)
	for obj, err := range sess.Discover(ctx, connector.DiscoverOpts{Recursive: true}) {
		if err != nil {
			return nil, fmt.Errorf("engine: discover: %w", err)
		}
		objs[obj.Key] = obj
	}
	return objs, nil
}
