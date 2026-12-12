package e2e

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// ensembleConfig is the subset of /zookeeper/config the E2E suite inspects.
// It is parsed here instead of importing the Go implementation.
type ensembleConfig struct {
	Version int64
	Members []ensembleMember
}

type ensembleMember struct {
	ID int32
}

func parseEnsembleConfig(raw string) (*ensembleConfig, error) {
	cfg := &ensembleConfig{}
	seenVersion := false
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		switch {
		case key == "version":
			version, err := strconv.ParseUint(value, 16, 63)
			if err != nil || seenVersion {
				return nil, fmt.Errorf("invalid ZooKeeper configuration version %q", value)
			}
			cfg.Version, seenVersion = int64(version), true
		case strings.HasPrefix(key, "server."):
			idText := strings.TrimPrefix(key, "server.")
			id, err := strconv.ParseInt(idText, 10, 32)
			if err != nil || id <= 0 {
				return nil, fmt.Errorf("invalid ZooKeeper member id %q", idText)
			}
			cfg.Members = append(cfg.Members, ensembleMember{ID: int32(id)})
		}
	}
	if len(cfg.Members) == 0 || !seenVersion {
		return nil, fmt.Errorf("ZooKeeper ensemble has no dynamic configuration")
	}
	sort.Slice(cfg.Members, func(i, j int) bool { return cfg.Members[i].ID < cfg.Members[j].ID })
	return cfg, nil
}