package config

import "time"

// MaxAges is a maximum age per cluster with a default for every other cluster, for example for
// data of clusters that were removed from the configuration.
type MaxAges struct {
	Default    time.Duration
	PerCluster map[string]time.Duration
}

// For returns the maximum age of cluster, or Default if the cluster is unknown. A nil PerCluster
// is valid.
func (m MaxAges) For(cluster string) time.Duration {
	if age, known := m.PerCluster[cluster]; known {
		return age
	}
	return m.Default
}

// BufferMaxAges returns the maximum age of an unread file in logs/ per cluster.
func (c Config) BufferMaxAges() MaxAges {
	return c.maxAges(defaultBufferMaxAge, func(cluster Cluster) time.Duration { return cluster.BufferMaxAge })
}

// LiveMaxAges returns the time without change after which a live file is removed, per cluster.
func (c Config) LiveMaxAges() MaxAges {
	return c.maxAges(defaultLiveMaxAge, func(cluster Cluster) time.Duration { return cluster.LiveMaxAge })
}

func (c Config) maxAges(fallback time.Duration, age func(Cluster) time.Duration) MaxAges {
	perCluster := make(map[string]time.Duration, len(c.Clusters))
	for _, cluster := range c.Clusters {
		perCluster[cluster.Name] = age(cluster)
	}
	return MaxAges{Default: fallback, PerCluster: perCluster}
}
