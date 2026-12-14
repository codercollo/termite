package config

import (
	"strings"
	"time"

	"github.com/spf13/viper"
)

type Config struct {
	NodeID             string        `mapstructure:"NODE_ID"`
	Zone               string        `mapstructure:"ZONE"`
	GRPCAddr           string        `mapstructure:"GRPC_ADDR"`
	HTTPAddr           string        `mapstructure:"HTTP_ADDR"`
	Seeds              []string      `mapstructure:"SEEDS"`
	DataDir            string        `mapstructure:"DATA_DIR"`
	MemtableFlushBytes int64         `mapstructure:"MEMTABLE_FLUSH_BYTES"`
	TombstoneTTLHours  int           `mapstructure:"TOMBSTONE_TTL_HOURS"`
	ReplicaFactor      int           `mapstructure:"REPLICA_FACTOR"`
	WriteQuorum        int           `mapstructure:"WRITE_QUORUM"`
	ReadQuorum         int           `mapstructure:"READ_QUORUM"`
	VNodesPerNode      int           `mapstructure:"VNODES_PER_NODE"`
	SloppyQuorum       bool          `mapstructure:"SLOPPY_QUORUM"`
	APIKey             string        `mapstructure:"API_KEY"`
	TLSCACert          string        `mapstructure:"TLS_CA_CERT"`
	TLSServerCert      string        `mapstructure:"TLS_SERVER_CERT"`
	TLSServerKey       string        `mapstructure:"TLS_SERVER_KEY"`
	LogLevel           string        `mapstructure:"LOG_LEVEL"`
	ShutdownTimeout    time.Duration `mapstructure:"SHUTDOWN_TIMEOUT"`
}

func Load(envFile string) (Config, error) {
	v := viper.New()

	v.SetDefault("NODE_ID", "node-1")
	v.SetDefault("ZONE", "zone-a")
	v.SetDefault("GRPC_ADDR", ":9090")
	v.SetDefault("HTTP_ADDR", ":8080")
	v.SetDefault("SEEDS", "")
	v.SetDefault("DATA_DIR", "./data/node-1")
	v.SetDefault("MEMTABLE_FLUSH_BYTES", int64(4*1024*1024))
	v.SetDefault("TOMBSTONE_TTL_HOURS", 168)
	v.SetDefault("REPLICA_FACTOR", 3)
	v.SetDefault("WRITE_QUORUM", 2)
	v.SetDefault("READ_QUORUM", 2)
	v.SetDefault("VNODES_PER_NODE", 128)
	v.SetDefault("SLOPPY_QUORUM", true)
	v.SetDefault("API_KEY", "")
	v.SetDefault("LOG_LEVEL", "info")
	v.SetDefault("SHUTDOWN_TIMEOUT", 10*time.Second)

	if envFile != "" {
		v.SetConfigFile(envFile)
		_ = v.ReadInConfig()
	}

	v.AutomaticEnv()

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return Config{}, err
	}

	rawSeeds := v.GetString("SEEDS")
	if rawSeeds != "" {
		parts := strings.Split(rawSeeds, ",")
		cfg.Seeds = cfg.Seeds[:0]
		for _, p := range parts {
			if s := strings.TrimSpace(p); s != "" {
				cfg.Seeds = append(cfg.Seeds, s)
			}
		}
	}

	return cfg, nil
}
