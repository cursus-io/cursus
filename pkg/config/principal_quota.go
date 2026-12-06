package config

import (
	"fmt"
	"os"
	"strconv"
)

// PrincipalQuotaConfig limits each authenticated principal and the anonymous bucket.
// A zero limit disables that dimension.
type PrincipalQuotaConfig struct {
	RequestsPerSecond int `yaml:"requests_per_second" json:"requests_per_second"`
	BytesPerSecond    int `yaml:"request_bytes_per_second" json:"request_bytes_per_second"`
	MaxInflight       int `yaml:"max_inflight" json:"max_inflight"`
}

func (q *PrincipalQuotaConfig) loadEnvironment() error {
	settings := []struct {
		env   string
		value *int
	}{
		{"PRINCIPAL_QUOTA_REQUESTS_PER_SECOND", &q.RequestsPerSecond},
		{"PRINCIPAL_QUOTA_REQUEST_BYTES_PER_SECOND", &q.BytesPerSecond},
		{"PRINCIPAL_QUOTA_MAX_INFLIGHT", &q.MaxInflight},
	}
	for _, setting := range settings {
		if raw, ok := os.LookupEnv(setting.env); ok {
			value, err := strconv.Atoi(raw)
			if err != nil {
				return fmt.Errorf("%s must be an integer: %w", setting.env, err)
			}
			*setting.value = value
		}
		if *setting.value < 0 {
			return fmt.Errorf("%s must be nonnegative", setting.env)
		}
	}
	return nil
}
