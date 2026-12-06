package config

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateBrokerFailureDomain(t *testing.T) {
	for _, label := range []string{"", "Region-az.1_floor2", strings.Repeat("x", 128)} {
		require.NoError(t, ValidateBrokerFailureDomain(label))
	}
	for _, label := range []string{"az east", "az/east", "東", strings.Repeat("x", 129)} {
		require.Error(t, ValidateBrokerFailureDomain(label))
	}
}

func TestLoadConfigRejectsInvalidFailureDomain(t *testing.T) {
	_, err := loadBootstrapTestConfig(t, "yaml", "broker_failure_domain: invalid zone")
	require.ErrorContains(t, err, "broker_failure_domain")
}
