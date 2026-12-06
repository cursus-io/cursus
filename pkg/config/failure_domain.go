package config

import "fmt"

// ValidateBrokerFailureDomain accepts portable rack and availability-zone labels.
// An empty label is valid for existing clusters without failure-domain metadata.
func ValidateBrokerFailureDomain(label string) error {
	if len(label) > 128 {
		return fmt.Errorf("broker_failure_domain must be at most 128 characters")
	}
	for i := 0; i < len(label); i++ {
		c := label[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			c == '-' || c == '_' || c == '.' {
			continue
		}
		return fmt.Errorf("broker_failure_domain must contain only ASCII letters, digits, hyphens, underscores, or periods")
	}
	return nil
}
