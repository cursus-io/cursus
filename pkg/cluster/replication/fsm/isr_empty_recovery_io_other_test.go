//go:build !windows && !linux

package fsm

func sampleConsumerRecoveryProcess() consumerRecoveryProcessSample {
	return consumerRecoveryProcessSample{}
}
