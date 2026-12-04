package runner

import (
	"github.com/calypr/turbine/pkg/client/tes"
	generated_wes "github.com/calypr/turbine/pkg/server/generated/wes"
)

// MapTESStatus maps a GA4GH TES task status to the equivalent WES run state.
// It is the shared state translation used by runners that dispatch to a TES
// (Funnel) backend, such as the Nextflow runner.
func MapTESStatus(status string) generated_wes.State {
	switch status {
	case tes.StatusComplete:
		return generated_wes.COMPLETE
	case tes.StatusExecutorErr:
		return generated_wes.EXECUTORERROR
	case tes.StatusSystemErr:
		return generated_wes.SYSTEMERROR
	case tes.StatusCanceled, tes.StatusCanceling:
		return generated_wes.CANCELED
	case tes.StatusPreempted:
		return generated_wes.PREEMPTED
	case tes.StatusPaused:
		return generated_wes.PAUSED
	case tes.StatusQueued:
		return generated_wes.QUEUED
	case tes.StatusRunning:
		return generated_wes.RUNNING
	default:
		return generated_wes.UNKNOWN
	}
}
