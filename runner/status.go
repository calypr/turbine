package runner

import (
	generated_wes "github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/internal/tesclient"
)

// MapTESStatus maps a GA4GH TES task status to the equivalent WES run state.
// It is the shared state translation used by runners that dispatch to a TES
// (Funnel) backend, such as the Nextflow runner.
func MapTESStatus(tes string) generated_wes.State {
	switch tes {
	case tesclient.StatusComplete:
		return generated_wes.COMPLETE
	case tesclient.StatusExecutorErr:
		return generated_wes.EXECUTORERROR
	case tesclient.StatusSystemErr:
		return generated_wes.SYSTEMERROR
	case tesclient.StatusCanceled, tesclient.StatusCanceling:
		return generated_wes.CANCELED
	case tesclient.StatusPreempted:
		return generated_wes.PREEMPTED
	case tesclient.StatusPaused:
		return generated_wes.PAUSED
	case tesclient.StatusQueued:
		return generated_wes.QUEUED
	case tesclient.StatusRunning:
		return generated_wes.RUNNING
	default:
		return generated_wes.UNKNOWN
	}
}
