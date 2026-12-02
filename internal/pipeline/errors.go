package pipeline

import (
	"time"

	"github.com/asishmindfire/data-processing-pipeline/internal/models"
	"github.com/asishmindfire/data-processing-pipeline/internal/store"
)

// RunErrorCollector listens on errorCh and saves every error to the error store
func RunErrorCollector(
	errorCh <-chan models.PipelineError,
	errorStore *store.ErrorStore,
	doneCh chan<- struct{},
) {
	go func() {
		defer close(doneCh)

		for pipelineErr := range errorCh {
			// ensure timestamp is set
			if pipelineErr.Timestamp.IsZero() {
				pipelineErr.Timestamp = time.Now()
			}

			// save to error store (memory + SQLite)
			errorStore.Append(&pipelineErr)
		}
	}()
}
