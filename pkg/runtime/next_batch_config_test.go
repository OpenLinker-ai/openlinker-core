package runtime

import "time"

func (h *RuntimeHTTPController) UseBatchLeaseForTesting(duration time.Duration) func() {
	svc := h.dependencies.Leases.(*RuntimeLeaseService)
	original := svc.config.LeaseTTL
	svc.config.LeaseTTL = duration
	return func() { svc.config.LeaseTTL = original }
}
