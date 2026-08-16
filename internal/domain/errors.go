package domain

import "errors"

var (
	ErrNotFound        = errors.New("not found")
	ErrConflict        = errors.New("conflict")
	ErrEndpointEnabled = errors.New("endpoint must be disabled before deletion")
	ErrLeaseLost       = errors.New("lease lost")
	ErrPoolClosed      = errors.New("worker pool is not accepting jobs")
)
