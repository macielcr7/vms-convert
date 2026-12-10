package shared

import "time"

// Clock abstracts time acquisition for use cases.
type Clock interface {
	Now() time.Time
}

// SystemClock uses the process wall clock in UTC.
type SystemClock struct{}

// Now returns the current timestamp in UTC.
func (SystemClock) Now() time.Time {
	return time.Now().UTC()
}
