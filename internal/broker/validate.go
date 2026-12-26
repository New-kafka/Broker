package broker

import (
	"fmt"
	"regexp"
)

var keyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,63}$`)

// ValidateKey accepts only names that are safe to use as a queue identifier.
// Names are never interpolated into SQL, but the pattern keeps them bounded and
// predictable for clients and logs.
func ValidateKey(key string) error {
	if !keyPattern.MatchString(key) {
		return fmt.Errorf("%w: must match %s", ErrInvalidKey, keyPattern.String())
	}
	return nil
}
