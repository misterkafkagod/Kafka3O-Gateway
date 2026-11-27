package identity

import (
	"errors"
	"testing"
)

func TestValidateLocalPasswordMinimumLength(t *testing.T) {
	for _, valid := range []string{"123456", "ççççç1"} {
		if err := ValidateLocalPassword(valid); err != nil {
			t.Errorf("%q: %v", valid, err)
		}
	}
	for _, invalid := range []string{"12345", "çççç1", "      "} {
		if err := ValidateLocalPassword(invalid); !errors.Is(err, ErrInvalidPassword) {
			t.Errorf("%q: got %v", invalid, err)
		}
	}
}
