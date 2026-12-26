package broker

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateKey(t *testing.T) {
	tests := []struct {
		name    string
		key     string
		wantErr bool
	}{
		{name: "letters", key: "orders", wantErr: false},
		{name: "numeric", key: "0", wantErr: false},
		{name: "reserved word", key: "queues", wantErr: false},
		{name: "underscore dash", key: "a_b-c", wantErr: false},
		{name: "max length", key: strings.Repeat("a", 63), wantErr: false},
		{name: "empty", key: "", wantErr: true},
		{name: "too long", key: strings.Repeat("a", 64), wantErr: true},
		{name: "space", key: "a b", wantErr: true},
		{name: "dot", key: "a.b", wantErr: true},
		{name: "slash", key: "a/b", wantErr: true},
		{name: "sql injection", key: "x (id int); DROP TABLE queues; --", wantErr: true},
		{name: "quote", key: `a"b`, wantErr: true},
		{name: "unicode", key: "é", wantErr: true},
		{name: "trailing newline", key: "abc\n", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateKey(tc.key)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ValidateKey(%q) = nil, want error", tc.key)
				}
				if !errors.Is(err, ErrInvalidKey) {
					t.Fatalf("error %v is not ErrInvalidKey", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ValidateKey(%q) = %v, want nil", tc.key, err)
			}
		})
	}
}
