package utils

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestValidateBaseName(t *testing.T) {
	tests := []struct {
		name    string
		base    string
		wantErr bool
		errMsg  string
	}{
		{
			name:    "valid simple name",
			base:    "my_base",
			wantErr: false,
		},
		{
			name:    "valid alphanumeric with hyphen and underscore",
			base:    "project-alpha_1",
			wantErr: false,
		},
		{
			name:    "valid with dot in middle",
			base:    "base.v1",
			wantErr: false,
		},
		{
			name:    "valid chinese characters",
			base:    "客户管理_2026",
			wantErr: false,
		},
		{
			name:    "valid starting with underscore",
			base:    "_internal",
			wantErr: false,
		},
		{
			name:    "empty string",
			base:    "",
			wantErr: true,
			errMsg:  "base name is required",
		},
		{
			name:    "whitespace only",
			base:    "   ",
			wantErr: true,
			errMsg:  "base name is required",
		},
		{
			name:    "reserved template",
			base:    "template",
			wantErr: true,
			errMsg:  "template is a reserved name",
		},
		{
			name:    "uuid not allowed",
			base:    uuid.New().String(),
			wantErr: true,
			errMsg:  "base name cannot be a uuid",
		},
		{
			name:    "starting with dot",
			base:    ".hidden",
			wantErr: false,
		},
		{
			name:    "starting with hyphen",
			base:    "-flag",
			wantErr: true,
			errMsg:  "must start with a letter, digit, dot, or underscore",
		},
		{
			name:    "ending with dot",
			base:    "base.",
			wantErr: false,
		},
		{
			name:    "dot only",
			base:    ".",
			wantErr: true,
			errMsg:  "base name cannot be dot or dot dot",
		},
		{
			name:    "dot dot",
			base:    "..",
			wantErr: true,
			errMsg:  "base name cannot be dot or dot dot",
		},
		{
			name:    "slash not allowed",
			base:    "my/base",
			wantErr: true,
			errMsg:  "invalid character '/' in base name",
		},
		{
			name:    "backslash not allowed",
			base:    `my\base`,
			wantErr: true,
			errMsg:  `invalid character '\\' in base name`,
		},
		{
			name:    "question mark not allowed",
			base:    "my?base",
			wantErr: true,
			errMsg:  "invalid character '?' in base name",
		},
		{
			name:    "colon not allowed",
			base:    "my:base",
			wantErr: true,
			errMsg:  "invalid character ':' in base name",
		},
		{
			name:    "space allowed in middle",
			base:    "my base",
			wantErr: false,
		},
		{
			name:    "multiple spaces allowed in middle",
			base:    "my project base",
			wantErr: false,
		},
		{
			name:    "space at beginning not allowed",
			base:    " my base",
			wantErr: true,
			errMsg:  "must start with a letter, digit, dot, or underscore",
		},
		{
			name:    "space at end not allowed",
			base:    "my base ",
			wantErr: true,
			errMsg:  "cannot end with a space",
		},
		{
			name:    "too long",
			base:    strings.Repeat("a", 129),
			wantErr: true,
			errMsg:  "cannot exceed 128 characters",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateBaseName(tt.base)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ValidateBaseName(%q) error = %v, wantErr %v", tt.base, err, tt.wantErr)
			}
			if tt.wantErr && tt.errMsg != "" && !strings.Contains(err.Error(), tt.errMsg) {
				t.Fatalf("ValidateBaseName(%q) error = %v, expected to contain %q", tt.base, err, tt.errMsg)
			}
		})
	}
}
