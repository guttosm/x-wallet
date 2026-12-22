package entity_test

import (
	"testing"

	"github.com/guttosm/x-wallet/services/kyc-service/internal/entity"
	"github.com/stretchr/testify/assert"
)

func TestDecision_Code(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cpf  string
		want string
	}{
		{name: "verified has none", cpf: "52998224725", want: ""},
		{name: "invalid", cpf: "123", want: "invalid_cpf"},
		{name: "on the deny list", cpf: "98765432100", want: "deny_list"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, entity.Decide(tt.cpf).Code())
		})
	}
}
