package entity_test

import (
	"testing"

	"github.com/guttosm/x-wallet/services/kyc-service/internal/entity"
	"github.com/stretchr/testify/assert"
)

func TestValidCPF(t *testing.T) {
	t.Parallel()

	tests := []struct {
		cpf  string
		want bool
	}{
		{cpf: "52998224725", want: true},
		{cpf: "11144477735", want: true},
		{cpf: "39053344705", want: true},
		{cpf: "52998224726", want: false}, // second check digit wrong
		{cpf: "52998224715", want: false}, // first check digit wrong
		{cpf: "11111111111", want: false}, // check digits match, but never issued
		{cpf: "00000000000", want: false},
		{cpf: "5299822472", want: false},   // ten digits
		{cpf: "529982247250", want: false}, // twelve digits
		{cpf: "5299822472a", want: false},
		{cpf: "", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.cpf, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, entity.ValidCPF(tt.cpf))
		})
	}
}

// The results can be predicted from the CPF, for the demo and the end-to-end tests.
func TestDecide(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cpf  string
		want entity.Decision
	}{
		{name: "a valid CPF passes", cpf: "529.982.247-25", want: entity.Decision{Verified: true}},
		{name: "another valid CPF passes", cpf: "123.456.789-09", want: entity.Decision{Verified: true}},
		{name: "a valid CPF that ends in 0 is on the deny list", cpf: "987.654.321-00", want: entity.Decision{Reason: entity.ReasonDenyList}},
		{name: "invalid check digits", cpf: "529.982.247-26", want: entity.Decision{Reason: entity.ReasonInvalidCPF}},
		{name: "all the same digit", cpf: "222.222.222-22", want: entity.Decision{Reason: entity.ReasonInvalidCPF}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, entity.Decide(tt.cpf))
		})
	}
}

func TestHashCPF_IgnoresPunctuation(t *testing.T) {
	t.Parallel()

	assert.Equal(t, entity.HashCPF("52998224725"), entity.HashCPF("529.982.247-25"))
	assert.NotEqual(t, entity.HashCPF("52998224725"), entity.HashCPF("11144477735"))
	assert.Len(t, entity.HashCPF("52998224725"), 64)
}
