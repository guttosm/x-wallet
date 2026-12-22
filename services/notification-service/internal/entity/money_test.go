package entity_test

import (
	"testing"

	"github.com/guttosm/x-wallet/services/notification-service/internal/entity"
	"github.com/stretchr/testify/assert"
)

func TestFormatAmount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		currency string
		minor    int64
		want     string
	}{
		{"BRL", 1500, "R$ 15,00"},
		{"BRL", 5, "R$ 0,05"},
		{"BRL", 123456, "R$ 1.234,56"},
		{"BRL", 100000000, "R$ 1.000.000,00"},
		{"BRL", -2550, "-R$ 25,50"},
		{"USD", 123456, "USD 1,234.56"},
		{"USD", 99, "USD 0.99"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, entity.FormatAmount(tt.currency, tt.minor))
		})
	}
}
