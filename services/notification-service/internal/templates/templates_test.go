package templates_test

import (
	"testing"

	"github.com/guttosm/x-wallet/services/notification-service/internal/templates"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRender(t *testing.T) {
	t.Parallel()

	data := templates.Data{
		Name: "Maria", AccountID: "wal-1", Amount: "R$ 15,00", Counterparty: "acc-002",
		Reason: "destination account is blocked", Reference: "t-1",
	}

	tests := []struct {
		kind        string
		wantSubject string
		wantBody    []string
	}{
		{templates.Welcome, "Bem-vindo à X Wallet, Maria", []string{"wal-1", "Olá, Maria"}},
		{templates.TransferSent, "Transferência de R$ 15,00 concluída", []string{"acc-002", "R$ 15,00"}},
		{templates.TransferReceived, "Você recebeu R$ 15,00", []string{"acc-002"}},
		{templates.TransferReversed, "Transferência de R$ 15,00 estornada", []string{"destination account is blocked", "acc-002"}},
	}

	for _, tt := range tests {
		t.Run(tt.kind, func(t *testing.T) {
			t.Parallel()

			subject, html, err := templates.Render(tt.kind, data)

			require.NoError(t, err)
			assert.Equal(t, tt.wantSubject, subject)
			assert.Contains(t, html, "<!doctype html>")
			assert.Contains(t, html, "Ref. t-1")

			for _, want := range tt.wantBody {
				assert.Contains(t, html, want)
			}
		})
	}
}

func TestRender_EscapesWhatItIsGiven(t *testing.T) {
	t.Parallel()

	_, html, err := templates.Render(templates.Welcome, templates.Data{Name: `<script>alert("x")</script>`})

	require.NoError(t, err)
	assert.NotContains(t, html, "<script>")
	assert.Contains(t, html, "&lt;script&gt;")
}

func TestRender_UnknownKind(t *testing.T) {
	t.Parallel()

	_, _, err := templates.Render("birthday", templates.Data{})

	require.Error(t, err)
}
