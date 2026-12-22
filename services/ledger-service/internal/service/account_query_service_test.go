package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/service"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- Mock for the read side of the ledger, so the paging rules are tested on their own ---

type mockAccountQueryRepository struct {
	account *entity.Account
	balance *entity.AccountBalance
	lines   []entity.StatementLine // the postings of the account, newest first
	err     error

	gotBefore int64
	gotLimit  int
	listed    bool
}

func (m *mockAccountQueryRepository) FindAccount(_ context.Context, _ string) (*entity.Account, error) {
	return m.account, m.err
}

func (m *mockAccountQueryRepository) FindBalance(_ context.Context, _ string) (*entity.AccountBalance, error) {
	return m.balance, m.err
}

func (m *mockAccountQueryRepository) FindStatement(_ context.Context, _ string, before int64, limit int) ([]entity.StatementLine, error) {
	m.gotBefore, m.gotLimit, m.listed = before, limit, true

	lines := m.lines
	if len(lines) > limit {
		lines = lines[:limit]
	}

	return lines, m.err
}

// statementLines builds n postings, newest first: the ids go from n down to 1.
func statementLines(n int) []entity.StatementLine {
	lines := make([]entity.StatementLine, 0, n)
	for id := int64(n); id >= 1; id-- {
		lines = append(lines, entity.StatementLine{PostingID: id, Side: entity.Credit, Amount: id, Currency: "BRL"})
	}

	return lines
}

func TestAccountQueryService_Balance(t *testing.T) {
	t.Parallel()

	balance := &entity.AccountBalance{AccountID: "acc-001", Currency: "BRL", Balance: 8500}
	failure := errors.New("connection refused")

	tests := []struct {
		name    string
		repo    *mockAccountQueryRepository
		want    *entity.AccountBalance
		wantErr error
	}{
		{name: "the balance of the account", repo: &mockAccountQueryRepository{balance: balance}, want: balance},
		{name: "an account that does not exist", repo: &mockAccountQueryRepository{}, wantErr: service.ErrAccountNotFound},
		{name: "a query that fails", repo: &mockAccountQueryRepository{err: failure}, wantErr: failure},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := service.NewAccountQueryService(tt.repo).Balance(context.Background(), "acc-001")

			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestAccountQueryService_Statement_Pages(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		postings  int
		after     int64
		limit     int
		wantLines int
		wantNext  int64
	}{
		{name: "an account with no postings is an empty last page", postings: 0, limit: 3, wantLines: 0, wantNext: 0},
		{name: "fewer postings than the limit is the last page", postings: 2, limit: 3, wantLines: 2, wantNext: 0},
		{name: "exactly the limit is the last page", postings: 3, limit: 3, wantLines: 3, wantNext: 0},
		{name: "one posting more than the limit leaves a next page", postings: 4, limit: 3, wantLines: 3, wantNext: 2},
		{name: "many more than the limit leaves a next page", postings: 50, limit: 20, wantLines: 20, wantNext: 31},
		{name: "the smallest page", postings: 2, limit: 1, wantLines: 1, wantNext: 2},
		{name: "the largest page", postings: 101, limit: service.MaxStatementLimit, wantLines: 100, wantNext: 2},
		{name: "the page continues after the posting given", postings: 3, after: 77, limit: 3, wantLines: 3, wantNext: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			repo := &mockAccountQueryRepository{account: &entity.Account{ID: "acc-001"}, lines: statementLines(tt.postings)}

			page, err := service.NewAccountQueryService(repo).Statement(context.Background(), "acc-001", tt.after, tt.limit)

			require.NoError(t, err)
			assert.Len(t, page.Lines, tt.wantLines)
			assert.Equal(t, tt.wantNext, page.Next)

			if tt.wantNext != 0 {
				assert.Equal(t, page.Lines[len(page.Lines)-1].PostingID, page.Next, "The next page continues after the last line of this one")
			}

			assert.Equal(t, tt.limit+1, repo.gotLimit, "One posting more is asked for, to know whether there is a next page")
			assert.Equal(t, tt.after, repo.gotBefore)
		})
	}
}

func TestAccountQueryService_Statement_Refused(t *testing.T) {
	t.Parallel()

	failure := errors.New("connection refused")
	known := &entity.Account{ID: "acc-001"}

	tests := []struct {
		name    string
		repo    *mockAccountQueryRepository
		after   int64
		limit   int
		wantErr error
	}{
		{name: "a limit of zero", repo: &mockAccountQueryRepository{account: known}, limit: 0, wantErr: service.ErrInvalidStatementQuery},
		{name: "a negative limit", repo: &mockAccountQueryRepository{account: known}, limit: -1, wantErr: service.ErrInvalidStatementQuery},
		{name: "a limit above the maximum", repo: &mockAccountQueryRepository{account: known}, limit: service.MaxStatementLimit + 1, wantErr: service.ErrInvalidStatementQuery},
		{name: "a negative posting to continue after", repo: &mockAccountQueryRepository{account: known}, after: -1, limit: 3, wantErr: service.ErrInvalidStatementQuery},
		{name: "an account that does not exist", repo: &mockAccountQueryRepository{}, limit: 3, wantErr: service.ErrAccountNotFound},
		{name: "a query that fails", repo: &mockAccountQueryRepository{err: failure}, limit: 3, wantErr: failure},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			page, err := service.NewAccountQueryService(tt.repo).Statement(context.Background(), "acc-001", tt.after, tt.limit)

			require.ErrorIs(t, err, tt.wantErr)
			assert.Nil(t, page)
			assert.False(t, tt.repo.listed, "Nothing is listed for a page that is refused")
		})
	}
}
