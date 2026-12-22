package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
)

// The size of a page of the statement.
const (
	// DefaultStatementLimit is how many postings a page has when the client does not say.
	DefaultStatementLimit = 20

	// MaxStatementLimit is the most postings a page may have.
	MaxStatementLimit = 100
)

var (
	// ErrAccountNotFound is returned when there is no account with the id asked for.
	ErrAccountNotFound = errors.New("account not found")

	// ErrInvalidStatementQuery is returned when a page of the statement cannot be read as asked.
	ErrInvalidStatementQuery = errors.New("invalid statement query")
)

// AccountQueryService defines the interface for reading the balance and the statement of an account.
type AccountQueryService interface {
	// Balance reads the derived balance of an account.
	//
	// It returns the balance, zero for an account with no postings. The error is ErrAccountNotFound
	// if there is no such account.
	Balance(ctx context.Context, accountID string) (*entity.AccountBalance, error)

	// Statement reads one page of the postings of an account, newest first.
	//
	//   - after: the posting the page continues after, as given in the Next of the page before.
	//     Zero for the first page.
	//   - limit: how many postings the page has at most, from 1 to MaxStatementLimit.
	//
	// It returns the page. Its Next is zero when it is the last one. The error is
	// ErrInvalidStatementQuery for a limit or a posting out of range, ErrAccountNotFound if there
	// is no such account.
	Statement(ctx context.Context, accountID string, after int64, limit int) (*entity.StatementPage, error)
}

type accountQueryService struct {
	repo AccountQueryRepository
}

// NewAccountQueryService creates a new instance of AccountQueryService.
func NewAccountQueryService(repo AccountQueryRepository) AccountQueryService {
	return &accountQueryService{repo: repo}
}

// Balance reads the derived balance of an account.
//
// It returns the balance, zero for an account with no postings. The error is ErrAccountNotFound if
// there is no such account.
func (s *accountQueryService) Balance(ctx context.Context, accountID string) (*entity.AccountBalance, error) {
	balance, err := s.repo.FindBalance(ctx, accountID)
	if err != nil {
		return nil, err
	}

	if balance == nil {
		return nil, ErrAccountNotFound
	}

	return balance, nil
}

// Statement reads one page of the postings of an account, newest first.
//
//   - Asks the repository for one posting more than the page holds. If it comes, there is a next
//     page, and it is left out of this one, so the client is never sent to an empty page.
//   - An account that exists and has no postings is an empty page, not ErrAccountNotFound.
//   - after: the posting the page continues after. Zero for the first page.
//   - limit: how many postings the page has at most, from 1 to MaxStatementLimit.
//
// It returns the page. Its Next is zero when it is the last one. The error is
// ErrInvalidStatementQuery for a limit or a posting out of range, ErrAccountNotFound if there is no
// such account.
func (s *accountQueryService) Statement(ctx context.Context, accountID string, after int64, limit int) (*entity.StatementPage, error) {
	switch {
	case limit < 1 || limit > MaxStatementLimit:
		return nil, fmt.Errorf("%w: limit must be from 1 to %d", ErrInvalidStatementQuery, MaxStatementLimit)
	case after < 0:
		return nil, fmt.Errorf("%w: the posting to continue after cannot be negative", ErrInvalidStatementQuery)
	}

	account, err := s.repo.FindAccount(ctx, accountID)
	if err != nil {
		return nil, err
	}

	if account == nil {
		return nil, ErrAccountNotFound
	}

	lines, err := s.repo.FindStatement(ctx, accountID, after, limit+1)
	if err != nil {
		return nil, err
	}

	page := &entity.StatementPage{Lines: lines}

	if len(lines) > limit {
		page.Lines = lines[:limit]
		page.Next = page.Lines[limit-1].PostingID
	}

	return page, nil
}
