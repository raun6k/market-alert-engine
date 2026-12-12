package rule

import (
	"context"
	"time"
	"uuid"

	"alertengine/platform/fault"
)

// Activator puts the rules of one kind into effect. It calls save or remove
// while it holds its own locks, so the database and the running engine agree
// on which rules exist.
type Activator interface {
	Activate(r *Rule, save func() error) error
	Deactivate(r *Rule, remove func() error) error
}

// SymbolChecker rejects symbols that certainly do not exist.
type SymbolChecker interface {
	Check(ctx context.Context, symbols []string) error
}

// Service creates and deletes rules.
type Service struct {
	Rules      *Repository
	Symbols    SymbolChecker
	Activators map[Kind]Activator
}

const maxUserIDLength = 200

// Create validates a rule, saves it and puts it into effect.
func (s *Service) Create(ctx context.Context, userID string, body []byte) (*Rule, error) {
	if len(userID) > maxUserIDLength {
		return nil, fault.Invalidf("user_id: must be at most %d bytes", maxUserIDLength)
	}
	r, err := s.Rules.Parser.Parse(body)
	if err != nil {
		return nil, err
	}
	if err := s.Symbols.Check(ctx, r.Symbols); err != nil {
		return nil, err
	}
	r.ID, r.UserID, r.CreatedAt = uuid.NewV7().String(), userID, time.Now().UnixNano()
	err = s.Activators[r.Kind].Activate(r, func() error { return s.Rules.Insert(r) })
	if err != nil {
		return nil, err
	}
	return r, nil
}

// Delete removes a rule. Once it returns, the rule cannot fire.
func (s *Service) Delete(ctx context.Context, userID, ruleID string) error {
	r, err := s.Rules.Get(ctx, userID, ruleID)
	if err != nil {
		return err
	}
	return s.Activators[r.Kind].Deactivate(r, func() error { return s.Rules.Delete(userID, ruleID) })
}
