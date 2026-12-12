package rule

import (
	"context"
	"database/sql"
	"encoding/json/jsontext"
	"fmt"
	"strings"

	"alertengine/platform/decode"
	"alertengine/platform/fault"
	"alertengine/platform/sqlite"
)

const maxRulesPerUser = 10_000

// Repository stores rules.
type Repository struct {
	DB     *sqlite.DB
	Parser *Parser
}

// Progress is the saved state of a rule on one symbol.
type Progress struct {
	Firing bool
	// LastCandle is the date of the last daily candle that was evaluated.
	LastCandle string
}

// Insert saves a new rule.
func (r *Repository) Insert(rule *Rule) error {
	return r.DB.Write(func(tx *sql.Tx) error {
		var count int
		if err := tx.QueryRow("SELECT count(*) FROM rules WHERE user_id = ?", rule.UserID).Scan(&count); err != nil {
			return fmt.Errorf("count rules: %w", err)
		}
		if count >= maxRulesPerUser {
			return fault.Invalidf("this user already has the maximum of %d rules; delete some first", maxRulesPerUser)
		}
		_, err := tx.Exec("INSERT INTO rules (rule_id, user_id, name, kind, condition, created_at) VALUES (?, ?, ?, ?, ?, ?)",
			rule.ID, rule.UserID, rule.Name, string(rule.Kind), string(rule.Source), rule.CreatedAt)
		if err != nil {
			return fmt.Errorf("insert rule: %w", err)
		}
		for i, symbol := range rule.Symbols {
			if _, err := tx.Exec("INSERT INTO rule_symbols (rule_id, symbol, position) VALUES (?, ?, ?)", rule.ID, symbol, i); err != nil {
				return fmt.Errorf("insert rule symbol: %w", err)
			}
			if _, err := tx.Exec("INSERT INTO rule_symbol_state (rule_id, symbol, is_firing) VALUES (?, ?, 0)", rule.ID, symbol); err != nil {
				return fmt.Errorf("insert rule state: %w", err)
			}
		}
		return nil
	})
}

// Delete removes a rule. Its past alerts stay.
func (r *Repository) Delete(userID, ruleID string) error {
	return r.DB.Write(func(tx *sql.Tx) error {
		result, err := tx.Exec("DELETE FROM rules WHERE user_id = ? AND rule_id = ?", userID, ruleID)
		if err != nil {
			return fmt.Errorf("delete rule: %w", err)
		}
		if n, err := result.RowsAffected(); err != nil || n == 0 {
			return notFound(ruleID)
		}
		return nil
	})
}

func notFound(ruleID string) error {
	return fault.NotFoundf("rule %q does not exist for this user", ruleID)
}

// Get returns one rule of a user.
func (r *Repository) Get(ctx context.Context, userID, ruleID string) (*Rule, error) {
	rules, err := r.query(ctx, "WHERE r.user_id = ? AND r.rule_id = ?", userID, ruleID)
	if err != nil {
		return nil, err
	}
	if len(rules) == 0 {
		return nil, notFound(ruleID)
	}
	return rules[0], nil
}

// List returns the rules of a user, oldest first.
func (r *Repository) List(ctx context.Context, userID string) ([]*Rule, error) {
	return r.query(ctx, "WHERE r.user_id = ?", userID)
}

// OfKind returns all rules evaluated by one path, oldest first.
func (r *Repository) OfKind(ctx context.Context, kind Kind) ([]*Rule, error) {
	return r.query(ctx, "WHERE r.kind = ?", string(kind))
}

func (r *Repository) query(ctx context.Context, where string, args ...any) ([]*Rule, error) {
	rows, err := r.DB.Reader().QueryContext(ctx, `SELECT r.rule_id, r.user_id, r.name, r.kind, r.condition, r.created_at,
		(SELECT group_concat(symbol, ',' ORDER BY position) FROM rule_symbols s WHERE s.rule_id = r.rule_id)
		FROM rules r `+where+" ORDER BY r.created_at, r.rule_id", args...)
	if err != nil {
		return nil, fmt.Errorf("query rules: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var rules []*Rule
	for rows.Next() {
		rule := &Rule{}
		var source, symbols string
		if err := rows.Scan(&rule.ID, &rule.UserID, &rule.Name, &rule.Kind, &source, &rule.CreatedAt, &symbols); err != nil {
			return nil, fmt.Errorf("read rule: %w", err)
		}
		rule.Source = jsontext.Value(source)
		rule.Symbols = strings.Split(symbols, ",") // symbols cannot contain commas
		node, err := decode.Parse(rule.Source)
		if err == nil {
			err = r.Parser.condition(rule, node)
		}
		if err != nil {
			return nil, fmt.Errorf("stored rule %s is no longer valid: %w", rule.ID, err)
		}
		rules = append(rules, rule)
	}
	return rules, rows.Err()
}

// Progress returns the saved state of all rules of a kind, by rule and symbol.
func (r *Repository) Progress(ctx context.Context, kind Kind) (map[string]map[string]Progress, error) {
	rows, err := r.DB.Reader().QueryContext(ctx, `SELECT s.rule_id, s.symbol, s.is_firing, coalesce(s.last_candle, '')
		FROM rule_symbol_state s JOIN rules r ON r.rule_id = s.rule_id WHERE r.kind = ?`, string(kind))
	if err != nil {
		return nil, fmt.Errorf("query rule state: %w", err)
	}
	defer func() { _ = rows.Close() }()
	progress := map[string]map[string]Progress{}
	for rows.Next() {
		var ruleID, symbol string
		var p Progress
		if err := rows.Scan(&ruleID, &symbol, &p.Firing, &p.LastCandle); err != nil {
			return nil, fmt.Errorf("read rule state: %w", err)
		}
		if progress[ruleID] == nil {
			progress[ruleID] = map[string]Progress{}
		}
		progress[ruleID][symbol] = p
	}
	return progress, rows.Err()
}
