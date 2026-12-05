package queue

import "strings"

// ValidSubject: non-empty dot-separated tokens of printable ASCII without spaces,
// '*' or '>' (a concrete subject for Publish).
func ValidSubject(s string) bool { return validTokens(s, false) }

// ValidPattern: like ValidSubject, plus '*' (one token) and a final '>' (one or more tokens).
func ValidPattern(s string) bool { return validTokens(s, true) }

func validTokens(s string, wild bool) bool {
	if s == "" || len(s) > 255 {
		return false
	}
	start := 0
	for i := 0; i <= len(s); i++ {
		if i < len(s) && s[i] != '.' {
			c := s[i]
			if c <= ' ' || c > '~' {
				return false
			}
			continue
		}
		tok := s[start:i]
		switch {
		case tok == "":
			return false
		case tok == "*" || tok == ">":
			if !wild || tok == ">" && i != len(s) {
				return false
			}
		case strings.ContainsAny(tok, "*>"):
			return false
		}
		start = i + 1
	}
	return true
}

// Match reports whether subject matches pattern (NATS semantics). No allocations.
func Match(pattern, subject string) bool {
	for {
		pt, prest, pmore := strings.Cut(pattern, ".")
		if pt == ">" {
			return subject != ""
		}
		st, srest, smore := strings.Cut(subject, ".")
		if pt != "*" && pt != st {
			return false
		}
		if !pmore || !smore {
			return pmore == smore
		}
		pattern, subject = prest, srest
	}
}
