package utils

import "strings"

const (
	PermRead  = "read"
	PermWrite = "write"
	PermAll   = "all"
)

type UserInfo struct {
	IsDBAdmin bool
	IsJWTAuth bool
	UserName  string
	Roles     []string
	BaseID    string
	BaseIDs   []string
	From      string

	Tables      []string
	Permissions []string
}

type requestUser int

const UserInfoKey = requestUser(1)

func (user *UserInfo) CanWriteTable(tableName string) bool {
	if !user.IsJWTAuth {
		return true
	}

	if !user.matchTable(tableName) {
		return false
	}

	for _, perm := range user.Permissions {
		if perm == PermWrite || perm == PermAll {
			return true
		}
	}

	return false
}

func (user *UserInfo) CanReadTable(tableName string) bool {
	if !user.IsJWTAuth {
		return true
	}

	if !user.matchTable(tableName) {
		return false
	}

	for _, perm := range user.Permissions {
		if perm == PermRead || perm == PermAll {
			return true
		}
	}

	return false
}

func (user *UserInfo) matchTable(tableName string) bool {
	for _, name := range user.Tables {
		if matchString(name, tableName) {
			return true
		}
	}

	return false
}

// matchString matches a literal string with '*' wildcards, where '*' can
// match any sequence of bytes, including an empty sequence.
func matchString(pattern, s string) bool {
	if pattern == "*" || pattern == s {
		return true
	}

	if !strings.Contains(pattern, "*") {
		return false
	}

	var (
		p      int
		i      int
		star   = -1
		matchI int
	)

	// Greedily consume the input and backtrack only to the most recent '*'.
	for i < len(s) {
		switch {
		case p < len(pattern) && pattern[p] == s[i]:
			p++
			i++
		case p < len(pattern) && pattern[p] == '*':
			star = p
			matchI = i
			p++
		case star >= 0:
			p = star + 1
			matchI++
			i = matchI
		default:
			return false
		}
	}

	for p < len(pattern) && pattern[p] == '*' {
		p++
	}

	return p == len(pattern)
}
