package utils

const (
	PermR   = "read"
	PermRW  = "read-write"
	PermAll = "all"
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

func (user *UserInfo) CanWriteTableData(tableName string) bool {
	if !user.IsJWTAuth {
		return true
	}

	if !user.matchTable(tableName) {
		return false
	}

	for _, perm := range user.Permissions {
		if perm == PermRW || perm == PermAll {
			return true
		}
	}

	return false
}

func (user *UserInfo) CanManageTableSchema(tableName string) bool {
	if !user.IsJWTAuth {
		return true
	}

	if !user.matchTable(tableName) {
		return false
	}

	for _, perm := range user.Permissions {
		if perm == PermAll {
			return true
		}
	}

	return false
}

func (user *UserInfo) CanReadTableData(tableName string) bool {
	if !user.IsJWTAuth {
		return true
	}

	if !user.matchTable(tableName) {
		return false
	}

	for _, perm := range user.Permissions {
		if perm == PermR || perm == PermRW || perm == PermAll {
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
// match any sequence of runes, including an empty sequence.
func matchString(pattern, s string) bool {
	if pattern == "*" {
		return true
	}

	patternRunes := []rune(pattern)
	stringRunes := []rune(s)

	var (
		p int
		i int
		// star is the position of the last star.
		star = -1
		// [matchI, i] is the current subsequence in s that we try to match against a subsequence in pattern until the next * (or the pattern end).
		matchI int
	)

	// The algorithm conceptually divide pattern into multiple sub-patterns separated by *, except for the prefix sequence.
	// For example, the pattern "abc*def*ghi" is divided into "abc*def" and "*ghi". Each sub-pattern greedily matches against the shorted possible subsequence of s.
	// For the * in each sub pattern, we start trying to consume 0 character.
	// If the string after * in the sub-pattern (e.g. def, or ghi) fails to match the upcoming sub-sequence in s, we backtrack and try to consume 1 more character and so on.
	for i < len(stringRunes) {
		switch {
		case p < len(patternRunes) && patternRunes[p] == stringRunes[i]:
			p++
			i++
		case p < len(patternRunes) && patternRunes[p] == '*':
			// Only p is moved, so we consume 0 character in s.
			star = p
			matchI = i
			p++
		case star >= 0:
			// Backtrack to the position of the last star. This time both p and i are moved, so one more character is consumed in s by the star.
			p = star + 1
			matchI++
			i = matchI
		default:
			return false
		}
	}

	for p < len(patternRunes) && patternRunes[p] == '*' {
		p++
	}

	return p == len(patternRunes)
}
